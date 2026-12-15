// The onTrigger primitive: one suspendable child body per delivered event,
// resumed from the container's log.

import { signalName } from "@intx/types/signals";

import type {
  BodyFailurePolicy,
  OnTriggerPrimitive,
} from "../definition/index";
import { evaluate, type SelectorContext } from "./selectors";
import { reloadState } from "./commit-chain";
import { throwIfHostStopped } from "./errors";
import { sectionBodyRunId } from "./step-scope";
import {
  controlParkKindOf,
  resumeFromLog,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import {
  assertBodyInFlight,
  type ChildRelay,
  childSpawnSeq,
  inputParkOf,
  loadPlannedRelays,
  planBodyRelays,
  type PlannedChildRelay,
} from "./child-relay-plan";
import { emitStepStarted } from "./step-commit";
import { parkOnSignal } from "./signal-park";
import {
  driveSuspendableOccurrence,
  endingBodyStatus,
  holdsPark,
  type OccurrenceReattach,
} from "./occurrence";

/**
 * Run a long-lived onTrigger section. Each occurrence of its trigger spawns
 * the body as a child run of the deployed `bodyRef`, and once the body ends
 * the section re-arms on an input park for the next one. The section never
 * completes: it settles when a body ends it (see `endingBodyStatus`) or the
 * run is cancelled or aborted. A recovered section resumes from its reduced
 * state and log instead of re-running from event 0.
 */
export async function runOnTrigger(
  run: RunContext,
  primitive: OnTriggerPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const { env, runId } = run;
  if (!("ref" in primitive.body)) {
    throw new Error(
      `onTrigger ${primitive.id} reached the runtime with an inline body; ` +
        `the deploy step must materialize the body to a workflow-asset ref`,
    );
  }
  const bodyRef = primitive.body.ref;
  const spawnSuspendableChild = env.spawnSuspendableChild;
  if (spawnSuspendableChild === undefined) {
    throw new Error(
      `onTrigger ${primitive.id}: this host does not support onTrigger ` +
        `sections (spawnSuspendableChild is not wired)`,
    );
  }

  const initial = await reloadState(env, runId);
  let eventIndex: number;
  let currentInput: unknown;
  // The relays that re-link a recovered event's body on its first drive.
  let resumeRelays: ChildRelay[] = [];

  if (!initial.steps.has(primitive.id)) {
    await emitStepStarted(run, primitive.id, {
      on: primitive.on,
      bodyRef,
    });
    // Event 0's input is the run's firing trigger payload; each later event's
    // input arrives on the input park below.
    eventIndex = 0;
    currentInput = evaluate({ from: "trigger.payload" }, selectorCtx);
  } else {
    // A durable StepStarted means a crash: resume from the state and the log.
    const log = await env.repoStore.read(runId);
    const plan = await planOnTriggerResume(run, primitive, initial, log);
    switch (plan.kind) {
      case "fresh":
        eventIndex = 0;
        currentInput = evaluate({ from: "trigger.payload" }, selectorCtx);
        break;
      case "terminal-is-final":
        // A body ended the section before the crash.
        throw new Error(
          `onTrigger ${primitive.id} body run ${recordedSectionBodyRunId(runId, primitive.id, plan.eventIndex, initial.children)} ended ${plan.terminalStatus}`,
        );
      case "relink-body":
        // The event's body was mid-flight. Re-spawn it from its own durable log
        // on the same event, whose RunStarted holds its input; a body whose log
        // is gone starts over with the event's input.
        eventIndex = plan.eventIndex;
        currentInput =
          plan.startsOverWith === undefined
            ? undefined
            : plan.startsOverWith.from === "trigger"
              ? evaluate({ from: "trigger.payload" }, selectorCtx)
              : plan.startsOverWith.payload;
        resumeRelays = plan.relays;
        break;
      case "advance-with-input":
        // The next event's input landed before its body spawn committed.
        // Advance without re-parking, so the input is not dropped.
        currentInput = plan.input;
        eventIndex = plan.eventIndex + 1;
        break;
      case "reawait-input": {
        // The section was idle on its input park: re-adopt it or mint a fresh
        // one.
        const inputSignalName =
          plan.existingSignalName ?? signalName(env.newId("corr"));
        const rearm = await reloadState(env, runId);
        currentInput = await parkOnSignal(
          run,
          {
            stepId: primitive.id,
            signalName: inputSignalName,
            parkKind: "input",
          },
          rearm,
          abort,
        );
        eventIndex = plan.eventIndex + 1;
        break;
      }
    }
  }

  while (true) {
    throwIfHostStopped(env);
    const childRunId = recordedSectionBodyRunId(
      runId,
      primitive.id,
      eventIndex,
      (await reloadState(env, runId)).children,
    );
    const { terminalStatus } = await driveSuspendableOccurrence(
      run,
      primitive.id,
      {
        childRunId,
        bodyRef,
        input: currentInput,
        relays: resumeRelays,
        spawnSuspendableChild,
        abort,
        signalRelayAddressing: "correlation",
      },
    );
    resumeRelays = [];

    // A tolerated `failed` body falls through to the re-arm, which lands its
    // buffered ChildCompleted.
    if (
      endingBodyStatus(
        terminalStatus,
        bodyFailurePolicyOf(primitive),
        abort.aborted,
      ) !== undefined
    ) {
      // The body's ChildCompleted lands with the section's StepFailed, or its
      // CancelPropagated on a cancel. The drive already flushed an abort
      // teardown's ChildCompleted.
      throw new Error(
        `onTrigger ${primitive.id} body run ${childRunId} ended ` +
          `${terminalStatus}`,
      );
    }

    // Re-arm on a fresh input park. The run's owner delivers the next event's
    // payload on it.
    const correlationId = env.newId("corr");
    const rearm = await reloadState(env, runId);
    currentInput = await parkOnSignal(
      run,
      {
        stepId: primitive.id,
        signalName: signalName(correlationId),
        parkKind: "input",
      },
      rearm,
      abort,
    );
    eventIndex += 1;
  }
}

/**
 * Where a crash-recovered onTrigger section resumes, read from its reduced
 * state, its log and, while a body is mid-flight, the body's log.
 */
type OnTriggerResumePlan<R = PlannedChildRelay> =
  | { kind: "fresh" }
  // The event's body was mid-flight: re-spawn it from its own log and drive
  // these relays first, none when nothing waits on the section. A body whose
  // log is gone starts over with `startsOverWith`.
  | {
      kind: "relink-body";
      eventIndex: number;
      relays: R[];
      startsOverWith?: OnTriggerEventInput;
    }
  | { kind: "reawait-input"; eventIndex: number; existingSignalName?: string }
  | { kind: "advance-with-input"; eventIndex: number; input: unknown }
  | {
      kind: "terminal-is-final";
      eventIndex: number;
      terminalStatus: "failed" | "cancelled";
    };

/**
 * An onTrigger section's body-failure policy, `"end"` when absent. One source
 * for the default, so the drive and the resume planner cannot drift.
 */
function bodyFailurePolicyOf(primitive: {
  readonly onBodyFailure?: BodyFailurePolicy;
}): BodyFailurePolicy {
  return primitive.onBodyFailure ?? "end";
}

/** Decimal event index with no leading zero. `section__01` is not index 1. */
const CANONICAL_EVENT_INDEX = /^(0|[1-9][0-9]*)$/;

function canonicalEventIndex(text: string): number | undefined {
  if (!CANONICAL_EVENT_INDEX.test(text)) return undefined;
  return Number(text);
}

/**
 * Event index carried by a section body run id. The minted form
 * (`sectionBodyRunId`) is tried before the legacy `<sectionId>__<index>`
 * form, so a parent run id that itself begins with `<sectionId>__` still
 * parses as the minted id.
 */
function sectionBodyEventIndex(
  parentRunId: string,
  sectionId: string,
  childRunId: string,
): number | undefined {
  const mintedPrefix = `${parentRunId}__${sectionId}__`;
  if (childRunId.startsWith(mintedPrefix)) {
    return canonicalEventIndex(childRunId.slice(mintedPrefix.length));
  }
  const legacyPrefix = `${sectionId}__`;
  if (childRunId.startsWith(legacyPrefix)) {
    return canonicalEventIndex(childRunId.slice(legacyPrefix.length));
  }
  return undefined;
}

/**
 * The body run id to drive for one event of this section. A child already
 * recorded under the minted key or the legacy key is returned as that key.
 * Neither key mints `sectionBodyRunId`. Both keys is a corrupt log: throw
 * before any spawn. `spawnedBy` keeps a same-shaped id another step recorded
 * from counting as this section's body.
 */
function recordedSectionBodyRunId(
  parentRunId: string,
  sectionId: string,
  eventIndex: number,
  children: RunState["children"],
): string {
  const minted = sectionBodyRunId(parentRunId, sectionId, eventIndex);
  const legacy = `${sectionId}__${String(eventIndex)}`;
  const hasMinted = children.get(minted)?.spawnedBy === sectionId;
  const hasLegacy = children.get(legacy)?.spawnedBy === sectionId;
  if (hasMinted && hasLegacy) {
    throw new Error(
      `onTrigger ${sectionId} event ${String(eventIndex)} records both ${minted} and ${legacy}`,
    );
  }
  if (hasMinted) return minted;
  if (hasLegacy) return legacy;
  return minted;
}

/**
 * Highest event index this section has spawned, or `undefined` when it has
 * spawned nothing (the crash after the container `StepStarted` and before
 * the first `ChildSpawned`). A child this section spawned whose id is neither
 * body-run form throws: that log is not a fresh section.
 */
function highestSectionEventIndex(
  parentRunId: string,
  sectionId: string,
  children: RunState["children"],
): number | undefined {
  let eventIndex: number | undefined;
  for (const [childRunId, child] of children) {
    if (child.spawnedBy !== sectionId) continue;
    const parsed = sectionBodyEventIndex(parentRunId, sectionId, childRunId);
    if (parsed === undefined) {
      throw new Error(
        `onTrigger ${sectionId} child ${childRunId} is not a section body run id`,
      );
    }
    if (eventIndex === undefined || parsed > eventIndex) eventIndex = parsed;
  }
  return eventIndex;
}

async function planOnTriggerResume(
  run: RunContext,
  primitive: OnTriggerPrimitive,
  state: RunState,
  log: readonly WorkflowEvent[],
): Promise<OnTriggerResumePlan<ChildRelay>> {
  const { env, lineage } = run;
  const plan = await finishOnTriggerResume(
    primitive,
    state,
    log,
    (childRunId) => env.repoStore.read(childRunId),
    env.clock().getTime(),
  );
  if (plan.kind !== "relink-body") return plan;
  const childRunId = recordedSectionBodyRunId(
    state.runId,
    primitive.id,
    plan.eventIndex,
    state.children,
  );
  const childLog = await env.repoStore.read(childRunId);
  return {
    ...plan,
    relays: await loadPlannedRelays(
      env,
      `onTrigger ${primitive.id}`,
      childRunId,
      [...lineage.stepPathPrefix, primitive.id],
      resumeFromLog(childRunId, childLog),
      plan.relays,
    ),
  };
}

async function finishOnTriggerResume(
  primitive: {
    readonly id: string;
    readonly onBodyFailure?: BodyFailurePolicy;
  },
  state: RunState,
  log: readonly WorkflowEvent[],
  loadChild: (childRunId: string) => Promise<readonly WorkflowEvent[]>,
  nowMs: number,
): Promise<OnTriggerResumePlan> {
  const eventIndex = highestSectionEventIndex(
    state.runId,
    primitive.id,
    state.children,
  );
  if (eventIndex === undefined) {
    // The container `StepStarted` is durable but no body was ever spawned.
    return { kind: "fresh" };
  }
  const childRunId = recordedSectionBodyRunId(
    state.runId,
    primitive.id,
    eventIndex,
    state.children,
  );
  const child = state.children.get(childRunId);
  if (child === undefined) {
    throw new Error(
      `onTrigger ${primitive.id} resume: event ${String(eventIndex)} has no child state`,
    );
  }
  // The body-terminal checks come before the mid-flight path below, which
  // re-links the body as still running and throws for a section idle on its
  // input. A body that completed after its timed gate abandoned the relay
  // leaves the container in flight, and must still re-await input here.
  // `abortedTeardown` is the durable record of the drive's abort, so a
  // torn-down `tolerate` section stays ended.
  const endedWith = endingBodyStatus(
    child.terminalStatus,
    bodyFailurePolicyOf(primitive),
    child.abortedTeardown === true,
  );
  if (endedWith !== undefined) {
    return { kind: "terminal-is-final", eventIndex, terminalStatus: endedWith };
  }
  const container = state.steps.get(primitive.id);
  if (
    child.terminalStatus === "completed" ||
    (child.terminalStatus === "failed" &&
      bodyFailurePolicyOf(primitive) === "tolerate")
  ) {
    // The body finished, and the section is idle on its input re-arm. A
    // tolerated failure re-adopts the same park a completed body does.
    const inputPark = inputParkOf(container);
    if (inputPark !== undefined) {
      return {
        kind: "reawait-input",
        eventIndex,
        existingSignalName: inputPark.name,
      };
    }
    // The next event's input may have landed before the crash spawned its
    // body: its SignalReceived took the container off the park, so the check
    // above misses it. Advance with that input instead of dropping it.
    const delivered = recoverDeliveredInput(primitive.id, log);
    if (delivered !== undefined) {
      return {
        kind: "advance-with-input",
        eventIndex,
        input: delivered.payload,
      };
    }
    return { kind: "reawait-input", eventIndex };
  }
  // The body was mid-flight at crash.
  const label = `onTrigger ${primitive.id}`;
  assertBodyInFlight(label, container, childRunId);
  // A body that holds no park re-adopts from its own log, whose resume
  // settles it: a sleep or childWorkflow continues, and a mid-flight map or
  // crashed agent step fails, which a `tolerate` section absorbs.
  const childLog = await loadChild(childRunId);
  const relays = planBodyRelays(
    label,
    primitive.id,
    childRunId,
    log,
    state,
    childLog,
    nowMs,
  );
  if (childLog.length === 0) {
    return {
      kind: "relink-body",
      eventIndex,
      relays,
      startsOverWith: onTriggerEventInput(
        primitive.id,
        log,
        eventIndex,
        childSpawnSeq(log, childRunId),
      ),
    };
  }
  return { kind: "relink-body", eventIndex, relays };
}

export async function onTriggerOccurrenceReattach(args: {
  readonly sectionId: string;
  readonly onBodyFailure?: BodyFailurePolicy;
  readonly state: RunState;
  readonly log: readonly WorkflowEvent[];
  readonly loadChild: (childRunId: string) => Promise<readonly WorkflowEvent[]>;
  // Bounds a timed gate's remaining wait; a verdict does not depend on it.
  readonly nowMs: number;
}): Promise<OccurrenceReattach> {
  try {
    const plan = await finishOnTriggerResume(
      {
        id: args.sectionId,
        ...(args.onBodyFailure !== undefined
          ? { onBodyFailure: args.onBodyFailure }
          : {}),
      },
      args.state,
      args.log,
      args.loadChild,
      args.nowMs,
    );
    // A recorded body keeps its stored id, which may be the legacy
    // `<sectionId>__<index>` form `sectionBodyRunId` does not mint.
    const recordedChild = (eventIndex: number): string =>
      recordedSectionBodyRunId(
        args.state.runId,
        args.sectionId,
        eventIndex,
        args.state.children,
      );
    switch (plan.kind) {
      case "reawait-input":
        return { kind: "parked" };
      case "relink-body":
        return {
          kind: holdsPark(plan.relays) ? "parked" : "reenter",
          childRunId: recordedChild(plan.eventIndex),
        };
      case "fresh":
      case "advance-with-input":
      case "terminal-is-final":
        return { kind: "open" };
    }
  } catch {
    return { kind: "rejected" };
  }
}

// The input an onTrigger event's body was spawned with: the run's trigger
// payload for event 0, else what the section's input park delivered.
type OnTriggerEventInput =
  | { from: "trigger" }
  | { from: "input"; payload: unknown };

/**
 * The input event `eventIndex` of an onTrigger section started with, for a body
 * that starts over without its log. A later event took what the section's last
 * input park before the body's `ChildSpawned` at `spawnSeq` received.
 */
function onTriggerEventInput(
  stepId: string,
  log: readonly WorkflowEvent[],
  eventIndex: number,
  spawnSeq: number,
): OnTriggerEventInput {
  if (eventIndex === 0) return { from: "trigger" };
  let inputAwait: string | undefined;
  for (const event of log) {
    if (
      event.seq < spawnSeq &&
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      controlParkKindOf(event) === "input"
    ) {
      inputAwait = event.signalName;
    }
  }
  for (const event of log) {
    if (
      inputAwait !== undefined &&
      event.seq < spawnSeq &&
      event.kind === "SignalReceived" &&
      event.signalName === inputAwait
    ) {
      return { from: "input", payload: event.payload };
    }
  }
  throw new Error(
    `onTrigger ${stepId} resume: the body of event ${String(eventIndex)} lost its log, and the log holds no input that started that event`,
  );
}

/**
 * The input delivered to the section's last input park when the crash came
 * before the next body's `ChildSpawned`, so it survives only in the log. The
 * park must be newer than the section's last `ChildSpawned`: an older one
 * belongs to a spawned event, and advancing on its input would spawn the next
 * event twice.
 */
function recoverDeliveredInput(
  stepId: string,
  log: readonly WorkflowEvent[],
): { payload: unknown } | undefined {
  let maxChildSpawnedSeq = -1;
  for (const event of log) {
    if (
      event.kind === "ChildSpawned" &&
      event.stepId === stepId &&
      event.seq > maxChildSpawnedSeq
    ) {
      maxChildSpawnedSeq = event.seq;
    }
  }
  let lastInputAwait: { name: string; seq: number } | undefined;
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      controlParkKindOf(event) === "input"
    ) {
      lastInputAwait = { name: event.signalName, seq: event.seq };
    }
  }
  if (lastInputAwait === undefined) return undefined;
  if (lastInputAwait.seq <= maxChildSpawnedSeq) return undefined;
  let payload: unknown;
  let found = false;
  for (const event of log) {
    if (
      event.kind === "SignalReceived" &&
      event.signalName === lastInputAwait.name
    ) {
      payload = event.payload;
      found = true;
    }
  }
  if (!found) return undefined;
  return { payload };
}
