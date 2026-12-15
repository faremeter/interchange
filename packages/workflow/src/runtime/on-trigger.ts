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
 * Run a long-lived onTrigger section. The section services each occurrence
 * of its trigger as an EVENT: it spawns the body as a child run resolved by
 * the deployed `bodyRef`, awaits the body's terminal, then re-arms on a
 * snapshot-less input park to await the next occurrence. The container never
 * self-completes -- the run stays alive between events and settles only when
 * a body run ends non-`completed` (terminal-is-final) or the run is
 * cancelled/aborted.
 *
 * Each event's body is a full sub-run under
 * `runs/<parentRunId>__<sectionId>__<index>/` (`sectionBodyRunId`). A body
 * already recorded as `runs/<sectionId>__<index>/` stays on that id. Per-event
 * detail lives in its own log; the parent log carries only the
 * container `StepStarted`, a `ChildSpawned`/`ChildCompleted` pair per event,
 * and the input-park `SignalAwaited`/`SignalReceived` re-arm -- all existing
 * event kinds, so the state machine is untouched.
 *
 * A body that suspends mid-run on an approval park is serviced by proxying the
 * park up on the shared correlation via this run's own park machinery. On
 * crash-recovery the driver reconstructs its position from the container's
 * reduced state and durable log -- which event is current, whether its body is
 * parked mid-approval (and whether the grant already landed), or whether the
 * section is idle between events -- and re-links the parked body rather than
 * re-running from event 0.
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
  // Set only on a crash-recovered event whose body was mid-flight: the relays
  // that re-link it on its first drive, cleared so every later event is a
  // fresh spawn.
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
    // A durable container `StepStarted` means this section is being re-driven
    // after a crash. Reconstruct the drive position from the reduced state and
    // the log rather than re-running from event 0.
    const log = await env.repoStore.read(runId);
    const plan = await planOnTriggerResume(run, primitive, initial, log);
    switch (plan.kind) {
      case "fresh":
        eventIndex = 0;
        currentInput = evaluate({ from: "trigger.payload" }, selectorCtx);
        break;
      case "terminal-is-final":
        // The body already ended non-`completed` before the crash; end the
        // section the same way the steady-state loop does.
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
        // The next event's trigger already arrived durably on the input channel
        // -- its SignalReceived consumed the re-arm, moving the container off
        // `awaiting-signal` -- but the body spawn had not yet committed. Advance
        // to that event with the delivered input WITHOUT re-parking, so the
        // trigger is not dropped.
        currentInput = plan.input;
        eventIndex = plan.eventIndex + 1;
        break;
      case "reawait-input": {
        // The current event's body completed; the section is idle on its input
        // re-arm. Re-adopt the durable input park or mint a fresh one, await
        // the next event's input, then advance to the next event.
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

    // Terminal-is-final unless the section tolerates a body failure. Two cases
    // always end the section, `tolerate` or not: a `cancelled` body, and ANY
    // body terminal reached while the container itself is aborting (`abort` --
    // a drain or operator cancel tearing the section down). An in-process body's
    // parent-abort teardown surfaces as a `failed` terminal, not `cancelled`
    // (it cannot durably self-cancel), so the abort check is what makes a
    // torn-down `tolerate` section end rather than re-arm into a park whose
    // already-aborted signal never resolves. A `failed` body absent that abort
    // ends the section only under the default `end` policy; under `tolerate` it
    // falls through to the re-arm below, and the ChildCompleted{failed}
    // buffered above, which lands with the re-arm, still records the
    // occurrence.
    if (
      endingBodyStatus(
        terminalStatus,
        bodyFailurePolicyOf(primitive),
        abort.aborted,
      ) !== undefined
    ) {
      // Throwing lands the parent terminal via `runPrimitiveSafe`; the run does
      // not relaunch. The ChildCompleted of a `failed` or `cancelled` body
      // lands in the same commit as the section's settlement: its StepFailed,
      // or on a cancel its CancelPropagated. The drive already flushed an
      // abort teardown's ChildCompleted.
      throw new Error(
        `onTrigger ${primitive.id} body run ${childRunId} ended ` +
          `${terminalStatus}`,
      );
    }

    // Re-arm: park on a fresh input channel for the next event. The park is
    // snapshot-less (`kind: "input"`); the run's owner delivers the next
    // event's payload on this channel and `parkOnSignal` returns it.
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
 * Discriminated resume plan for a crash-recovered onTrigger container, derived
 * from the container's reduced `state` plus its durable `log`, and the body's
 * own log while it is mid-flight. The `children` map locates the current event
 * index and the container step's phase locates its lifecycle point; a body
 * mid-flight gets the relays `planChildRelays` plans for it.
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
 * The section's body-failure policy, defaulting an absent field to `"end"`
 * (terminal-is-final). Single source for the default so the steady-state drive
 * loop and the resume planner cannot drift.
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
  // ORDERING IS LOAD-BEARING: the body-TERMINAL checks (terminal-is-final for
  // failed/cancelled, reawait-input for completed) MUST precede the
  // container-in-flight throw below. This is what lets the signal-relay abandon
  // path own no distinct resume arm: after a body's timed gate abandons, the
  // container drops to the ordinary in-flight driving state and every sub-state
  // is already owned -- a body that then completed is caught HERE (reawait-
  // input), not by the in-flight throw. Inverting the order would wrongly fail a
  // post-abandon-completed body.
  // Terminal-is-final unless the section tolerates a GENUINE body failure. A
  // cancelled body always ends; so does an abort-teardown `failed` body
  // (`abortedTeardown`, the durable record of the live `abort.aborted` guard in
  // the drive loop) -- the container was being torn down, so a torn-down
  // `tolerate` section stays ended here rather than resurrecting to await the
  // next event. A failed body absent that abort ends only under the default
  // `end` policy; a tolerated genuine failure falls through to the completed
  // block below, which re-adopts the SAME input park a completed body does --
  // never a bare new arm (which would wedge the section).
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
    // The event's body finished (completed, or failed under a `tolerate`
    // policy); the section is idle on its input re-arm. Re-adopt the durable
    // input park if it was committed, else re-arm fresh.
    const inputPark = inputParkOf(container);
    if (inputPark !== undefined) {
      return {
        kind: "reawait-input",
        eventIndex,
        existingSignalName: inputPark.name,
      };
    }
    // The re-arm's next trigger may have been DELIVERED before the crash
    // spawned its body: the input `SignalReceived` moved the container to
    // in-flight (awaitingSignal stripped), so it is not caught above. Advance
    // to that event with the delivered payload rather than re-parking and
    // dropping it -- the input sibling of the delivered-approval/relay windows
    // on the body-in-flight side.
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
  // Re-link the body: re-establish the relay the section awaits, hand on input
  // delivered to it but not to the body, and relay every park the body holds
  // that the section never relayed. A body that holds none re-adopts from its
  // own log, and its own resume classifier decides its terminal: a `sleep`
  // resumes via `isResumableSleepStep`, a mid-flight `childWorkflow`
  // reattaches, a mid-flight `map` records `RunFailed`, and a crashed agent step
  // settles a terminal `StepFailed`. A `tolerate` section absorbs either of the
  // last two before it re-arms.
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
    // A recorded body keeps the id the log stored. `sectionBodyRunId`
    // mints the parent-prefixed form, which is an empty log when the
    // child was committed as `<sectionId>__<index>`.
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
 * Recover an input re-arm whose next trigger was delivered but whose body spawn
 * had not yet committed at the crash. After a body completes, the container
 * re-arms an `input` park for event N+1; when that park's `SignalReceived`
 * landed (moving the container to `in-flight` and stripping its
 * `awaitingSignal`) but `ChildSpawned` N+1 was not written, the delivered
 * trigger survives only in the log. Return its payload so the resume advances
 * to N+1 instead of re-parking and dropping it.
 *
 * The seq DISCRIMINATOR is load-bearing: the input re-arm await must be NEWER
 * than the highest `ChildSpawned` for this container. An input await OLDER than
 * that belongs to an already-spawned event, and advancing on its
 * already-consumed trigger would double-spawn the next event.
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
