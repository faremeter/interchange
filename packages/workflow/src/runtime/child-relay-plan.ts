// Plans, from the logs of a container and its child, the relays a resumed
// container drives to the parks its child still holds open.

import { correlationIdFromSignalName, signalName } from "@intx/types/signals";
import type {
  ApprovalSnapshot,
  ControlParkKind,
} from "@intx/types/tool-execution";

import type { WorkflowRuntimeEnv } from "./env";
import { findParkedApprovalSnapshot } from "./parked-approval";
import {
  controlParkKindOf,
  isTerminalRunPhase,
  resumeFromLog,
  type RunState,
  type StepState,
  type WorkflowEvent,
} from "../state-machine/index";
import { boundSignalForContainerAwait } from "./signal-binding";

// The input park a container step waits on, if it waits on one.
export function inputParkOf(
  step: StepState | undefined,
): { name: string } | undefined {
  if (step?.phase !== "awaiting-signal") return undefined;
  const awaiting = step.awaitingSignal;
  if (awaiting === undefined || controlParkKindOf(awaiting) !== "input") {
    return undefined;
  }
  return awaiting;
}

// A container re-links a body still in flight only from its own step, and
// only a top-level section parks on an input channel between bodies.
export function assertBodyInFlight(
  container: string,
  step: StepState | undefined,
  childRunId: string,
): void {
  if (step === undefined) {
    throw new Error(
      `${container} resume: body child ${childRunId} is in flight but the container step has no reduced state`,
    );
  }
  if (inputParkOf(step) !== undefined) {
    throw new Error(
      `${container} resume: container is parked on an input channel while body child ${childRunId} is still in flight`,
    );
  }
}

/**
 * The relays a container plans for a body still in flight. On an
 * inconsistent store the body's log is gone: the forward drive re-runs the
 * body, and the container re-links only what it held itself.
 */
export function planBodyRelays(
  container: string,
  stepId: string,
  childRunId: string,
  log: readonly WorkflowEvent[],
  state: RunState,
  childLog: readonly WorkflowEvent[],
  nowMs: number,
): PlannedChildRelay[] {
  const sinceSeq = childSpawnSeq(log, childRunId);
  if (childLog.length === 0) {
    return containerRelays(stepId, log, state, sinceSeq);
  }
  return planChildRelays(
    container,
    stepId,
    childRunId,
    log,
    state,
    childLog,
    resumeFromLog(childRunId, childLog),
    nowMs,
    sinceSeq,
    "retire",
  );
}

// Only a top-level onTrigger section parks on an input channel, and the live
// drive of a child or body run refuses one. No current run writes an open
// input park to a child log, so a resume of a child log that holds one fails
// here and the container does not relay the park.
function refuseInputRelays(
  container: string,
  childRunId: string,
  parks: readonly OpenChildPark[],
): RelayableChildPark[] {
  const relayable: RelayableChildPark[] = [];
  for (const park of parks) {
    if (park.kind === "input") {
      throw new Error(
        `${container} resume: child run ${childRunId} is parked on an input channel; a child or body run cannot re-arm an input park`,
      );
    }
    relayable.push(park);
  }
  return relayable;
}

/**
 * A body whose log is gone starts over and asks again for every input delivered
 * since its spawn at `sinceSeq`, except the open await at `keepSeq`. It fails
 * here rather than waiting forever for input that is not coming again: the host
 * channel writes a hand-down to the body's log, where one that beats the body's
 * `RunStarted` is rejected.
 */
function refuseHandedOnInput(
  stepId: string,
  log: readonly WorkflowEvent[],
  sinceSeq: number,
  keepSeq: number | undefined,
): void {
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      event.seq > sinceSeq &&
      event.seq !== keepSeq &&
      boundSignalForContainerAwait(log, event.signalName, stepId, event.seq) !==
        undefined
    ) {
      throw new Error(
        `step ${stepId} resume: its body lost its log after ${event.signalName} was delivered, which cannot be handed to it again`,
      );
    }
  }
}

/**
 * What a container does about the relay it awaits for a body whose log is
 * gone. Only its awaits after `sinceSeq`, the body's spawn, are this body's.
 */
function containerRelays(
  stepId: string,
  log: readonly WorkflowEvent[],
  state: RunState,
  sinceSeq: number,
): PlannedChildRelay[] {
  const awaiting = parentSignalAwait(state, stepId);
  if (awaiting !== undefined) {
    const awaitSeq = lastAwaitSeq(log, stepId, awaiting.name, sinceSeq);
    refuseHandedOnInput(stepId, log, sinceSeq, awaitSeq);
    if (controlParkKindOf(awaiting) === "signal-relay") {
      return awaitSeq === undefined
        ? []
        : [{ kind: "signal-reestablish", name: awaiting.name, awaitSeq }];
    }
    // The body asks for its approval again, so this await is retired and the
    // new ask is relayed afresh.
    return [{ kind: "signal-abandon", name: awaiting.name }];
  }
  refuseHandedOnInput(stepId, log, sinceSeq, undefined);
  return [];
}

/**
 * One park the child log still holds, in child-log order. An author name is
 * anything that is not a reserved correlation. A reserved name is an
 * approval or an input park. A signal-relay recorded on a reserved name is
 * corrupt: a relay uses the author's name, and the outer spawn step climbs
 * that name one level.
 */
type OpenChildPark =
  | {
      kind: "author";
      name: string;
      awaitSeq: number;
      timeoutAt?: string;
    }
  | ({ kind: "approval" } & ReservedChildPark)
  | ({ kind: "input" } & ReservedChildPark);

type ReservedChildPark = {
  name: string;
  correlationId: string;
  awaitSeq: number;
  stepId: string;
  attempt: number;
};

/** An open child park that a container can relay. */
type RelayableChildPark = Exclude<OpenChildPark, { kind: "input" }>;

/**
 * What the parent still has to do for one child park, or for a relay the
 * parent is holding that the child has left. `hold` drives return when the
 * relay is parked or already satisfied; they do not read the child's queue.
 * A resumed child does not surface parks that are already in its log, so
 * reading the queue after the first of two open parks would wait forever.
 */
export type ChildRelay =
  | { kind: "signal-abandon"; name: string }
  | { kind: "signal-reestablish"; name: string; awaitSeq: number }
  | {
      kind: "signal-deliver";
      name: string;
      payload: unknown;
      signalId: string;
    }
  | { kind: "signal-fresh"; name: string; timeout?: number }
  | { kind: "control-reestablish"; correlationId: string }
  | { kind: "control-deliver"; correlationId: string; decision: unknown }
  | {
      kind: "approval-fresh";
      correlationId: string;
      approvalSnapshot: ApprovalSnapshot;
    };

/**
 * A relay as the resume planner sees it. A fresh approval names the step that
 * parked on it; its snapshot is read from that step's stored state before the
 * drive, so planning needs only the logs.
 */
export type PlannedChildRelay =
  | Exclude<ChildRelay, { kind: "approval-fresh" }>
  | {
      kind: "approval-fresh";
      correlationId: string;
      stepId: string;
      attempt: number;
    };

/**
 * The last `SignalAwaited` per child step, in seq order, kept only while
 * that step is still `awaiting-signal` on the same name. An earlier await
 * the step has left does not match, so an abandoned park is not relayed.
 */
function openChildParks(
  childLog: readonly WorkflowEvent[],
  childState: RunState,
): OpenChildPark[] {
  const lastByStep = new Map<
    string,
    Extract<WorkflowEvent, { kind: "SignalAwaited" }>
  >();
  for (const event of childLog) {
    if (event.kind !== "SignalAwaited") continue;
    lastByStep.set(event.stepId, event);
  }
  const ordered = [...lastByStep.values()].sort((a, b) => a.seq - b.seq);
  const parks: OpenChildPark[] = [];
  for (const event of ordered) {
    const step = childState.steps.get(event.stepId);
    if (step?.phase !== "awaiting-signal") continue;
    const awaiting = step.awaitingSignal;
    if (awaiting === undefined || awaiting.name !== event.signalName) {
      continue;
    }
    const correlationId = correlationIdFromSignalName(event.signalName);
    if (correlationId === undefined) {
      parks.push({
        kind: "author",
        name: event.signalName,
        awaitSeq: event.seq,
        ...(awaiting.timeoutAt !== undefined
          ? { timeoutAt: awaiting.timeoutAt }
          : {}),
      });
      continue;
    }
    // Absent parkKind on an author name means a plain gate, not an
    // approval. Only a reserved name is classified through the legacy
    // default, and a signal-relay never belongs on one.
    const parkKind = controlParkKindOf(awaiting);
    if (parkKind === "signal-relay") {
      throw new Error(
        `child step ${event.stepId} awaits reserved name ${event.signalName} as a signal-relay`,
      );
    }
    parks.push({
      kind: parkKind,
      name: event.signalName,
      correlationId,
      awaitSeq: event.seq,
      stepId: event.stepId,
      attempt: step.currentAttempt,
    });
  }
  return parks;
}

function childSawSignal(
  childLog: readonly WorkflowEvent[],
  awaitSeq: number,
  signalId: string,
): boolean {
  for (const event of childLog) {
    if (
      event.kind === "SignalReceived" &&
      event.signalId === signalId &&
      event.seq < awaitSeq
    ) {
      return true;
    }
  }
  return false;
}

/**
 * Milliseconds left until `timeoutAt`. A deadline that has already passed
 * is still a timed gate: zero lets the in-process timer finish it. An
 * absent or unreadable deadline is an untimed park.
 */
function remainingSignalTimeout(
  timeoutAt: string | undefined,
  nowMs: number,
): number | undefined {
  if (timeoutAt === undefined) return undefined;
  const deadline = Date.parse(timeoutAt);
  if (!Number.isFinite(deadline)) return undefined;
  const remaining = deadline - nowMs;
  if (!(remaining > 0)) return 0;
  return remaining;
}

function lastAwaitSeq(
  log: readonly WorkflowEvent[],
  stepId: string,
  name: string,
  sinceSeq: number,
): number | undefined {
  let seq: number | undefined;
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.seq > sinceSeq &&
      event.stepId === stepId &&
      event.signalName === name
    ) {
      seq = event.seq;
    }
  }
  return seq;
}

/**
 * The signal paired with the parent's last await of `name` since `sinceSeq`,
 * if that await already consumed one. The full parent log is required: the
 * pairing replays the reducer's queue from seq 1.
 */
function deliveredForAwait(
  parentLog: readonly WorkflowEvent[],
  stepId: string,
  name: string,
  sinceSeq: number,
): { payload: unknown; signalId: string } | undefined {
  const awaitSeq = lastAwaitSeq(parentLog, stepId, name, sinceSeq);
  if (awaitSeq === undefined) return undefined;
  return boundSignalForContainerAwait(parentLog, name, stepId, awaitSeq);
}

export function relayName(relay: ChildRelay | PlannedChildRelay): string {
  switch (relay.kind) {
    case "signal-abandon":
    case "signal-reestablish":
    case "signal-deliver":
    case "signal-fresh":
      return relay.name;
    case "control-reestablish":
    case "control-deliver":
    case "approval-fresh":
      return signalName(relay.correlationId);
    default: {
      const unexpected: never = relay;
      throw new Error(`unexpected child relay ${String(unexpected)}`);
    }
  }
}

function orderChildRelays(
  relays: readonly PlannedChildRelay[],
  parentAwaitName: string | undefined,
): PlannedChildRelay[] {
  const abandon: PlannedChildRelay[] = [];
  const current: PlannedChildRelay[] = [];
  const rest: PlannedChildRelay[] = [];
  for (const relay of relays) {
    if (relay.kind === "signal-abandon") {
      abandon.push(relay);
      continue;
    }
    if (parentAwaitName !== undefined && relayName(relay) === parentAwaitName) {
      current.push(relay);
      continue;
    }
    rest.push(relay);
  }
  return [...abandon, ...current, ...rest];
}

export function parentSignalAwait(
  state: RunState,
  stepId: string,
): { name: string; parkKind?: ControlParkKind } | undefined {
  const step = state.steps.get(stepId);
  if (step?.phase !== "awaiting-signal") return undefined;
  const awaiting = step.awaitingSignal;
  if (awaiting === undefined) {
    throw new Error(
      `childWorkflow ${stepId} is awaiting a signal with no signal name`,
    );
  }
  return awaiting;
}

/**
 * What a container still has to do for the parks of one body run it relays:
 * re-establish the relay it awaits, hand on input delivered to it but not yet
 * to the body, and relay every park the body holds that it never relayed, of
 * which a restart can leave several. Only the container's awaits after
 * `sinceSeq`, the body's spawn, are this body's. A loop or onTrigger body can
 * leave an approval and go on, as a timed step does, so `approvalLeft` retires
 * that relay; a spawn step fails on it, with or without a restart. An open
 * input park in the child log fails the plan (see `refuseInputRelays`).
 */
export function planChildRelays(
  container: string,
  stepId: string,
  childRunId: string,
  parentLog: readonly WorkflowEvent[],
  parentState: RunState,
  childLog: readonly WorkflowEvent[],
  childState: RunState,
  nowMs: number,
  sinceSeq: number,
  approvalLeft: "retire" | "fail",
): PlannedChildRelay[] {
  const parks = refuseInputRelays(
    container,
    childRunId,
    openChildParks(childLog, childState),
  );
  const parentAwait = parentSignalAwait(parentState, stepId);
  const childTerminal = isTerminalRunPhase(childState.phase);
  const relays: PlannedChildRelay[] = [];
  for (const park of parks) {
    if (parentAwait !== undefined && parentAwait.name === park.name) {
      const parentKind = controlParkKindOf(parentAwait);
      if (park.kind === "author") {
        if (parentKind !== "signal-relay") {
          throw new Error(
            `${container} author park ${park.name} is awaited as ${parentKind}`,
          );
        }
        const awaitSeq = lastAwaitSeq(parentLog, stepId, park.name, sinceSeq);
        if (awaitSeq === undefined) {
          throw new Error(
            `${container} is awaiting ${park.name} with no SignalAwaited in the log`,
          );
        }
        relays.push({ kind: "signal-reestablish", name: park.name, awaitSeq });
        continue;
      }
      if (parentKind !== park.kind) {
        throw new Error(
          `${container} ${park.kind} park ${park.name} is awaited as ${parentKind}`,
        );
      }
      relays.push({
        kind: "control-reestablish",
        correlationId: park.correlationId,
      });
      continue;
    }
    const delivered = deliveredForAwait(parentLog, stepId, park.name, sinceSeq);
    if (
      delivered !== undefined &&
      !childSawSignal(childLog, park.awaitSeq, delivered.signalId)
    ) {
      if (park.kind === "author") {
        relays.push({
          kind: "signal-deliver",
          name: park.name,
          payload: delivered.payload,
          signalId: delivered.signalId,
        });
      } else {
        relays.push({
          kind: "control-deliver",
          correlationId: park.correlationId,
          decision: delivered.payload,
        });
      }
      continue;
    }
    if (park.kind === "author") {
      const timeout = remainingSignalTimeout(park.timeoutAt, nowMs);
      relays.push({
        kind: "signal-fresh",
        name: park.name,
        ...(timeout !== undefined ? { timeout } : {}),
      });
      continue;
    }
    relays.push({
      kind: "approval-fresh",
      correlationId: park.correlationId,
      stepId: park.stepId,
      attempt: park.attempt,
    });
  }
  if (parentAwait !== undefined) {
    const awaiting = parentAwait;
    const stillOpen = parks.some((park) => park.name === awaiting.name);
    if (!stillOpen) {
      const parentKind = controlParkKindOf(awaiting);
      if (
        parentKind === "signal-relay" ||
        (parentKind === "approval" &&
          approvalLeft === "retire" &&
          !childTerminal)
      ) {
        relays.push({ kind: "signal-abandon", name: awaiting.name });
      } else if (!childTerminal) {
        throw new Error(
          `step ${stepId} ${parentKind} relay on ${awaiting.name} ended while child run ${childRunId} was still going; a control-plane relay cannot be retired`,
        );
      }
    }
  }
  return orderChildRelays(relays, parentAwait?.name);
}

/**
 * Read the snapshot of each approval the plan relays fresh from the stored
 * state of the step that parked on it, before anything is driven.
 */
export async function loadPlannedRelays(
  env: WorkflowRuntimeEnv,
  container: string,
  childRunId: string,
  childStepPathPrefix: readonly string[],
  childState: RunState,
  planned: readonly PlannedChildRelay[],
): Promise<ChildRelay[]> {
  const relays: ChildRelay[] = [];
  for (const relay of planned) {
    if (relay.kind !== "approval-fresh") {
      relays.push(relay);
      continue;
    }
    const load = env.loadParkedApproval;
    const approvalSnapshot =
      load === undefined
        ? undefined
        : await findParkedApprovalSnapshot({
            repoStore: env.repoStore,
            load,
            runId: childRunId,
            stepPathPrefix: childStepPathPrefix,
            state: childState,
            stepId: relay.stepId,
            attempt: relay.attempt,
            correlationId: relay.correlationId,
          });
    if (approvalSnapshot === undefined) {
      throw new Error(
        `${container} cannot resume approval park ${relay.correlationId} of child run ${childRunId}: no step state holds its approval snapshot`,
      );
    }
    relays.push({
      kind: "approval-fresh",
      correlationId: relay.correlationId,
      approvalSnapshot,
    });
  }
  return relays;
}

// The seq of the parent's record that it spawned `childRunId`, or 0.
export function childSpawnSeq(
  parentLog: readonly WorkflowEvent[],
  childRunId: string,
): number {
  for (const event of parentLog) {
    if (event.kind === "ChildSpawned" && event.childRunId === childRunId) {
      return event.seq;
    }
  }
  return 0;
}
