// Workflow-run state shape.
//
// The state machine's transition function consumes events from the
// append-only log and returns a fresh `RunState`. The runtime
// reconstructs state from the log on resume; it never reads stale
// in-memory state across process restart.

import type { ControlParkKind } from "@intx/types/tool-execution";
import { correlationIdFromSignalName } from "@intx/types/signals";

import type {
  RunId,
  SequenceNumber,
  SignalId,
  StepId,
  TerminalRunEvent,
  TerminalRunEventKind,
  TimerId,
  WorkflowEvent,
} from "./events";

export type RunPhase =
  | "pending"
  | "running"
  | "cancelling"
  | "completed"
  | "failed"
  | "cancelled";

export type TerminalRunPhase = "completed" | "failed" | "cancelled";

/** The phase each terminal event settles a run into. */
export const TERMINAL_RUN_EVENT_PHASE = {
  RunCompleted: "completed",
  RunFailed: "failed",
  RunCancelled: "cancelled",
} as const satisfies Record<TerminalRunEventKind, TerminalRunPhase>;

// `Object.hasOwn` keeps an inherited name such as `"toString"` from reading
// as a terminal kind.
function isTerminalRunEventKind(kind: string): kind is TerminalRunEventKind {
  return Object.hasOwn(TERMINAL_RUN_EVENT_PHASE, kind);
}

export function isTerminalRunEvent(
  event: WorkflowEvent,
): event is TerminalRunEvent {
  return isTerminalRunEventKind(event.kind);
}

/**
 * Classify an event discriminator against the terminal-run vocabulary. It
 * takes a plain string because callers read it from an on-disk `type` field
 * that no validator has narrowed to a `WorkflowEvent` kind.
 */
export function classifyTerminalEvent(
  eventType: string,
): { terminal: true; status: TerminalRunPhase } | { terminal: false } {
  if (!isTerminalRunEventKind(eventType)) return { terminal: false };
  return { terminal: true, status: TERMINAL_RUN_EVENT_PHASE[eventType] };
}

export type StepPhase =
  | "in-flight"
  | "awaiting-signal"
  | "awaiting-timer"
  | "completed"
  | "failed"
  | "routed"
  | "cancelled";

export interface StepState {
  stepId: StepId;
  phase: StepPhase;
  currentAttempt: number;
  outputRef?: string;
  lastError?: { message: string };
  awaitingSignal?: {
    name: string;
    timeoutAt?: string;
    parkKind?: ControlParkKind;
    correlationId?: string;
  };
  awaitingTimerId?: TimerId;
}

/**
 * Resolve a control-plane park's kind to a definite value.
 *
 * An explicit `parkKind` (`"input"` or `"signal-relay"`) is returned verbatim.
 * `parkKind` is ABSENT in two cases: a plain `awaitSignal` gate (not a
 * control-plane park at all), and a reserved-channel park committed before the
 * kind was recorded. Callers reach the absent path only on a reserved
 * `signalName(correlationId)` channel, where an absent kind can only be the
 * latter -- a legacy park, which was an `"approval"` by construction (the
 * `input`/`signal-relay` kinds postdate it). A `"signal-relay"` park is on an
 * author-named (non-reserved) channel and always carries its explicit kind, so
 * it never falls to the absent-means-approval default. This function is the
 * SINGLE point of that legacy interpretation; every other read of `parkKind`
 * goes through it rather than re-deriving the rule.
 */
export function controlParkKindOf(awaitingSignal: {
  parkKind?: ControlParkKind;
}): ControlParkKind {
  if (awaitingSignal.parkKind === "input") return "input";
  if (awaitingSignal.parkKind === "signal-relay") return "signal-relay";
  return "approval";
}

/**
 * Whether an awaited signal is an approval park. An approval is parked on a
 * reserved `signalName(correlationId)` channel. A plain `awaitSignal` gate on
 * an author's name records no kind either, so the kind alone would read it
 * as an approval.
 */
export function isApprovalPark(awaitingSignal: {
  name: string;
  parkKind?: ControlParkKind;
}): boolean {
  return (
    controlParkKindOf(awaitingSignal) === "approval" &&
    correlationIdFromSignalName(awaitingSignal.name) !== undefined
  );
}

export interface ChildState {
  childRunId: RunId;
  spawnedBy: StepId;
  cancelRequested: boolean;
  terminalStatus?: "completed" | "failed" | "cancelled";
  /**
   * Reduced from `ChildCompleted.abortedTeardown`: a `failed` terminal that is
   * a parent-cascade abort teardown rather than a genuine body failure. The
   * onTrigger resume classifier reads it to end a torn-down `tolerate` section
   * rather than resurrect it. See `ChildCompleted`.
   */
  abortedTeardown?: boolean;
}

export interface PendingTimer {
  timerId: TimerId;
  fireAt: string;
  stepId?: StepId;
}

export interface QueuedSignal {
  id: SignalId;
  payload: unknown;
}

/** A signal queued for one correlation id. `signalName` is matched on consume. */
export interface CorrelatedQueuedSignal {
  id: SignalId;
  payload: unknown;
  signalName: string;
}

export interface RunState {
  runId: RunId;
  phase: RunPhase;
  definitionHash?: string;
  lastSeq: SequenceNumber;
  steps: Map<StepId, StepState>;
  children: Map<RunId, ChildState>;
  pendingTimers: Map<TimerId, PendingTimer>;
  /** Run-lifetime dedup for `SignalReceived`. */
  observedSignalIds: Set<SignalId>;
  /** Queue per signal name for pre-await delivery. */
  unconsumedSignals: Map<string, QueuedSignal[]>;
  /**
   * Queue per correlation id. Name FIFO never reads or writes this map.
   * A queued entry is consumed only by a `SignalAwaited` whose
   * `correlationId` and `signalName` both match.
   */
  unconsumedByCorrelation: Map<string, CorrelatedQueuedSignal[]>;
  /**
   * Claim-check identities consumed by this run's `RunStarted` events: a
   * `consumedDeliveryKey` or a `consumedMessageId`. The kind handler
   * rejects a re-issued `RunStarted` whose identity appears here. v1 only
   * ever issues `RunStarted` once per run, so the set has at most one
   * entry, but the invariant is enforced regardless so resume-after-crash
   * with partial commits stays well-defined.
   */
  consumedIdentities: Set<string>;
  cancelReason?: string;
}

export function emptyState(runId: RunId): RunState {
  return {
    runId,
    phase: "pending",
    lastSeq: 0,
    steps: new Map(),
    children: new Map(),
    pendingTimers: new Map(),
    observedSignalIds: new Set(),
    unconsumedSignals: new Map(),
    unconsumedByCorrelation: new Map(),
    consumedIdentities: new Set(),
  };
}

export function isTerminalRunPhase(phase: RunPhase): boolean {
  return phase === "completed" || phase === "failed" || phase === "cancelled";
}

export function decideTerminalRunFlip(phase: RunPhase): TerminalRunPhase {
  switch (phase) {
    case "completed":
      return "completed";
    case "failed":
      return "failed";
    case "cancelled":
      return "cancelled";
    case "pending":
    case "running":
    case "cancelling":
      throw new Error(`decideTerminalRunFlip: non-terminal run phase ${phase}`);
    default: {
      const unexpected: never = phase;
      throw new Error(
        `decideTerminalRunFlip: unexpected run phase ${String(unexpected)}`,
      );
    }
  }
}

export function isTerminalStepPhase(phase: StepPhase): boolean {
  return (
    phase === "completed" ||
    phase === "failed" ||
    phase === "routed" ||
    phase === "cancelled"
  );
}
