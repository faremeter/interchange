// Workflow-run event vocabulary.
//
// The event log on the `workflow-run` kind is the audit ledger for a
// run. Each event is the smallest committed unit of progress; events
// monotonically increase their `seq` per run, and the log is
// append-only.
//
// The transition function in `transition.ts` validates which events are
// legal in which states. See the design spec section 4 for the full
// narrative of the cancellation, signal, and timer invariants.

import type { ControlParkKind } from "@intx/types/tool-execution";

export type RunId = string;
export type StepId = string;
export type AttemptId = number;
export type SequenceNumber = number;
export type SignalId = string;
export type TimerId = string;

/**
 * Cancellation source. The state machine validates shape only; the
 * `workflow-run` kind handler validates that the signing principal is
 * consistent with the declared origin.
 *
 * - `self`               -- the workflow process cancelling its own run.
 * - `supervisor-drain`   -- the sidecar supervisor escalating a drain
 *                           timeout against a `cancel`-behavior step.
 * - `supervisor-operator`-- an operator cancellation routed through the
 *                           supervisor.
 * - `hub-admin`          -- a privileged hub-administration cancellation.
 */
export type CancelOrigin =
  | "self"
  | "supervisor-drain"
  | "supervisor-operator"
  | "hub-admin";

export const CANCEL_ORIGINS: readonly CancelOrigin[] = [
  "self",
  "supervisor-drain",
  "supervisor-operator",
  "hub-admin",
];

export function isCancelOrigin(value: string): value is CancelOrigin {
  return CANCEL_ORIGINS.some((origin) => origin === value);
}

interface EventBase {
  /** Monotonically increasing per run, assigned at commit time. */
  seq: SequenceNumber;
  /** ISO-8601 commit timestamp. */
  at: string;
}

export interface RunStarted extends EventBase {
  kind: "RunStarted";
  runId: RunId;
  definitionHash: string;
  trigger: { type: string; payload: unknown };
  /**
   * Claim-check identity of the mail that fired this run, recorded so the
   * workflow-run repo participates in the per-address claim-check dedup
   * on respawn-after-crash. `consumedDeliveryKey` records a sender-scoped
   * entry's delivery key and `consumedMessageId` records a legacy entry's
   * bare Message-ID (see `ConsumedMailIdentity`). An event carries at most
   * one of the two, and the state machine rejects one that carries both.
   * Both are omitted for non-mail triggers.
   *
   * The state machine enforces dedup against the run-scoped
   * `consumedIdentities` set (a re-issued `RunStarted` for an already
   * consumed identity is rejected). One set holds both kinds: a delivery
   * key starts with the reserved `mail-` prefix, and the hub refuses relayed
   * mail whose Message-ID starts with it, so a key never equals a
   * Message-ID that the hub relayed. The wider per-address FIFO invariant
   * lives in the queue substrate: the first mail produces this RunStarted,
   * live follow-up mail can become SignalReceived, and mail that reaches a
   * terminal stable run is rejected without another RunStarted. The
   * runtime body has no role in ordering the queue.
   */
  consumedDeliveryKey?: string;
  consumedMessageId?: string;
}

/**
 * The claim-check identity of the mail a run consumes: the delivery key of a
 * sender-scoped entry, or the bare Message-ID of a legacy entry. Exactly one
 * is present.
 */
export type ConsumedMailIdentity =
  | { deliveryKey: string; messageId?: never }
  | { messageId: string; deliveryKey?: never };

export interface StepStarted extends EventBase {
  kind: "StepStarted";
  stepId: StepId;
  attempt: AttemptId;
  input: { ref: string };
}

export interface StepCompleted extends EventBase {
  kind: "StepCompleted";
  stepId: StepId;
  attempt: AttemptId;
  output: { ref: string };
}

export interface StepFailed extends EventBase {
  kind: "StepFailed";
  stepId: StepId;
  attempt: AttemptId;
  error: { message: string; code?: string };
  retriesExhausted: boolean;
  /**
   * The handler step this failure routes to. When present, the reducer lands
   * the step in the `routed` terminal phase instead of `failed`, so the
   * run-level failure scan does not count it. Absent for an unrouted failure,
   * which lands `failed`.
   */
  routedTo?: StepId;
}

export interface AttemptScheduled extends EventBase {
  kind: "AttemptScheduled";
  stepId: StepId;
  nextAttempt: AttemptId;
  /** Must reference a prior `TimerSet` whose `stepId` is this step. */
  timerId: TimerId;
  fireAt: string;
}

export interface SignalAwaited extends EventBase {
  kind: "SignalAwaited";
  stepId: StepId;
  signalName: string;
  timeoutAt?: string;
  /**
   * The control-plane park kind, recorded so it survives a crash/reconnect:
   * the reduced state alone cannot tell an `"input"` park (snapshot-less,
   * never hub-registered) from an `"approval"` park, and the parked-
   * correlation recovery must skip the former rather than throw looking for a
   * snapshot it never had. Absent on a plain `awaitSignal` gate (not a
   * control-plane park) and on logs written before the input kind existed --
   * both read back as `"approval"` at the reducer, which is correct because
   * every reserved-channel park before this change was an approval.
   */
  parkKind?: ControlParkKind;
  /**
   * Addresses this park by id. A delivery pairs only when this id and
   * `signalName` both match. Absent on a name-FIFO park: plain gates, loop
   * relays, and signal-relay parks logged before correlated addressing.
   */
  correlationId?: string;
}

export interface SignalReceived extends EventBase {
  kind: "SignalReceived";
  signalName: string;
  signalId: SignalId;
  payload: unknown;
  /**
   * Addresses a correlated park. Pairing requires this id and `signalName`
   * to match the park. A name mismatch dedups `signalId` and leaves the
   * park and both queues untouched. Absent on a name-FIFO delivery.
   */
  correlationId?: string;
}

/**
 * Retire a step's outstanding `signal-relay` await without delivering a
 * payload. An onTrigger container that proxied a body child's author-named
 * `awaitSignal` up onto its own log commits this when the body progresses by
 * another exit -- its own await timeout, or any later body event -- before the
 * external signal arrives, so a late signal does not resolve a park the body no
 * longer waits on. Distinct from `SignalReceived`: nothing is delivered, the
 * await is simply torn down. A container also commits this for an approval it
 * was relaying when the body ended, so the await cannot swallow its next park.
 * A step that fails while it waits on an approval commits it for that
 * approval: the failure names only the step, the run can go on without the
 * step, and whoever offers the approval for a decision needs its name to
 * withdraw it.
 */
export interface SignalAwaitAbandoned extends EventBase {
  kind: "SignalAwaitAbandoned";
  stepId: StepId;
  signalName: string;
  /**
   * The correlated park being retired. When both this and the live park
   * carry an id, they must match. Absent on a name-addressed retire.
   */
  correlationId?: string;
}

export interface TimerSet extends EventBase {
  kind: "TimerSet";
  timerId: TimerId;
  fireAt: string;
  stepId?: StepId;
}

export interface TimerFired extends EventBase {
  kind: "TimerFired";
  timerId: TimerId;
}

export interface CancelRequested extends EventBase {
  kind: "CancelRequested";
  reason: string;
  origin: CancelOrigin;
}

export interface CancelPropagated extends EventBase {
  kind: "CancelPropagated";
  stepId: StepId;
}

export interface ChildSpawned extends EventBase {
  kind: "ChildSpawned";
  stepId: StepId;
  childRunId: RunId;
  /**
   * The lookup ref the parent used to resolve the child
   * `WorkflowDefinition`. The child run's own `RunStarted` event
   * carries the content-addressed `definitionHash`; this field is the
   * parent-side breadcrumb that points at which child definition was
   * requested, not the cryptographic identity of what was actually
   * instantiated. Downstream consumers correlating parent and child
   * audit trails should join on `childRunId`, not this ref.
   */
  childDefinitionRef: string;
}

export interface ChildCancelRequested extends EventBase {
  kind: "ChildCancelRequested";
  childRunId: RunId;
}

export interface ChildCompleted extends EventBase {
  kind: "ChildCompleted";
  childRunId: RunId;
  terminalStatus: "completed" | "failed" | "cancelled";
  /**
   * Set when a `failed` terminal is a parent-cascade abort teardown (the
   * container aborted, and an in-process suspendable body cannot durably
   * self-cancel, so it settles `failed` locally) rather than a genuine body
   * failure. It is the durable record of the live `abort.aborted` fact the
   * suspendable-occurrence drive keys the section's "end, do not re-arm"
   * decision on, so the crash-resume classifier can make the same decision --
   * a torn-down `tolerate` section must stay ended on resume, not resurrect.
   * Absent (older logs, or a genuine failure) reads as a body-caused failure.
   */
  abortedTeardown?: boolean;
}

export interface RunCompleted extends EventBase {
  kind: "RunCompleted";
}

export interface RunFailed extends EventBase {
  kind: "RunFailed";
  error: { message: string };
}

export interface RunCancelled extends EventBase {
  kind: "RunCancelled";
}

export type WorkflowEvent =
  | RunStarted
  | StepStarted
  | StepCompleted
  | StepFailed
  | AttemptScheduled
  | SignalAwaited
  | SignalReceived
  | SignalAwaitAbandoned
  | TimerSet
  | TimerFired
  | CancelRequested
  | CancelPropagated
  | ChildSpawned
  | ChildCancelRequested
  | ChildCompleted
  | RunCompleted
  | RunFailed
  | RunCancelled;

export type TerminalRunEvent = RunCompleted | RunFailed | RunCancelled;

export type TerminalRunEventKind = TerminalRunEvent["kind"];

export const WORKFLOW_EVENT_KINDS = [
  "RunStarted",
  "StepStarted",
  "StepCompleted",
  "StepFailed",
  "AttemptScheduled",
  "SignalAwaited",
  "SignalReceived",
  "SignalAwaitAbandoned",
  "TimerSet",
  "TimerFired",
  "CancelRequested",
  "CancelPropagated",
  "ChildSpawned",
  "ChildCancelRequested",
  "ChildCompleted",
  "RunCompleted",
  "RunFailed",
  "RunCancelled",
] as const satisfies readonly WorkflowEvent["kind"][];

// `satisfies` rejects an unknown kind but not a missing one. A kind left out
// of the list becomes a required key here, so the build names it.
const _everyWorkflowEventKindListed: Record<
  Exclude<WorkflowEvent["kind"], (typeof WORKFLOW_EVENT_KINDS)[number]>,
  never
> = {};

/**
 * Narrow an on-disk `type` discriminator to a workflow event kind, or
 * `undefined` when it names none. Comparing the narrowed value with a kind
 * that does not exist then fails the build.
 */
export function workflowEventKindOf(
  type: string,
): WorkflowEvent["kind"] | undefined {
  return WORKFLOW_EVENT_KINDS.find((kind) => kind === type);
}

export const TERMINAL_RUN_EVENT_KINDS = [
  "RunCompleted",
  "RunFailed",
  "RunCancelled",
] as const satisfies readonly TerminalRunEventKind[];

// The same check for the terminal kinds.
const _everyTerminalRunEventKindListed: Record<
  Exclude<TerminalRunEventKind, (typeof TERMINAL_RUN_EVENT_KINDS)[number]>,
  never
> = {};
