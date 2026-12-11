import { type } from "arktype";
import type {
  AssistantTurn,
  ConversationTurn,
  LastCycleSource,
  PartialMessage,
  TokenUsage,
} from "./conversation";
import type { InferenceError, InferenceOptions } from "./inference-config";
import type { ToolAuthorization } from "./grants";
import type { InboundMessage } from "./mail-transport";
import type { SignalKind } from "./signals";
import { ApprovalSnapshot, ToolCall, type ToolResult } from "./tool-execution";

// ---------------------------------------------------------------------------
// Agent Reactor (INFERENCE.md § Agent Reactor)
// ---------------------------------------------------------------------------

/**
 * Gate types that can block the reactor.
 *
 * (INFERENCE.md § Gates)
 */
export const GateType = type.enumerated(
  "approval",
  "payment",
  "credential",
  "budget",
  "child_completion",
  "message_response",
);
export type GateType = typeof GateType.infer;

/**
 * Fork mode. `independent` creates a divergent reactor with its own context.
 * `child` creates a reactor that reports results back to the parent.
 *
 * (INFERENCE.md § Forking)
 */
export const ForkMode = type.enumerated("independent", "child");
export type ForkMode = typeof ForkMode.infer;

/**
 * A pending async operation registered in the reactor's async state.
 * Correlates an outbound message (or payment/approval request) to the
 * expected inbound response.
 *
 * (INFERENCE.md § Correlation)
 */
export type PendingOperation = {
  correlationId: string;
  kind: SignalKind;
  registeredAt: number;
  gateId: string;
  /**
   * Absolute deadline (epoch ms) for the gate that parks this operation.
   * Persisted so that rehydration after a restart re-arms the gate with the
   * remaining time against the original deadline rather than restarting the
   * countdown. Absent for operations parked with no deadline.
   */
  timeoutAt?: number;
  /**
   * The tool call that was suspended when this operation parked. Captured for
   * `kind: "approval"` operations minted from the ask flow so the approved
   * call can be re-run on resume. Absent for operations parked by the
   * director path (async-tool pending markers), which carry no tool call.
   */
  suspendedCall?: ToolCall;
  /**
   * Approver-facing snapshot of `suspendedCall`, built at the authz `ask`
   * branch from the tool definition and the live arguments. A sibling of
   * `suspendedCall`, not a widening of it: `suspendedCall` is the re-dispatch
   * artifact, this is what the approver decides on. Present only for ask-rail
   * operations that carry a `suspendedCall`; absent for async-tool pending
   * markers. Threaded through the suspend hops to the hub co-write.
   */
  approvalSnapshot?: ApprovalSnapshot;
  /**
   * The turn that parked this operation. A turn is one inbound request, and
   * its id spans every cycle and every resume of that request. The resume of
   * this operation continues this turn.
   */
  turnId: string;
  /**
   * Whether a live gate parks this operation. An ask-rail approval and an
   * operation a director suspend waits on have a gate (`gateId`); an async
   * pending marker that no turn waits on has none. A restart re-arms a gate
   * only for a gated operation, so a marker comes back with no gate.
   */
  gated: boolean;
};

/**
 * Validator for a {@link PendingOperation} read back from an agent's durable
 * state, by the agent's own store and by the Hub's copy of it. `turnId` is
 * optional here because state written before turn ids existed has none; the
 * reactor gives such an operation a legacy id when it loads it. `gated` is
 * optional because older state has none; the reactor treats such an
 * operation as gated, which is how that state was rehydrated.
 */
export const PersistedPendingOperation = type({
  correlationId: "string",
  kind: "'approval'",
  registeredAt: "number",
  gateId: "string",
  "timeoutAt?": "number",
  "suspendedCall?": ToolCall,
  "approvalSnapshot?": ApprovalSnapshot,
  "turnId?": "string",
  "gated?": "boolean",
});
export type PersistedPendingOperation = typeof PersistedPendingOperation.infer;

// The persisted schema and the in-memory PendingOperation type are two
// separate declarations kept in lockstep. arktype passes undeclared keys
// through at runtime, so dropping `suspendedCall?` from the schema would not
// surface as a runtime failure. Projecting the field off the schema's
// inferred type makes the declaration load-bearing: the indexed access
// errors under `tsc` if the schema stops carrying the field, and the return
// annotation pins its persisted type to `ToolCall`.
const _persistedSuspendedCall = (
  op: typeof PersistedPendingOperation.infer,
): ToolCall | undefined => op.suspendedCall;
void _persistedSuspendedCall;

// Same lockstep guard for the approval snapshot: the persisted schema must
// keep carrying `approvalSnapshot` so a rehydrated pending operation still
// exposes it. The projection errors under `tsc` if the schema drops the field.
const _persistedApprovalSnapshot = (
  op: typeof PersistedPendingOperation.infer,
): ApprovalSnapshot | undefined => op.approvalSnapshot;
void _persistedApprovalSnapshot;

// Same lockstep guard for the turn id: the persisted schema must keep
// carrying `turnId` so a rehydrated pending operation resumes its own turn.
// The second projection errors under `tsc` if the in-memory type stops
// requiring the field.
const _persistedTurnId = (
  op: typeof PersistedPendingOperation.infer,
): string | undefined => op.turnId;
void _persistedTurnId;
const _pendingTurnId = (op: PendingOperation): string => op.turnId;
void _pendingTurnId;

// Same lockstep guard for `gated`: the persisted schema must keep carrying
// it so a restart re-arms a gate only for an operation that had one. The
// second projection errors under `tsc` if the in-memory type stops
// requiring the field.
const _persistedGated = (
  op: typeof PersistedPendingOperation.infer,
): boolean | undefined => op.gated;
void _persistedGated;
const _pendingGated = (op: PendingOperation): boolean => op.gated;
void _pendingGated;

/**
 * Complete reactor state visible to the director decision function.
 *
 * `tokenUsage` is the cumulative usage across the session.
 *
 * `lastCycleUsage` and `lastCycleSource` describe the most recent
 * *successful* inference call. They move together: both null before the
 * first completion; every `inference.done` sets both atomically.
 * `inference.error` does not clear either — the pair always reflects the
 * last cycle that produced a well-defined turn and usage. The director's
 * `afterInferenceDone` hook fires only on `inference.done`, so policy
 * code never observes a torn or stale-vs-fresh window.
 *
 * The per-cycle values support compaction triggers that key off recent
 * input cost rather than session totals, and state-aware policies (cost
 * gating, budget caps, governance triggers) that need to attribute
 * usage to the source that produced it.
 *
 * (INFERENCE.md § Agent Reactor › Director Decision Function)
 */
export type ReactorState = {
  turns: ConversationTurn[];
  activeForks: { forkId: string; mode: ForkMode }[];
  pendingOperations: PendingOperation[];
  activeGates: { gateId: string; type: GateType; timeoutAt: number }[];
  tokenUsage: TokenUsage;
  lastCycleUsage: TokenUsage | null;
  lastCycleSource: LastCycleSource | null;
  sessionId: string;
};

/**
 * Actions the director can direct the reactor to take.
 *
 * (INFERENCE.md § Agent Reactor › Actions)
 */
export type ReactorAction =
  | {
      type: "infer";
      options?: InferenceOptions;
    }
  | {
      type: "execute_tools";
      calls: ToolCall[];
      parallel?: boolean;
      addToHistory?: boolean;
    }
  | {
      type: "suspend";
      gate: {
        type: GateType;
        gateId: string;
        timeoutMs: number;
        correlationId?: string;
      };
    }
  | {
      type: "fork";
      mode: ForkMode;
      forkId: string;
    }
  | {
      type: "emit";
      eventType: `custom.${string}`;
      data: Record<string, unknown>;
    }
  | {
      type: "reply";
      content: string;
    }
  | { type: "checkpoint"; message: string }
  | { type: "compact"; compactor: string; reason: string }
  | { type: "wait" }
  | { type: "done" };

/**
 * The capabilities object passed to the director. Mirrors the `ReactorAction`
 * union — provides a type-safe way for the director to construct actions.
 *
 * (INFERENCE.md § Agent Reactor › Director Decision Function)
 */
export type ReactorCapabilities = {
  infer(options?: InferenceOptions): ReactorAction;
  executeTools(
    calls: ToolCall[],
    parallel?: boolean,
    addToHistory?: boolean,
  ): ReactorAction;
  suspend(gate: {
    type: GateType;
    gateId: string;
    timeoutMs: number;
    correlationId?: string;
  }): ReactorAction;
  fork(mode: ForkMode, forkId: string): ReactorAction;
  emit(
    eventType: `custom.${string}`,
    data: Record<string, unknown>,
  ): ReactorAction;
  reply(content: string): ReactorAction;
  checkpoint(message?: string): ReactorAction;
  compact(compactor: string, reason: string): ReactorAction;
  wait(): ReactorAction;
  done(): ReactorAction;
};

/**
 * The inbound events delivered to the director decision function.
 *
 * `resume.execute_tools` is raised by the reactor when an approval resolves
 * and a parked tool call must be re-run on resume. It carries the calls the
 * reactor is about to dispatch, before those calls' `tool.done` events
 * arrive. The reactor drives the execution; the director decides what follows
 * the results. The approval applies only to the `execute_tools` action that
 * the director returns for this event, in this cycle, and only to a call with
 * the same id, name and arguments. A call the director changes, defers to a
 * later cycle or never runs loses the approval and hits its ask gate again.
 * Nothing about the approval persists.
 *
 * `resume.tool_result` is raised by the reactor when a parked approval ends
 * without running its tool — a rejected decision or a gate timeout. It carries
 * a synthetic error tool result that answers the parked call so history stays
 * well-formed. The reactor appends it to history before the director decides.
 * No tool runs, so no `tool.done` follows it.
 *
 * (INFERENCE.md § Agent Reactor › Reactor Structure)
 */
export type ReactorInboundEvent =
  | { type: "message.received"; message: InboundMessage }
  | {
      type: "inference.done";
      turn: AssistantTurn;
      usage: TokenUsage;
      source: LastCycleSource;
    }
  | { type: "inference.error"; error: InferenceError; partial: PartialMessage }
  | { type: "tool.done"; result: ToolResult }
  | {
      type: "reactor.gate.cleared";
      gateId: string;
      reason: "resolved" | "timeout" | "shutdown";
    }
  | { type: "resume.execute_tools"; calls: ToolCall[] }
  | { type: "resume.tool_result"; result: ToolResult }
  | { type: "abort"; reason: AbortReason };

/**
 * The core director is a single decision function: given an event and the
 * current reactor state, return one or more actions.
 *
 * If the director throws, the reactor catches the exception, emits
 * `reactor.error`, and initiates graceful shutdown.
 *
 * (INFERENCE.md § Reactor Director › Core Director)
 */
export interface ReactorDirector {
  decide(
    event: ReactorInboundEvent,
    state: ReactorState,
    capabilities: ReactorCapabilities,
  ): Promise<ReactorAction | ReactorAction[]>;
}

// ---------------------------------------------------------------------------
// Director Extension Hooks (INFERENCE.md § Reactor Director › Extension Hooks)
// ---------------------------------------------------------------------------

/**
 * Decision returned by a `BeforeToolExtension`.
 *
 * - `allow` — the tool proceeds.
 * - `block` — the tool is answered with an error result carrying `reason`;
 *   the call is done.
 * - `suspend` — the call is parked awaiting an external decision. The reactor
 *   registers `gate`, persists `pendingOp`, and does not answer the call: it
 *   is neither run nor error-completed. `gate.timeoutAt` is the absolute
 *   deadline (epoch ms) so the reactor can compute the remaining time; the
 *   `correlationId` on both `gate` and `pendingOp` ties an inbound resolution
 *   back to the suspension. `pendingOp` has no `turnId`: the extension does
 *   not know the turn, so the reactor adds the running turn's id.
 *
 * Any decision can carry the `authorization` the extension resolved for the
 * call.
 */
export type BeforeToolDecision = (
  | { type: "allow" }
  | { type: "block"; reason: string }
  | {
      type: "suspend";
      gate: {
        type: GateType;
        gateId: string;
        correlationId: string;
        timeoutAt: number;
      };
      pendingOp: Omit<PendingOperation, "turnId" | "gated">;
    }
) & { authorization?: ToolAuthorization };

/**
 * Extension that runs before a tool call is executed. Returns a
 * `BeforeToolDecision`: `allow` lets the call run, `block` answers it with an
 * error result, `suspend` parks it awaiting an external decision.
 *
 * `ctx.approved` is true only when an approver approved this exact call's
 * suspension and the reactor now runs that call. An extension that can
 * suspend lets an approved call through the gate it would raise. The reactor
 * holds no approval state between runs, so a later call with the same id is
 * not approved.
 */
export type BeforeToolContext = { approved: boolean };

export interface BeforeToolExtension {
  beforeTool(
    call: ToolCall,
    state: ReactorState,
    signal: AbortSignal,
    ctx: BeforeToolContext,
  ): Promise<BeforeToolDecision>;
}

/**
 * Extension that runs after a tool result is produced. Can modify the result
 * (redaction, enrichment, audit logging). Extensions run in order.
 */
export interface AfterToolExtension {
  afterTool(
    result: ToolResult,
    call: ToolCall,
    state: ReactorState,
    signal: AbortSignal,
  ): Promise<ToolResult>;
}

// ---------------------------------------------------------------------------
// Abort Reasons (INFERENCE.md § Abort Handling)
// ---------------------------------------------------------------------------

/**
 * Reason codes for the `abort` reactor event. The reason determines the
 * appropriate cleanup action.
 *
 * (INFERENCE.md § Abort Handling › Abort Reasons)
 */
export const AbortReason = type.enumerated(
  "user_disconnect",
  "wallet_exhaustion",
  "admin_kill",
  "session_timeout",
  "credential_revocation",
);
export type AbortReason = typeof AbortReason.infer;
