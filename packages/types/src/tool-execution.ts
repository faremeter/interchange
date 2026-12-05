import { type } from "arktype";

// ---------------------------------------------------------------------------
// Tool Execution (ARCHITECTURE.md § Tools, INFERENCE.md § Tool Execution)
// ---------------------------------------------------------------------------

/**
 * A tool call as requested by the model. Carries the provider-assigned call
 * ID, the tool name, and the parsed arguments.
 *
 * (INFERENCE.md § Message Format › Content Types)
 */
export const ToolCall = type({
  id: "string",
  name: "string",
  arguments: "Record<string, unknown>",
});
export type ToolCall = typeof ToolCall.infer;

/**
 * Approver-facing snapshot of the tool call awaiting approval. Built at the
 * authz `ask` branch from the tool's definition and the live call, then
 * threaded unchanged from the reactor's pending operation through every
 * suspend hop to the hub co-write that records it on the approval row.
 *
 * `name`, `description`, and `inputSchema` mirror the {@link ToolDefinition};
 * `arguments` is the live call's arguments. Carried as a sibling of the pending
 * operation's `suspendedCall`, never folded into {@link ToolCall}, so the
 * re-dispatch artifact and the approval snapshot stay separate concerns.
 */
export const ApprovalSnapshot = type({
  name: "string",
  description: "string",
  inputSchema: "Record<string, unknown>",
  arguments: "Record<string, unknown>",
});
export type ApprovalSnapshot = typeof ApprovalSnapshot.infer;

/**
 * The kind of a control-plane park: a step suspended awaiting an external
 * event. `"approval"` and `"input"` park on a reserved
 * `signalName(correlationId)` channel; `"signal-relay"` parks on an
 * author-chosen name.
 *
 * - `"approval"` -- the step parked on a tool/authz gate and REQUIRES an
 *   {@link ApprovalSnapshot}; the runtime notifies the host (`env.onPark`) so
 *   the sidecar co-writes the approval/correlation rows the hub registers.
 * - `"input"` -- an onTrigger section container parked awaiting its next
 *   event (e.g. the next mail, which starts the next body run). An agent step
 *   never parks on it. It carries NO snapshot and does NOT notify the host:
 *   the run's owner delivers the input on the same channel and the section
 *   re-arms. It is a runtime-local
 *   concept -- deliberately NOT a {@link SignalKind}, so it never touches the
 *   approval-routing machinery (IPC register frames, the hub co-write, the
 *   approval columns).
 * - `"signal-relay"` -- an onTrigger section container parked on an
 *   author-named signal so a body child's `awaitSignal` on that name is
 *   serviced through the deployment run: the external signal is delivered to
 *   the parent run and the runtime relays it down into the live body child.
 *   The channel name is the author's free-form signal name, NOT a reserved
 *   `signalName(correlationId)`, so recovery must branch on this kind BEFORE
 *   assuming the awaited name is a reserved control-plane channel. Carries no
 *   snapshot and is not hub-registered.
 *
 * The kinds are distinguished by an EXPLICIT discriminant everywhere the kind
 * flows -- never inferred from the presence or absence of a snapshot, which
 * would silently reclassify a malformed snapshot-less approval as another
 * park kind rather than failing loud.
 */
export const ControlParkKind = type.enumerated(
  "approval",
  "input",
  "signal-relay",
);
export type ControlParkKind = typeof ControlParkKind.infer;

/**
 * Maximum serialized size, in UTF-8 bytes, of an {@link ApprovalSnapshot} that
 * crosses a trust boundary. A tool `inputSchema` is normally single-digit KB;
 * a snapshot approaching this bound is malformed or hostile and is rejected at
 * the parse boundary rather than co-written onto an approval row.
 */
export const APPROVAL_SNAPSHOT_MAX_BYTES = 131072;

/**
 * {@link ApprovalSnapshot} bounded to {@link APPROVAL_SNAPSHOT_MAX_BYTES}.
 * Parse the snapshot through this validator where it crosses a trust boundary
 * (the `park.notify` IPC frame, the `parked-correlations.response` IPC frame,
 * and the sidecar→hub register frame); internal hops use the unbounded
 * {@link ApprovalSnapshot}. `.narrow` bounds the runtime check only — its
 * inferred type is identical to {@link ApprovalSnapshot} — so the cap holds only
 * where a frame is actually parsed, not merely typed.
 */
export const BoundedApprovalSnapshot = ApprovalSnapshot.narrow(
  (snapshot, ctx) => {
    const bytes = new TextEncoder().encode(JSON.stringify(snapshot)).length;
    return (
      bytes <= APPROVAL_SNAPSHOT_MAX_BYTES ||
      ctx.mustBe(`at most ${APPROVAL_SNAPSHOT_MAX_BYTES} bytes when serialized`)
    );
  },
);
export type BoundedApprovalSnapshot = typeof BoundedApprovalSnapshot.infer;

/**
 * Result of a tool execution. `content` is text or structured data the model
 * sees as the tool result. `detail` is additional data that the harness may
 * use (e.g., for validation or audit) but that is not shown to the model.
 *
 * When `isError` is true the model sees the result as an error. When
 * `pendingMarker` is present the tool is async — the reactor registers the
 * correlation ID and waits for a matching inbound message.
 *
 * (INFERENCE.md § Tool Execution Semantics)
 */
export const ToolResult = type({
  callId: "string",
  content: "string | Record<string, unknown>",
  "detail?": "unknown",
  "isError?": "boolean",
  "pendingMarker?": {
    status: "'pending'",
    correlationId: "string",
  },
});
export type ToolResult = typeof ToolResult.infer;

/**
 * The tool runner interface. The harness implements this; the reactor calls
 * it when the director requests tool execution.
 *
 * Parallel execution is modeled by calling `run` concurrently for each call
 * in a batch — the interface is per-call, not per-batch.
 *
 * (ARCHITECTURE.md § Agent Harness › Tools)
 */
export interface ToolRunner {
  /**
   * Execute a single tool call. Resolves with the result. Must not throw —
   * errors are returned as `ToolResult` with `isError: true`.
   */
  run(call: ToolCall, signal: AbortSignal): Promise<ToolResult>;
}

/**
 * Configured tool definition exposed to the model. The harness registers
 * available tools; the reactor passes this list to the inference provider as
 * part of each request.
 *
 * (ARCHITECTURE.md § Agent Harness › Tools)
 */
export const ToolDefinition = type({
  name: "string",
  description: "string",
  inputSchema: "Record<string, unknown>",
});
export type ToolDefinition = typeof ToolDefinition.infer;
