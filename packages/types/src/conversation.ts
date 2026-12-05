import { type } from "arktype";

// ---------------------------------------------------------------------------
// Inference Event Building Blocks (INFERENCE.md § Event Protocol)
// ---------------------------------------------------------------------------

/**
 * Partial assistant message accumulated during streaming. Carries all
 * content blocks seen so far so late-joining subscribers receive current
 * state without replaying deltas.
 *
 * `text` and `thinking` are cumulative across every emitted delta of
 * that kind in the current turn — intentionally flat, even when the
 * harness's per-index block tracking has split the stream into
 * multiple ThinkingBlocks or TextBlocks. Consumers that need per-block
 * structure walk the finalized inference.done turn's content[]; this
 * snapshot is the live "what bytes has the assistant streamed so
 * far" view.
 *
 * (INFERENCE.md § Event Protocol › Partial State)
 */
export const PartialMessage = type({
  text: "string",
  "thinking?": "string",
  "toolCalls?": type({
    id: "string",
    name: "string",
    partialArguments: "string",
  }).array(),
});
export type PartialMessage = typeof PartialMessage.infer;

/**
 * Token usage for a single inference call. Cache read/write counts are
 * provider-specific and may be zero when the provider does not report them.
 *
 * (INFERENCE.md § Token Accounting)
 */
export const TokenUsage = type({
  input: "number",
  output: "number",
  cacheRead: "number",
  cacheWrite: "number",
  thinking: "number",
});
export type TokenUsage = typeof TokenUsage.infer;

/** Zero usage, as a new object per call so no two holders share one. */
export function emptyTokenUsage(): TokenUsage {
  return { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, thinking: 0 };
}

/**
 * Slim source descriptor stamped onto `inference.usage` / `inference.done`
 * events and onto `ReactorState.lastCycleSource`.
 *
 * Carries enough identity for state-aware policies (cost gating, budget
 * caps, governance triggers, audit) to attribute usage to a specific
 * inference source without re-reading the live, mutable `InferenceSource`
 * the harness owns.
 *
 * Deliberately a strict subset of `InferenceSource` — `apiKey` and
 * `baseURL` are intentionally excluded. Credentials and endpoints must
 * not leak to director-side policy code or to external event consumers.
 * Any code path that needs the full source obtains it through the
 * harness's source registry, not through this descriptor.
 *
 * `sourceId` aliases `InferenceSource.id` to disambiguate from message
 * ids, turn ids, and session ids in director-side code where `id` alone
 * would be ambiguous.
 */
export const LastCycleSource = type({
  sourceId: "string",
  provider: "string",
  model: "string",
});
export type LastCycleSource = typeof LastCycleSource.infer;

// ---------------------------------------------------------------------------
// Internal Turn Format (INFERENCE.md § Message Format)
// ---------------------------------------------------------------------------

/**
 * A single content block within a conversation turn. Provider-agnostic.
 *
 * (INFERENCE.md § Message Format › Content Types)
 */
const TextBlock = type({
  type: "'text'",
  text: "string",
  // Opaque provider signature authenticating this block, echoed back
  // verbatim on follow-up turns. Gemini attaches a `thoughtSignature` to
  // output parts (including plain text); absent for providers that do not
  // sign this block kind.
  "signature?": "string",
});

/**
 * How a media payload is carried by a content block. One of three
 * variants: inline as a base64-encoded string, by reference to an
 * opaque provider-native handle (e.g. a Gemini fileUri, an Anthropic
 * file_id), or by public URL the provider fetches itself. The wire
 * shape each provider expects is built by the provider adapter;
 * MediaSource is the internal, provider-agnostic representation.
 *
 * (INFERENCE.md § Generalized Multimodal Taxonomy)
 */
const MediaSourceBase64 = type({
  kind: "'base64'",
  mimeType: "string",
  data: "string",
});

const MediaSourceFileReference = type({
  kind: "'file-reference'",
  mimeType: "string",
  reference: "string",
});

const MediaSourceUrl = type({
  kind: "'url'",
  mimeType: "string",
  url: "string",
});

export const MediaSource = type.or(
  MediaSourceBase64,
  MediaSourceFileReference,
  MediaSourceUrl,
);
export type MediaSource = typeof MediaSource.infer;

// Exported because `inference.image_output` events reference it by
// name, following the same pattern as `CitationBlock`,
// `CodeExecutionRequestBlock`, and `RedactedThinkingBlock`.
export const ImageBlock = type({
  type: "'image'",
  source: MediaSource,
  // Opaque provider signature authenticating this block, echoed back
  // verbatim on follow-up turns. Gemini rides a `thoughtSignature` on the
  // inlineData part; absent otherwise.
  "signature?": "string",
});
export type ImageBlock = typeof ImageBlock.infer;

const AudioBlock = type({
  type: "'audio'",
  source: MediaSource,
});

const VideoBlock = type({
  type: "'video'",
  source: MediaSource,
});

const DocumentBlock = type({
  type: "'document'",
  source: MediaSource,
  "title?": "string",
  "context?": "string",
});

const ThinkingBlock = type({
  type: "'thinking'",
  thinking: "string",
  "signature?": "string",
});

/**
 * A thinking block whose content the provider has filtered. The
 * opaque `data` blob must echo back verbatim on every follow-up turn
 * — Anthropic 400s the request if it changes or goes missing. Treat
 * the bytes as opaque: do not log them and do not render them to
 * users.
 *
 * Exported because `inference.thinking.redacted` events reference it
 * by name.
 */
export const RedactedThinkingBlock = type({
  type: "'redacted_thinking'",
  data: "string",
});
export type RedactedThinkingBlock = typeof RedactedThinkingBlock.infer;

/**
 * A model-emitted refusal. Produced when a provider's strict-mode
 * structured-outputs path declines to satisfy the requested schema —
 * OpenAI's `delta.refusal` / `message.refusal` field is the canonical
 * wire shape. The `reason` is the accumulated human-readable text the
 * model emitted in lieu of conformant output.
 *
 * Refusal is semantically distinct from `inference.error`: the HTTP
 * call succeeded and the model produced a coherent response, but that
 * response is "I will not satisfy this schema" rather than schema-
 * conformant content. Callers that distinguish policy declines from
 * transport/protocol failures should branch on the block type rather
 * than treat the assistant turn as an error.
 *
 * Exported because `inference.refusal.delta` events reference it by
 * name and adapters construct RefusalBlocks in the finalized
 * AssistantTurn from accumulated delta fragments.
 */
export const RefusalBlock = type({
  type: "'refusal'",
  // Refusals must carry text — a zero-length reason corrupts the
  // "human-readable text the model emitted in lieu of conformant
  // output" contract and would round-trip indistinguishably from a
  // refusal block whose payload was lost. The arktype constraint is
  // belt-and-braces alongside the adapter's wire-boundary filter on
  // empty `delta.refusal` chunks: synthetic fixtures or future
  // adapters without that filter still cannot construct a vacuous
  // refusal.
  reason: "string > 0",
});
export type RefusalBlock = typeof RefusalBlock.infer;
const ToolCallBlock = type({
  type: "'tool_call'",
  id: "string",
  name: "string",
  arguments: "Record<string, unknown>",
  // Opaque provider signature authenticating this block, echoed back
  // verbatim on follow-up turns. Gemini rides a `thoughtSignature` on the
  // functionCall part; absent otherwise.
  "signature?": "string",
});
/**
 * Location of a citation's cited span within its source document.
 * The unit of `start` and `end` varies by `kind`:
 *   - "page": 1-indexed page numbers (Anthropic `page_location`).
 *   - "char": UTF-16 character offsets, matching JS string semantics
 *     (Anthropic `char_location`; Gemini `groundingSupports[].segment`).
 *   - "content-block": index into a structured source's content blocks
 *     (Anthropic `content_block_location`).
 */
const CitationLocation = type({
  kind: "'page' | 'char' | 'content-block'",
  start: "number",
  end: "number",
});

const CitationSource = type({
  "title?": "string",
  // Self-contained dereferenceable URL — populated by providers whose
  // citations carry URLs directly (Gemini `groundingChunks[].web.uri`).
  "uri?": "string",
  // Back-pointer into the request's `documents` array, populated by
  // providers that cite uploaded documents by position (Anthropic
  // `document_index`).
  "documentRef?": type({ index: "number" }),
});

/**
 * A citation that supports a span of assistant text. Consumers
 * receiving a CitationBlock without a paired source-block index MUST
 * attribute it by adjacency to the nearest preceding TextBlock in the
 * same turn.
 *
 * Citations are deliberately excluded from ToolResultBlock.content
 * — they annotate model output, not tool output.
 *
 * Exported because `inference.citation` events reference it by name,
 * following the same pattern as `AssistantTurn`, `ToolCall`, and
 * `ToolResult`. See the `inference.citation` event docstring for how
 * a paired source-block index is carried on the wire and consumed by
 * the harness.
 */
export const CitationBlock = type({
  type: "'citation'",
  // The exact substring of the preceding TextBlock this citation
  // supports. Both providers emit it; required for inspection and
  // for fallback offset reconstruction.
  citedText: "string",
  source: CitationSource,
  "location?": CitationLocation,
  // UTF-16 character offsets into the preceding TextBlock's text.
  // Providers that emit offsets natively populate these directly;
  // adapters that derive offsets from a cited substring populate
  // them only when the substring appears unambiguously in the
  // preceding text. Omitted when the offset cannot be determined.
  "textOffset?": type({ start: "number", end: "number" }),
});
export type CitationBlock = typeof CitationBlock.infer;

/**
 * A structured safety signal on model output or request filtering.
 *
 * The name `SafetyRatingBlock` follows the issue vocabulary; the
 * payload is derived from the first real Gemini capture that engaged
 * the structured classifier (2026-07-28). That wire shape is
 * prompt-level only:
 *
 *   `promptFeedback: { blockReason: "PROHIBITED_CONTENT" }`
 *
 * with no candidates and no per-category `safetyRatings` arrays. So
 * this block carries `blockReason` and does **not** invent category /
 * probability / blocked fields. When a future capture surfaces
 * candidate-level ratings, extend the type from those bytes rather
 * than from the API reference.
 *
 * Deliberately excluded from ToolResultBlock.content — safety
 * signals annotate model/request filtering, not tool output.
 *
 * Exported because `inference.safety_rating` events reference it by
 * name.
 */
export const SafetyRatingBlock = type({
  type: "'safety_rating'",
  // Provider-native block reason string (observed: "PROHIBITED_CONTENT").
  // Open string so a new reason token does not force a type bump.
  blockReason: "string > 0",
});
export type SafetyRatingBlock = typeof SafetyRatingBlock.infer;

/**
 * The model's request to execute code via a server-side execution tool.
 * Paired with a CodeExecutionResultBlock carrying the same `id` as the
 * result's `requestId`. Streaming order within a single execution is
 * `inference.code_execution.start` → zero or more
 * `inference.code_execution.delta` → `inference.code_execution.result`,
 * uninterrupted by other events that share the same `requestId`; events
 * with different `requestId`s or for other block kinds at distinct
 * `index`es may interleave.
 *
 * Exported because `inference.code_execution.start` references it by
 * name.
 */
export const CodeExecutionRequestBlock = type({
  type: "'code_execution_request'",
  // Identifier for the execution request. Populated from the
  // provider's call id where one exists (Anthropic
  // `srvtoolu_...`); synthesized by the adapter for providers that
  // don't emit one (Gemini), using a deterministic per-response
  // position-based scheme so replays match.
  id: "string",
  // Source code the model is asking to execute.
  code: "string",
  // Language hint. Absent when the provider does not emit one;
  // adapters MUST NOT default this — callers narrow on its
  // presence rather than fall through to a guessed language.
  "language?": "string",
  // Opaque provider signature authenticating this block, echoed back
  // verbatim on follow-up turns. Gemini rides a `thoughtSignature` on the
  // executableCode part; absent otherwise.
  "signature?": "string",
});
export type CodeExecutionRequestBlock = typeof CodeExecutionRequestBlock.infer;

/**
 * The result of executing a CodeExecutionRequestBlock. The `requestId`
 * back-points to the request block's `id`. Status is normalized across
 * providers; raw provider signals (return code, native outcome string,
 * abort reason) are preserved on optional fields for callers that need
 * them.
 *
 * File outputs from code execution (e.g. generated plots that
 * Anthropic returns in `code_execution_tool_result.content`) are NOT
 * modeled by this block today. The block carries no field for them;
 * surfacing file outputs is a separate concern.
 *
 * Exported because `inference.code_execution.result` references it by
 * name.
 */
export const CodeExecutionResultBlock = type({
  type: "'code_execution_result'",
  // Back-pointer to the originating CodeExecutionRequestBlock.id.
  requestId: "string",
  // Normalized outcome. Translated from provider-specific signals:
  //   - Anthropic: derived from `return_code` (0 → "ok", non-zero →
  //     "error") and `abort_reason` (non-null → "aborted" or
  //     "timeout" per the reason).
  //   - Gemini: derived from the `outcome` enum
  //     (OUTCOME_OK → "ok", OUTCOME_FAILED → "error",
  //     OUTCOME_DEADLINE_EXCEEDED → "timeout", etc.).
  status: "'ok' | 'error' | 'aborted' | 'timeout'",
  // Standard output. Providers that don't split stdout from stderr
  // (Gemini) map their combined `output` here and leave `stderr` empty.
  "stdout?": "string",
  // Standard error. Empty for providers that don't split.
  "stderr?": "string",
  // Provider-native numeric return code when available
  // (Anthropic `return_code`). Absent for providers whose outcome
  // is enum-only (Gemini).
  "returnCode?": "number",
  // Provider-native outcome string preserved verbatim for callers
  // that need the raw signal (Gemini `OUTCOME_OK` /
  // `OUTCOME_FAILED` / `OUTCOME_DEADLINE_EXCEEDED` / ...). Absent
  // when the provider does not emit one (Anthropic).
  "providerOutcome?": "string",
  // Human-readable reason populated when status is "aborted"
  // (Anthropic `abort_reason`). Absent otherwise.
  "abortReason?": "string",
});
export type CodeExecutionResultBlock = typeof CodeExecutionResultBlock.infer;

const ToolResultBlock = type({
  type: "'tool_result'",
  callId: "string",
  // Deliberately narrow: tool results carry user-facing media, not
  // CitationBlocks (citations annotate the model's text output), not
  // SafetyRatingBlocks (safety signals annotate model/request
  // filtering), and not CodeExecution blocks (server-side code
  // execution is a distinct lifecycle from the user-tool round-trip).
  content: type
    .or(TextBlock, ImageBlock, AudioBlock, VideoBlock, DocumentBlock)
    .array(),
  "detail?": "unknown",
  "isError?": "boolean",
});

export const ContentBlock = type.or(
  TextBlock,
  ThinkingBlock,
  RedactedThinkingBlock,
  RefusalBlock,
  ImageBlock,
  AudioBlock,
  VideoBlock,
  DocumentBlock,
  CitationBlock,
  SafetyRatingBlock,
  CodeExecutionRequestBlock,
  CodeExecutionResultBlock,
  ToolCallBlock,
  ToolResultBlock,
);
export type ContentBlock = typeof ContentBlock.infer;

/**
 * A turn in the internal conversation history. The `model` field records
 * which provider model produced this turn (present only on assistant
 * turns). Used by cross-provider transformation to strip or preserve
 * thinking blocks.
 *
 * (INFERENCE.md § Message Format)
 */
export const ConversationTurn = type({
  role: "'user' | 'assistant' | 'system'",
  content: ContentBlock.array(),
  "model?": "string",
  timestamp: "number",
});
export type ConversationTurn = typeof ConversationTurn.infer;

/**
 * A completed assistant turn returned in `inference.done`. Narrower type
 * than ConversationTurn to make the inference boundary explicit.
 */
export const AssistantTurn = type({
  role: "'assistant'",
  content: ContentBlock.array(),
  model: "string",
  timestamp: "number",
});
export type AssistantTurn = typeof AssistantTurn.infer;
