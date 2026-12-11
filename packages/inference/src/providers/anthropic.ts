import { type } from "arktype";

import type { InferenceEvent } from "@intx/types/inference-events";
import type {
  ConversationTurn,
  ContentBlock,
  LastCycleSource,
  MediaSource,
  PartialMessage,
  TokenUsage,
} from "@intx/types/conversation";
import { CitationBlock as CitationBlockType } from "@intx/types/conversation";
import type { InferenceOptions } from "@intx/types/inference-config";
import { formatSafetyRatingText } from "@intx/types/format-safety-rating";
import type { ProviderAdapter, BuiltRequest } from "../adapter";
import { CREDENTIAL_SENTINEL } from "../auth";
import {
  EFFORT_THINKING_BUDGET,
  budgetSource,
  rejectBudgetOverCap,
  warnDroppedOption,
} from "../effort";
import { ProtocolMismatchError } from "../errors";
import {
  decodeToolName,
  encodeToolName,
  type ToolNameLimit,
} from "../tool-name";
import { synthesizeCallId } from "./call-id";

// Anthropic's tool-name constraint is `^[a-zA-Z0-9_-]{1,128}$`, which rejects
// the raw package-qualified names for the same out-of-charset characters as
// the OpenAI family.
const ANTHROPIC_TOOL_NAME_LIMIT: ToolNameLimit = {
  provider: "anthropic",
  maxLength: 128,
};

// Models that reject thinking:{type:"enabled",budget_tokens} and require
// thinking:{type:"adaptive"} with output_config.effort. The discovery
// plug-in's ADAPTIVE_THINKING_MODELS set must match this one; a guard test in
// the anthropic discovery package pins the two equal so they cannot drift.
export const ADAPTIVE_THINKING_MODELS: ReadonlySet<string> = new Set([
  "claude-sonnet-5",
  "claude-opus-5",
  "claude-fable-5",
  "claude-opus-4-8",
  "claude-opus-4-6",
  "claude-opus-4-7",
  "claude-sonnet-4-6",
]);

// The effort this adapter sends on the adaptive-thinking wire when thinking
// is on and the call names no effort. "high" is the Anthropic API default for
// every model in ADAPTIVE_THINKING_MODELS; a model whose API default differs
// (some default to "medium") must not join that set without revisiting this.
// The discovery capture rig deliberately sends "max" instead: only "max"
// reliably elicits a thinking block to capture, so the production default and
// the capture value are an intentional pair, not drift. The model set above
// (ADAPTIVE_THINKING_MODELS) must match across the two layers; the effort
// values, by contrast, are meant to differ. A guard test in the discovery
// package checks both effort values.
export const ADAPTIVE_THINKING_EFFORT = "high";

// ---------------------------------------------------------------------------
// Request building
// ---------------------------------------------------------------------------

function buildRequest(
  messages: ConversationTurn[],
  model: string,
  options: InferenceOptions,
): BuiltRequest {
  rejectUnsupportedResponseFormat(options.responseFormat);
  const systemMessages = messages.filter((m) => m.role === "system");
  const conversationMessages = messages.filter((m) => m.role !== "system");

  const systemText = systemMessages
    .flatMap((m) =>
      m.content
        .filter((b): b is { type: "text"; text: string } => b.type === "text")
        .map((b) => b.text),
    )
    .join("\n\n");

  const effectiveSystem = options.systemPrompt
    ? options.systemPrompt
    : systemText || undefined;

  // Place a cache breakpoint on the last user message so all prior
  // turns are cached on the next request.
  const lastUserIndex = conversationMessages.findLastIndex(
    (m) => m.role !== "assistant",
  );
  const maxTokens = options.maxTokens ?? 4096;
  const body: Record<string, unknown> = {
    model,
    max_tokens: maxTokens,
    messages: conversationMessages.map((msg, i) =>
      toAnthropicMessage(msg, i === lastUserIndex),
    ),
    stream: true,
  };

  if (effectiveSystem) {
    body["system"] = [
      {
        type: "text",
        text: effectiveSystem,
        cache_control: { type: "ephemeral" },
      },
    ];
  }

  applyReasoning(body, model, options, maxTokens);

  if (options.tools !== undefined && options.tools.length > 0) {
    const tools: Record<string, unknown>[] = options.tools.map((t) => ({
      name: encodeToolName(t.name, ANTHROPIC_TOOL_NAME_LIMIT),
      description: t.description,
      input_schema: t.inputSchema,
    }));
    const lastTool = tools[tools.length - 1];
    if (lastTool !== undefined) {
      lastTool["cache_control"] = { type: "ephemeral" };
    }
    body["tools"] = tools;
  }

  if (options.temperature !== undefined) {
    body["temperature"] = options.temperature;
  }

  return {
    url: "/v1/messages",
    headers: {
      "content-type": "application/json",
      "x-api-key": CREDENTIAL_SENTINEL,
      "anthropic-version": "2023-06-01",
    },
    body: JSON.stringify(body),
  };
}

// Effort and thinking.budgetTokens are two spellings of one intent, so an
// effort with no thinking setting turns thinking on. Adaptive models take the
// effort name on output_config.effort, with or without thinking; classic
// models take it as a thinking budget. An explicit thinking.enabled: false
// wins over an effort on a classic model, where effort has no other field.
function applyReasoning(
  body: Record<string, unknown>,
  model: string,
  options: InferenceOptions,
  maxTokens: number,
): void {
  const { effort, thinking } = options;
  const effortSet = effort !== undefined;
  const thinkingOn = thinking?.enabled ?? effortSet;

  // Adaptive models reject the classic budget_tokens shape with
  // invalid_request_error and require thinking:{type:"adaptive"}.
  if (ADAPTIVE_THINKING_MODELS.has(model)) {
    if (thinkingOn) {
      body["thinking"] = { type: "adaptive" };
    }
    if (effort !== undefined) {
      body["output_config"] = { effort };
    } else if (thinkingOn) {
      body["output_config"] = { effort: ADAPTIVE_THINKING_EFFORT };
    }
    if (thinking?.budgetTokens !== undefined) {
      warnDroppedOption(
        model,
        `thinking.budgetTokens ${thinking.budgetTokens}`,
        "adaptive Anthropic takes effort, not a thinking budget",
      );
    }
    return;
  }

  if (!thinkingOn) {
    if (effort !== undefined) {
      warnDroppedOption(
        model,
        `effort "${effort}"`,
        "classic Anthropic carries effort only as a thinking budget, and thinking is off",
      );
    }
    return;
  }

  let budget = 1024;
  if (thinking?.budgetTokens !== undefined) {
    budget = thinking.budgetTokens;
  } else if (effort !== undefined) {
    budget = EFFORT_THINKING_BUDGET[effort];
  }
  if (effort !== undefined) {
    rejectBudgetOverCap(
      model,
      budgetSource(effort, thinking?.budgetTokens),
      budget,
      maxTokens,
    );
  }
  body["thinking"] = { type: "enabled", budget_tokens: budget };
}

// Anthropic's Messages API has no native structured-outputs surface.
// `text` is the default and a no-op. `json` and `json-schema` raise
// here at the marshaling boundary rather than silently dropping the
// field; the codebase prefers loud failure at the wire boundary over
// a forward-synthesis shim (a hidden tool whose input_schema mirrors
// the requested schema) because no other adapter shim synthesizes
// requests the caller didn't author.
function rejectUnsupportedResponseFormat(
  format: InferenceOptions["responseFormat"],
): void {
  if (format === undefined) return;
  if (format.kind === "text") return;
  throw new Error(
    `Anthropic adapter does not support structured outputs ` +
      `(responseFormat.kind="${format.kind}").`,
  );
}

function toAnthropicMessage(
  msg: ConversationTurn,
  cacheLastBlock?: boolean,
): Record<string, unknown> {
  const role = msg.role === "assistant" ? "assistant" : "user";
  // safety_rating is Gemini output-only metadata. Rewrite as text so
  // role alternation and the block reason survive Anthropic history
  // without a native safety_rating input shape.
  const content = msg.content.map((block) => {
    if (block.type === "safety_rating") {
      return toAnthropicBlock({
        type: "text",
        text: formatSafetyRatingText(block),
      });
    }
    return toAnthropicBlock(block);
  });
  if (cacheLastBlock) {
    const lastBlock = content[content.length - 1];
    if (lastBlock !== undefined) {
      lastBlock["cache_control"] = { type: "ephemeral" };
    }
  }
  return { role, content };
}

// Marshal a MediaSource into Anthropic's nested `source` shape.
// Base64 sources carry the mimeType on the wire as `media_type`.
// File-reference and URL sources carry no mimeType: Anthropic
// identifies file-reference content by id alone (encoded server-side
// at upload time) and infers URL-sourced content from the response of
// the fetch it performs. The MediaSource's mimeType is intentionally
// dropped at this layer for both. The internal `mimeType` requirement
// on the non-base64 variants keeps callers honest about what they
// have in hand even when the provider doesn't need it.
function toAnthropicMediaSource(source: MediaSource): Record<string, unknown> {
  if (source.kind === "base64") {
    return {
      type: "base64",
      media_type: source.mimeType,
      data: source.data,
    };
  }
  if (source.kind === "file-reference") {
    return {
      type: "file",
      file_id: source.reference,
    };
  }
  if (source.kind === "url") {
    return {
      type: "url",
      url: source.url,
    };
  }
  // Exhaustiveness: a new MediaSource variant added without a case
  // here fails this compile-time check.
  source satisfies never;
  throw new Error(`unreachable: unknown MediaSource kind`);
}

// Map an Anthropic-streamed citation onto the internal CitationBlock.
// `textOffset` is intentionally not populated for any variant:
// Anthropic's offsets are document-relative (page numbers, doc char
// offsets, doc block indices) rather than text-relative — they don't
// correspond to UTF-16 positions in the preceding TextBlock that
// `CitationBlock.textOffset` describes. Computing text-relative
// offsets from `cited_text` substring search produces wrong answers
// whenever `cited_text` is paraphrased, appears multiple times, or
// spans wire-chunk boundaries; better to leave the field unset than
// guess.
//
// `encrypted_index` (web_search_result_location) has no echo-back
// target in CitationBlock today and is intentionally dropped at this
// layer. When echo-back of citation context lands, this is the layer
// to preserve it from.
function toCitationBlock(
  wire: typeof AnthropicCitation.infer,
  index: number,
): typeof CitationBlockType.infer {
  if (wire.cited_text === undefined) {
    throw new ProtocolMismatchError(
      `anthropic parseResponse: citation at block ${index} missing required \`cited_text\``,
      wire,
    );
  }
  const citedText = wire.cited_text;
  const source: {
    title?: string;
    uri?: string;
    documentRef?: { index: number };
  } = {};
  if (wire.title !== undefined) source.title = wire.title;
  if (wire.url !== undefined) source.uri = wire.url;
  if (wire.document_title !== undefined && source.title === undefined) {
    source.title = wire.document_title;
  }
  if (wire.document_index !== undefined) {
    source.documentRef = { index: wire.document_index };
  }

  switch (wire.type) {
    case "web_search_result_location":
      return { type: "citation", citedText, source };
    case "page_location": {
      // Anthropic page numbers are 1-indexed and inclusive on both
      // ends per the documented PDF citation shape.
      const start = wire.start_page_number;
      const end = wire.end_page_number;
      if (start === undefined || end === undefined) {
        throw new ProtocolMismatchError(
          `anthropic parseResponse: page_location citation at block ${index} missing start_page_number or end_page_number`,
          wire,
        );
      }
      return {
        type: "citation",
        citedText,
        source,
        location: { kind: "page", start, end },
      };
    }
    case "char_location": {
      const start = wire.start_char_index;
      const end = wire.end_char_index;
      if (start === undefined || end === undefined) {
        throw new ProtocolMismatchError(
          `anthropic parseResponse: char_location citation at block ${index} missing start_char_index or end_char_index`,
          wire,
        );
      }
      return {
        type: "citation",
        citedText,
        source,
        location: { kind: "char", start, end },
      };
    }
    case "content_block_location": {
      const start = wire.start_block_index;
      const end = wire.end_block_index;
      if (start === undefined || end === undefined) {
        throw new ProtocolMismatchError(
          `anthropic parseResponse: content_block_location citation at block ${index} missing start_block_index or end_block_index`,
          wire,
        );
      }
      return {
        type: "citation",
        citedText,
        source,
        location: { kind: "content-block", start, end },
      };
    }
    default:
      throw new ProtocolMismatchError(
        `anthropic parseResponse: unrecognized citation variant "${wire.type}" at block ${index}`,
        wire,
      );
  }
}

function toAnthropicBlock(block: ContentBlock): Record<string, unknown> {
  switch (block.type) {
    case "text":
      return { type: "text", text: block.text };

    case "thinking":
      return {
        type: "thinking",
        thinking: block.thinking,
        ...(block.signature !== undefined
          ? { signature: block.signature }
          : {}),
      };

    case "redacted_thinking":
      // The opaque `data` blob must echo back verbatim on every
      // follow-up turn that includes this block as context. Any
      // mutation (truncation, base64-decoding-and-reencoding,
      // whitespace normalization) produces a 400 from Anthropic with
      // "messages.N.content.M.redacted_thinking: Field required" or
      // a context-corruption error on subsequent turns. The
      // RedactedThinkingBlock type carries it as `string` (opaque
      // base64); pass through untouched.
      return { type: "redacted_thinking", data: block.data };

    case "image":
      return { type: "image", source: toAnthropicMediaSource(block.source) };

    case "document":
      return {
        type: "document",
        source: toAnthropicMediaSource(block.source),
        ...(block.title !== undefined ? { title: block.title } : {}),
        ...(block.context !== undefined ? { context: block.context } : {}),
      };

    case "audio":
    case "video":
      throw new Error(
        `Anthropic adapter does not yet handle ${block.type} content blocks.`,
      );

    case "citation":
      throw new Error(
        "Anthropic adapter does not yet emit citation content blocks.",
      );

    case "safety_rating":
      // Rewritten to text in toAnthropicMessage before this switch.
      throw new Error(
        "Anthropic adapter: safety_rating blocks must be rewritten to " +
          "text before toAnthropicBlock.",
      );

    case "code_execution_request":
    case "code_execution_result":
      throw new Error(
        `Anthropic adapter does not yet emit ${block.type} content blocks.`,
      );

    case "refusal":
      // Refusal blocks are an OpenAI strict-mode output shape. Echoing
      // one back into an Anthropic request has no defined wire shape;
      // surface the mismatch at the marshaling site rather than fall
      // through to a silent drop.
      throw new Error(
        "Anthropic adapter does not handle refusal content blocks; " +
          "they are emitted by OpenAI strict-mode structured outputs.",
      );

    case "tool_call":
      return {
        type: "tool_use",
        id: block.id,
        name: encodeToolName(block.name, ANTHROPIC_TOOL_NAME_LIMIT),
        input: block.arguments,
      };

    case "tool_result":
      return {
        type: "tool_result",
        tool_use_id: block.callId,
        content: block.content.map((c) => {
          if (c.type === "text") {
            return { type: "text", text: c.text };
          }
          if (c.type === "image") {
            return {
              type: "image",
              source: toAnthropicMediaSource(c.source),
            };
          }
          // Anthropic's tool_result.content accepts only `text` and
          // `image` blocks today. `document` in particular is rejected
          // at the API edge; surface the failure at the marshaling
          // site with the specific block type so the failure shows
          // where the wrong block type was authored, not as an opaque
          // HTTP 400 a round-trip later. The ContentBlock union allows
          // these so the type system can grow uniformly; the wire
          // surface lags.
          throw new Error(
            `Anthropic adapter does not handle ${c.type} content blocks ` +
              `inside tool_result.content; the API accepts only text and ` +
              `image here.`,
          );
        }),
        ...(block.isError ? { is_error: true } : {}),
      };
  }
}

// ---------------------------------------------------------------------------
// Response parsing
//
// The harness passes one SSE data payload per call. The parser accumulates
// no state — all partial state lives in the harness. The parser emits events
// for the fragments it sees; the harness updates the PartialMessage and
// injects it into the returned events.
//
// Because the harness owns partial state, the parser cannot construct the
// correct `partial` field. We emit raw delta events with a placeholder empty
// partial — the harness will replace it before forwarding. This is the
// design: adapters are pure translators, the harness owns all state.
// ---------------------------------------------------------------------------

const EMPTY_PARTIAL: PartialMessage = { text: "" };

// Internal intermediate type used to communicate Anthropic-specific
// delta information to the harness before it enriches with partial state.
export type AnthropicRawEvent =
  | { kind: "text_delta"; token: string }
  | { kind: "thinking_delta"; token: string }
  | { kind: "tool_call_start"; index: number; callId: string; name: string }
  | { kind: "tool_call_delta"; index: number; argumentFragment: string }
  | { kind: "tool_call_end"; index: number }
  | {
      kind: "usage";
      inputTokens: number;
      outputTokens: number;
      cacheReadTokens: number;
      cacheWriteTokens: number;
      thinkingTokens: number;
    }
  | { kind: "message_stop" }
  | { kind: "skip" };

// Anthropic's SSE protocol guarantees `index` on every content_block_*
// event. Parsing it as required (not optional) means the type system
// carries the guarantee through to every emission site below — no
// defensive `?? 0` fallback that would silently route real protocol
// violations to block 0 and corrupt the `blockIndexToCallId` cache the
// parser uses to resolve input_json_delta lookups across multiple
// tool_use blocks at distinct indices. A malformed upstream missing
// `index` surfaces as a ProtocolMismatchError via the schema-validation
// throw site, with the offending payload preserved in `error.raw` for
// inspection.
// Anthropic's wire shape for a single citation, streamed inside a
// `citations_delta`. The `type` discriminator selects the location
// model:
//   - web_search_result_location: URL + title, no document offsets
//   - page_location: 1-indexed page numbers (inclusive start/end)
//   - char_location: 0-indexed character offsets into the document
//   - content_block_location: index into the document's content blocks
// Fields not relevant to a given variant are absent; the union is
// flat at the wire level. `encrypted_index` (web_search) is recorded
// only on the wire — it has no echo-back target in the internal
// CitationBlock today, so the adapter drops it.
const AnthropicCitation = type({
  type: "string",
  "cited_text?": "string",
  "url?": "string",
  "title?": "string",
  "encrypted_index?": "string",
  "document_index?": "number",
  "document_title?": "string",
  "start_page_number?": "number",
  "end_page_number?": "number",
  "start_char_index?": "number",
  "end_char_index?": "number",
  "start_block_index?": "number",
  "end_block_index?": "number",
});

const ContentBlockDelta = type({
  type: "'content_block_delta'",
  index: "number",
  delta: {
    type: "string",
    "text?": "string",
    "thinking?": "string",
    "partial_json?": "string",
    "signature?": "string",
    "citation?": AnthropicCitation,
  },
});

const ContentBlockStart = type({
  type: "'content_block_start'",
  index: "number",
  // Anthropic sends either content_block (snake_case) or contentBlock
  // (camelCase). `data` is optional on the shared shape because only
  // redacted_thinking blocks carry it; the redacted_thinking branch in
  // the parser asserts presence and throws ProtocolMismatchError when
  // it is missing, rather than synthesizing an empty string that would
  // round-trip back to Anthropic as a corrupted block.
  "content_block?": {
    type: "string",
    "id?": "string",
    "name?": "string",
    "data?": "string",
  },
  "contentBlock?": {
    type: "string",
    "id?": "string",
    "name?": "string",
    "data?": "string",
  },
});

const ContentBlockStop = type({
  type: "'content_block_stop'",
  index: "number",
});

const MessageDelta = type({
  type: "'message_delta'",
  "usage?": { "output_tokens?": "number" },
});

const MessageStart = type({
  type: "'message_start'",
  "message?": {
    "usage?": {
      "input_tokens?": "number",
      "output_tokens?": "number",
      "cache_read_input_tokens?": "number",
      "cache_creation_input_tokens?": "number",
    },
  },
});

const MessageStop = type({ type: "'message_stop'" });
const Ping = type({ type: "'ping'" });

const AnthropicSSEEvent = type.or(
  ContentBlockDelta,
  ContentBlockStart,
  ContentBlockStop,
  MessageDelta,
  MessageStart,
  MessageStop,
  Ping,
);

// Maps Anthropic's wire usage object onto the internal TokenUsage. Anthropic
// never reports a distinct thinking-token count, so `thinking` is always 0.
// Shared by the streaming `message_start` path and the non-streaming
// `parseJSONResponse`, whose usage objects carry the same field names.
function toInferenceUsage(usage: {
  input_tokens?: number;
  output_tokens?: number;
  cache_read_input_tokens?: number;
  cache_creation_input_tokens?: number;
}): TokenUsage {
  return {
    input: usage.input_tokens ?? 0,
    output: usage.output_tokens ?? 0,
    cacheRead: usage.cache_read_input_tokens ?? 0,
    cacheWrite: usage.cache_creation_input_tokens ?? 0,
    thinking: 0,
  };
}

function parseResponse(
  sseData: string,
  blockIndexToCallId: Map<number, string>,
  source: LastCycleSource,
): InferenceEvent[] {
  // Same protocol-mismatch posture as the openai adapter: a JSON parse
  // failure or arktype rejection means the upstream emitted bytes that
  // violate the Anthropic streaming protocol. Surface through
  // ProtocolMismatchError so the harness's stream-error catch emits
  // an inference.error with category "protocol_mismatch" carrying the
  // offending data in error.raw, rather than dropping the chunk
  // silently.
  let parsed: unknown;
  try {
    parsed = JSON.parse(sseData);
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : String(cause);
    throw new ProtocolMismatchError(
      `anthropic parseResponse: malformed JSON in SSE data payload: ${message}`,
      sseData,
    );
  }

  const event = AnthropicSSEEvent(parsed);
  if (event instanceof type.errors) {
    throw new ProtocolMismatchError(
      `anthropic parseResponse: SSE event failed schema validation: ${event.summary}`,
      parsed,
    );
  }

  // The seq field is a placeholder 0 — the harness assigns real sequence numbers.
  const seq = 0;

  switch (event.type) {
    case "content_block_delta": {
      const { delta, index } = event;

      if (delta.type === "text_delta") {
        const token = delta.text ?? "";
        return [
          {
            type: "inference.text.delta",
            seq,
            data: { token, partial: EMPTY_PARTIAL, index },
          },
        ];
      }

      if (delta.type === "thinking_delta") {
        const token = delta.thinking ?? "";
        return [
          {
            type: "inference.thinking.delta",
            seq,
            data: { token, partial: EMPTY_PARTIAL, index },
          },
        ];
      }

      if (delta.type === "signature_delta") {
        // Anthropic emits the cryptographic signature for a thinking block
        // in a dedicated signature_delta event after the block's
        // thinking_delta stream. The signature must be echoed back on any
        // follow-up turn that includes the thinking block as context —
        // otherwise the API rejects the request with
        // "messages.N.content.M.thinking.signature: Field required".
        const signature = delta.signature ?? "";
        return [
          {
            type: "inference.block.signature",
            seq,
            data: { signature, index },
          },
        ];
      }

      if (delta.type === "input_json_delta") {
        const callId = blockIndexToCallId.get(index);
        if (callId === undefined) {
          throw new ProtocolMismatchError(
            `anthropic parseResponse: input_json_delta for content block ${index} with no preceding tool_use start`,
            event,
          );
        }
        const fragment = delta.partial_json ?? "";
        return [
          {
            type: "inference.tool_call.delta",
            seq,
            data: {
              callId,
              argumentFragment: fragment,
              partial: EMPTY_PARTIAL,
              index,
            },
          },
        ];
      }

      if (delta.type === "citations_delta") {
        const wireCitation = delta.citation;
        if (wireCitation === undefined) {
          throw new ProtocolMismatchError(
            `anthropic parseResponse: citations_delta missing citation payload at block ${index}`,
            event,
          );
        }
        const citation = toCitationBlock(wireCitation, index);
        return [
          {
            type: "inference.citation",
            seq,
            data: { citation, index },
          },
        ];
      }

      return [];
    }

    case "content_block_start": {
      const block = event.content_block ?? event.contentBlock;
      if (block === undefined) return [];

      if (block.type === "tool_use") {
        const { index } = event;
        const callId = block.id ?? synthesizeCallId();
        blockIndexToCallId.set(index, callId);
        const name = decodeToolName(block.name ?? "");
        return [
          {
            type: "inference.tool_call.start",
            seq,
            data: { callId, name, partial: EMPTY_PARTIAL, index },
          },
        ];
      }

      if (block.type === "thinking") {
        // Anchor the thinking block in the harness's per-index map
        // via an empty thinking.delta. Anthropic can stream a
        // signature_delta for a thinking block whose visible text is
        // empty (redacted-adjacent flow); without this anchor, the
        // signature would arrive at the harness with no preceding
        // thinking entry at the same index and the per-index router
        // would (correctly) reject it as a protocol violation. The
        // empty-token delta is the parser-side analogue of the wire's
        // `content_block_start` for thinking — it carries no visible
        // content but reserves the index.
        const { index } = event;
        return [
          {
            type: "inference.thinking.delta",
            seq,
            data: { token: "", partial: EMPTY_PARTIAL, index },
          },
        ];
      }

      if (block.type === "redacted_thinking") {
        // Anthropic delivers redacted_thinking as a one-shot inside
        // content_block_start (no delta stream). The opaque `data`
        // blob must echo back verbatim on every follow-up turn —
        // mutating or synthesizing it corrupts the conversation
        // context. A start event missing `data` is a protocol
        // violation, not a default-to-empty case.
        const { index } = event;
        if (block.data === undefined) {
          throw new ProtocolMismatchError(
            `anthropic parseResponse: content_block_start of type redacted_thinking ` +
              `at index ${String(index)} missing required \`data\` field`,
            event,
          );
        }
        return [
          {
            type: "inference.thinking.redacted",
            seq,
            data: {
              redactedThinking: {
                type: "redacted_thinking",
                data: block.data,
              },
              index,
            },
          },
        ];
      }

      // Non-tool_use, non-redacted_thinking content_block_start events
      // (text, thinking) emit nothing here by design: each
      // content_block_delta arrives with a typed delta (text_delta,
      // thinking_delta, signature_delta) that the switch above
      // discriminates on directly, so an upfront start emission would
      // be redundant. Tool calls are the exception because their
      // callId arrives only in the start event and must be cached
      // against the block index for subsequent input_json_delta
      // lookups; redacted_thinking is the exception because the block
      // is delivered start-only with no follow-on deltas.
      return [];
    }

    case "content_block_stop": {
      // The harness handles finalizing tool calls when it sees this — we
      // emit nothing here; the harness knows which blocks are complete.
      return [];
    }

    case "message_delta": {
      const outputTokens = event.usage?.output_tokens ?? 0;
      const inferenceUsage: TokenUsage = {
        input: 0,
        output: outputTokens,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      };
      return [
        {
          type: "inference.usage",
          seq,
          data: { usage: inferenceUsage, source },
        },
      ];
    }

    case "message_start": {
      blockIndexToCallId.clear();
      const msgUsage = event.message?.usage;
      if (msgUsage === undefined) return [];

      return [
        {
          type: "inference.usage",
          seq,
          data: { usage: toInferenceUsage(msgUsage), source },
        },
      ];
    }

    case "message_stop":
    case "ping":
      return [];
  }
}

// ---------------------------------------------------------------------------
// Non-streaming response parsing
//
// The non-streaming Messages endpoint returns the same content blocks the
// streaming protocol delivers incrementally, delivered whole in one JSON
// body. `parseJSONResponse` re-expresses each complete block as the same
// InferenceEvent vocabulary `parseResponse` emits, so a replayed
// non-streaming capture feeds the harness accumulator identically to its
// streaming sibling. Block types the streaming parser does not model
// (server_tool_use, web_search_tool_result, code_execution_tool_result)
// emit nothing here too; bringing those cells to parity across both paths is
// owned by the strict-mode replay regression, not this parser.
// ---------------------------------------------------------------------------

const NonStreamingUsage = type({
  "input_tokens?": "number",
  "output_tokens?": "number",
  "cache_read_input_tokens?": "number",
  "cache_creation_input_tokens?": "number",
});

const NonStreamingMessage = type({
  type: "'message'",
  content: "unknown[]",
  usage: NonStreamingUsage,
});

const BlockTag = type({ type: "string" });

const NonStreamingTextBlock = type({
  type: "'text'",
  "text?": "string",
  "citations?": AnthropicCitation.array(),
});

const NonStreamingToolUseBlock = type({
  type: "'tool_use'",
  "id?": "string",
  "name?": "string",
  "input?": "unknown",
});

const NonStreamingThinkingBlock = type({
  type: "'thinking'",
  "thinking?": "string",
  "signature?": "string",
});

const NonStreamingRedactedThinkingBlock = type({
  type: "'redacted_thinking'",
  "data?": "string",
});

function parseJSONResponse(
  body: string,
  source: LastCycleSource,
): InferenceEvent[] {
  let parsed: unknown;
  try {
    parsed = JSON.parse(body);
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : String(cause);
    throw new ProtocolMismatchError(
      `anthropic parseJSONResponse: malformed JSON response body: ${message}`,
      body,
    );
  }

  const message = NonStreamingMessage(parsed);
  if (message instanceof type.errors) {
    throw new ProtocolMismatchError(
      `anthropic parseJSONResponse: response failed schema validation: ${message.summary}`,
      parsed,
    );
  }

  // The seq field is a placeholder 0 — the harness assigns real sequence
  // numbers, exactly as on the streaming path.
  const seq = 0;
  const events: InferenceEvent[] = [];

  message.content.forEach((rawBlock, index) => {
    const tagged = BlockTag(rawBlock);
    if (tagged instanceof type.errors) {
      throw new ProtocolMismatchError(
        `anthropic parseJSONResponse: content block ${String(index)} has no string type: ${tagged.summary}`,
        rawBlock,
      );
    }

    switch (tagged.type) {
      case "text": {
        const block = NonStreamingTextBlock(rawBlock);
        if (block instanceof type.errors) {
          throw new ProtocolMismatchError(
            `anthropic parseJSONResponse: text block ${String(index)} failed validation: ${block.summary}`,
            rawBlock,
          );
        }
        events.push({
          type: "inference.text.delta",
          seq,
          data: { token: block.text ?? "", partial: EMPTY_PARTIAL, index },
        });
        // The streaming path emits one inference.citation per citations_delta
        // keyed to the enclosing text block's index; the non-streaming shape
        // carries those same citations inline on the block.
        for (const citation of block.citations ?? []) {
          events.push({
            type: "inference.citation",
            seq,
            data: { citation: toCitationBlock(citation, index), index },
          });
        }
        break;
      }

      case "tool_use": {
        const block = NonStreamingToolUseBlock(rawBlock);
        if (block instanceof type.errors) {
          throw new ProtocolMismatchError(
            `anthropic parseJSONResponse: tool_use block ${String(index)} failed validation: ${block.summary}`,
            rawBlock,
          );
        }
        // callId falls back to a synthesized id exactly as the streaming
        // content_block_start does, so a tool_use block with no id still
        // correlates its start and args delta.
        const callId = block.id ?? synthesizeCallId();
        events.push({
          type: "inference.tool_call.start",
          seq,
          data: {
            callId,
            name: decodeToolName(block.name ?? ""),
            partial: EMPTY_PARTIAL,
            index,
          },
        });
        events.push({
          type: "inference.tool_call.delta",
          seq,
          data: {
            callId,
            argumentFragment: JSON.stringify(block.input ?? {}),
            partial: EMPTY_PARTIAL,
            index,
          },
        });
        break;
      }

      case "thinking": {
        const block = NonStreamingThinkingBlock(rawBlock);
        if (block instanceof type.errors) {
          throw new ProtocolMismatchError(
            `anthropic parseJSONResponse: thinking block ${String(index)} failed validation: ${block.summary}`,
            rawBlock,
          );
        }
        // Emit the thinking delta first so the harness has a thinking block
        // at this index before the signature arrives; a signature with no
        // preceding thinking entry is a protocol violation the harness
        // rejects.
        events.push({
          type: "inference.thinking.delta",
          seq,
          data: { token: block.thinking ?? "", partial: EMPTY_PARTIAL, index },
        });
        if (block.signature !== undefined) {
          events.push({
            type: "inference.block.signature",
            seq,
            data: { signature: block.signature, index },
          });
        }
        break;
      }

      case "redacted_thinking": {
        const block = NonStreamingRedactedThinkingBlock(rawBlock);
        if (block instanceof type.errors) {
          throw new ProtocolMismatchError(
            `anthropic parseJSONResponse: redacted_thinking block ${String(index)} failed validation: ${block.summary}`,
            rawBlock,
          );
        }
        // The opaque `data` blob must echo back verbatim on follow-up turns;
        // a missing `data` is a protocol violation, not a default-to-empty
        // case, matching the streaming redacted_thinking handling.
        if (block.data === undefined) {
          throw new ProtocolMismatchError(
            `anthropic parseJSONResponse: redacted_thinking block ${String(index)} missing required \`data\` field`,
            rawBlock,
          );
        }
        events.push({
          type: "inference.thinking.redacted",
          seq,
          data: {
            redactedThinking: { type: "redacted_thinking", data: block.data },
            index,
          },
        });
        break;
      }

      default:
        // server_tool_use, web_search_tool_result,
        // code_execution_tool_result, and any future block type: the
        // streaming parser emits nothing for these, so mirror that rather
        // than diverge from a path with no passing reference yet.
        break;
    }
  });

  events.push({
    type: "inference.usage",
    seq,
    data: { usage: toInferenceUsage(message.usage), source },
  });

  return events;
}

function extractRetryAfterMs(headers: Headers): number | undefined {
  const raw = headers.get("retry-after");
  if (raw === null) return undefined;
  const seconds = Number(raw);
  if (!Number.isFinite(seconds) || seconds <= 0) return undefined;
  return Math.ceil(seconds * 1000);
}

function extractPacingDelayMs(headers: Headers): number | undefined {
  // Check all rate limit dimensions and return the longest wait needed
  const delays: number[] = [];

  for (const prefix of [
    "anthropic-ratelimit-requests",
    "anthropic-ratelimit-input-tokens",
    "anthropic-ratelimit-output-tokens",
    "anthropic-ratelimit-tokens",
  ]) {
    const remaining = headers.get(`${prefix}-remaining`);
    if (remaining === null) continue;
    const n = Number(remaining);
    if (!Number.isFinite(n) || n > 0) continue;

    const reset = headers.get(`${prefix}-reset`);
    if (reset === null) continue;
    const resetTime = Date.parse(reset);
    if (Number.isNaN(resetTime)) continue;
    const delayMs = resetTime - Date.now();
    if (delayMs > 0) delays.push(delayMs);
  }

  return delays.length > 0 ? Math.max(...delays) : undefined;
}

// The anthropic adapter carries no per-source accommodations today, so its
// quirks shape is empty. A quirks bag is deployment configuration crossing
// into the system at this boundary; rejecting unknown keys makes a
// misconfigured bag — for example an openai quirk pasted onto an anthropic
// source — fail loudly here rather than run silently ignored.
export const AnthropicQuirks = type({ "+": "reject" });
export type AnthropicQuirks = typeof AnthropicQuirks.infer;

export function createAnthropicAdapter(
  source: LastCycleSource,
  quirks?: unknown,
): ProviderAdapter {
  const parsedQuirks = AnthropicQuirks(quirks ?? {});
  if (parsedQuirks instanceof type.errors) {
    throw new Error(
      `anthropic adapter: invalid quirks: ${parsedQuirks.summary}`,
    );
  }

  const blockIndexToCallId = new Map<number, string>();

  return {
    buildRequest,
    parseResponse: (sseData) =>
      parseResponse(sseData, blockIndexToCallId, source),
    parseJSONResponse: (body) => parseJSONResponse(body, source),
    extractRetryAfterMs,
    extractPacingDelayMs,
  };
}
