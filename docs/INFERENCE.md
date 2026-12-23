# Faremeter Interchange

_Inference_

The inference package (`@intx/inference`) is the provider-agnostic LLM layer that powers all agent reasoning in Interchange. It handles streaming, tool execution, context management, and token accounting across multiple model providers without depending on any provider's SDK.

## Design Principles

**No upstream SDKs.** Every provider is just HTTP POST + SSE. The package uses `fetch` and `ReadableStream` exclusively, keeping it runtime-agnostic (Bun, Node, browser) and free of SDK bloat.

**Errors are data, not exceptions.** Errors flow through the event stream as typed events. Consumers always see a complete event sequence (start through done or error), even during failures. This makes streaming UI and multiplayer fanout reliable.

**One event protocol.** The inference event stream is the session channel protocol. Events emitted by the inference layer are the same events that flow to session channel subscribers. There is no internal format that gets translated into an external format. One protocol, end to end.

**Event-driven, not request-driven.** The agent reactor processes events from multiple sources — humans, other agents, the system, tool completions — and asks the director what to do next. It can suspend for external reasons (an approval, or a correlated response from another agent or a human) and resume from where it left off. Suspension is a first-class concept, not an error.

**Pluggable by default.** The reactor, tool execution, context management, and compaction are all director-driven. The inference package provides the machinery; consumers provide the policy. But the reactor enforces safety invariants regardless of director behavior — it validates actions, catches director exceptions, and prevents resource leaks.

## Providers

The inference layer supports multiple providers through thin adapters built on a shared streaming harness. Each adapter provides two functions: build a request from the internal format, and parse the provider's SSE events into internal events. The harness handles connection management, SSE parsing, partial state accumulation, abort propagation, and error reporting.

This inverts the typical approach where each provider implements the full streaming lifecycle independently. The harness eliminates the structural duplication that plagues multi-provider libraries, where every adapter copies the same try/catch/cleanup/emit boilerplate with minor variations.

**Day-one providers:**

- **Anthropic** — Messages API with streaming, extended thinking, prompt caching
- **OpenAI-compatible** — Chat Completions. Covers OpenAI, OpenRouter, OpenCode Go/Zen, and self-hosted endpoints (Ollama, vLLM)
- **OpenAI Responses** — The Responses API (`POST /responses` by default) for OpenAI and for other backends that speak the same protocol, for example Codex and xAI Grok. The adapter uses the same rate-limit header readers and effort mapping as the Chat Completions adapter. Per-source `quirks` (`ResponsesQuirks`) set the request path, extra headers, the system prompt role and shape, the content shape, the reasoning summary, the `maxEffort` wire value, the values of `store` and `stream` (the adapter always sends both), and whether the adapter sends `max_output_tokens` and `temperature`. A quirk cannot set the `authorization` header, and an unknown quirk key fails adapter construction. The adapter does not read `InferenceOptions.responseFormat` (see Structured Outputs).
- **Google GenAI** — Gemini `streamGenerateContent` over SSE. The request builder translates the internal `ConversationTurn[]` format into Gemini's `contents`/`systemInstruction`/`tools`/`generationConfig` shape, including the three `MediaSource` variants (`base64` → `inlineData`, `file-reference` and `url` → `fileData`/`fileUri`), `tool_call`/`tool_result` round-trip (with a callId-to-name lookup built from prior assistant turns), `ThinkingBlock` round-trip with positional `thoughtSignature` pairing (signature on the block attaches to the next non-thinking part — typically a `functionCall` — matching the wire convention), and lowercase-to-uppercase `responseModalities`. The SSE response parser handles plain-text streaming, thinking streams, function-calling, image output, and code execution: per-part block-index allocation (consecutive same-kind parts coalesce; different-kind parts allocate a fresh index; each `functionCall`, `inlineData`, `executableCode`, and `codeExecutionResult` is its own atomic block), `thoughtSignature` on a follow-on part emits `inference.block.signature` against the preceding thinking block's index, `functionCall` parts emit `inference.tool_call.start` + a single `inference.tool_call.delta` carrying the full serialized args (Gemini delivers args complete, not fragmented), `inlineData` parts emit `inference.image_output` with the bytes wrapped as a base64 `ImageBlock`, and `executableCode`/`codeExecutionResult` parts emit `inference.code_execution.start`/`inference.code_execution.result` with a synthetic per-response `gemini-exec-<index>` request id back-pointed from the result block (Gemini's wire carries no explicit back-pointer; the parser enforces strict LIFO pairing with depth 1). The `language` field is passed through verbatim — Gemini emits SCREAMING_CASE (e.g. `"PYTHON"`) and cross-provider comparisons must account for that. Gemini's `outcome` enum maps to the normalized `status` field as `OUTCOME_OK → "ok"`, `OUTCOME_FAILED → "error"`, `OUTCOME_DEADLINE_EXCEEDED → "timeout"`; the raw enum is preserved on `providerOutcome`, and an unknown outcome surfaces as `protocol_mismatch`. A single `inference.usage` emission fires at the terminal event (the one carrying `finishReason`), mapping `promptTokenCount`/`candidatesTokenCount`/`thoughtsTokenCount`/`cachedContentTokenCount` onto `TokenUsage`'s `input`/`output`/`thinking`/`cacheRead`. Grounding is surfaced as citation events: a candidate's `groundingMetadata.groundingSupports` expands into one `inference.citation` event per `(support, chunk)` pair, with the citation's `citedText`/`textOffset` taken from the support's `segment` and the `source` taken from the referenced `groundingChunks[].web` entry (uri + title). Citations anchor to the current text block's index — grounding without a preceding text anchor surfaces as `protocol_mismatch`. Chunk kinds other than `web` (a future shape that has not yet appeared in the captured corpus) are skipped to avoid synthesizing a citation source from a field set the parser cannot map; an out-of-range chunk index in a support throws. `inference.error` mapping for non-`STOP` finish reasons is not yet wired into the parser; events carrying that wire shape either fall through with no internal emission or surface as `protocol_mismatch` via schema validation.

### Provider Registry

Providers register as adapter pairs (request builder + response parser). Registration is a map keyed by provider identifier. Custom providers register the same way built-in providers do. No lazy loading ceremony, no class hierarchy.

The built-in registry (`createBuiltinRegistry` in `@intx/inference/providers`) has six keys. `openai` and `openai-compatible` both select the Chat Completions adapter. `openai-responses` and `openai-compatible-responses` both select the Responses adapter. `anthropic` and `google-genai` select their own adapters.

Operators declare custom adapters in `SIDECAR_ADAPTER_MANIFEST`. The value is a JSON array of `{ provider, specifier, export }` entries. Each specifier resolves to arbitrary code, so the manifest is operator configuration, never tenant data. The sidecar merges the manifest entries over the built-in registry, and that merged registry is the single authority. A `model_provider` catalog row names an adapter by its `plugin` key, which is a built-in key or a key that the manifest declares. A key starts with a lowercase letter or digit and contains only lowercase letters, digits, `.`, `_` and `-`. Thus a key can be part of the `inference.source:<plugin>:<model>` grant identifier without ambiguity. A key that the registry does not know fails deploy admission with a clear error, and the sidecar does not use a fallback. A manifest entry's `provider` follows the same key grammar. The hub and the sidecar both refuse to start with a manifest that has an entry outside the grammar, and the error names the entry and the rule. The hub does not use the manifest to resolve adapters. It sends the entries unchanged to every provisioned sidecar on the ensure request, and process provisioners give them to the sidecar as `SIDECAR_ADAPTER_MANIFEST`. Whoever registers a sidecar gets them in the registration response and sets the same variable.

### Credential Injection

Adapters never see the API key. The harness performs credential substitution between the adapter's `buildRequest` and `fetch`, scanning every header value for sentinel placeholders and replacing exact matches with the source's secret. The source holds no secret. It holds a `credentialId`, and the harness resolves the secret from the run's credential cell with a `CredentialMaterialResolver` (`readMaterial`) at send time. The harness reads the secret once per request, and only when a header carries a sentinel. Two sentinels are defined:

- `CREDENTIAL_SENTINEL` — replaced with the secret verbatim. Use for headers like `x-api-key` (Anthropic) and `x-goog-api-key` (Google).
- `BEARER_CREDENTIAL_SENTINEL` — replaced with `Bearer <secret>`. Use for `authorization` headers in providers that follow the Bearer convention (OpenAI and OpenAI-compatible).

A new provider declares its credential header by placing the appropriate sentinel as the header value in its `buildRequest`; no harness change is required. Both sentinels are exported from `@intx/inference` so third-party adapters — loaded from an `AdapterManifest` (`@intx/types/adapter-manifest`) via `loadAdapterRegistry` (`@intx/inference/providers`) — can use them directly. Match is exact: substring occurrences are not replaced.

### Capability Detection

> **Planned / Not Yet Implemented.** The OpenAI-compatible adapter does not detect endpoint features, by base URL or by any other means. Each source states its differences in its `quirks` bag (`OpenAIQuirks`): `maxTokensField`, `reasoningFieldNames`, `forceAssistantReasoningContent`, and `maxEffort`. An absent quirk takes the strict protocol default, and an unknown quirk key fails adapter construction.

Not all OpenAI-compatible endpoints support the same features. "Speaks the OpenAI protocol" is not a single capability — it's a family of overlapping feature sets.

The adapter detects per-endpoint:

- Whether the `developer` role is supported (reasoning models only)
- Whether `reasoning_effort` is accepted
- Which `max_tokens` field name the endpoint expects (`max_tokens` vs `max_completion_tokens`)
- What thinking/reasoning format the endpoint uses (at least five known variants)
- Whether the endpoint supports response caching or the `store` parameter

Detection uses a combination of base URL pattern matching and explicit configuration. When detection is ambiguous, the adapter fails closed (omits unsupported parameters) rather than sending them and hoping.

### Streaming Harness

The harness is the shared infrastructure that all provider adapters build on:

1. Opens an HTTP connection with the adapter's built request
2. Parses the SSE byte stream into `data:` lines, handling `[DONE]` sentinels
3. Passes each parsed event to the adapter's response parser
4. Accumulates partial message state from parser output
5. Emits events on the common event protocol
6. Checks AbortSignal between chunks
7. On error: classifies, emits error event, cleans up the connection
8. On completion: emits terminal event with final message and usage

Provider adapters never touch SSE parsing, connection lifecycle, abort handling, or event emission. They translate request/response shapes. The harness does everything else.

`runInference` wraps each call in a retry layer that buffers an attempt's events until the attempt terminates with `inference.done` or `inference.error`. On `inference.error` the wrapper consults a `RetryPolicy` (see §Retry Behavior); on a retry decision the wrapper discards the failed attempt's buffered events, emits one `inference.retry` event between attempts, and re-issues the underlying HTTP request after the policy-chosen delay. On `inference.done` or an abort decision the buffered events flush to the caller in order. The buffer is per-call and bounded by the size of one attempt's event stream.

The buffer-and-flush model guarantees the caller sees a single clean event stream — exactly one `inference.start`, no orphaned partial deltas, no leaked `inference.error`s from attempts the policy chose to retry. The cost is that no events reach the caller until the wrapper knows the attempt's terminal shape: a consumer that uses `for await ... break` to abandon a call mid-stream will not observe partial deltas because the wrapper holds them in the buffer until commit. Consumers that need token-by-token partials must pin a custom non-buffering wrapper at the inference layer — no streaming-partials emission API exists today.

## Event Protocol

All inference activity — streaming tokens, tool execution, reactor state changes — emits events on a single protocol. This protocol is what session channel subscribers receive. There is no internal event format.

### Event Types

```
inference.start           — Model call begins (carries model ID and turn ID)
inference.thinking.delta  — Reasoning token
inference.text.delta      — Output token
inference.refusal.delta   — Refusal token (OpenAI strict-mode structured outputs)
inference.tool_call.start — Tool call detected (name, partial args)
inference.tool_call.delta — Tool call argument fragment
inference.tool_call.end   — Tool call complete (full args)
inference.usage           — Token accounting for this call (fires before inference.done)
inference.done            — Model call completed normally (carries final message, usage summary and turn ID)
inference.error           — Model call failed (carries error classification and partial message)
inference.retry           — Retry-policy decision between attempts (carries failed attempt #, chosen delayMs, previous error)

tool.start                — Tool execution begins
tool.update               — Partial tool output (streaming tools; planned, not emitted today)
tool.done                 — Tool execution completed

message.received          — Inbound message arrived (reactor-internal; not forwarded to session channel subscribers)
message.queued            — Inbound message queued for later processing (planned, not emitted today)
message.correlated        — Inbound message matched to pending outbound

connector.reply           — Agent reply sent to the conversation (carries content, checkpoint hash and turn ID)

reactor.start             — Reactor initialized
reactor.gate.blocked      — Reactor suspended (reason, gate type, turn ID)
reactor.gate.cleared      — Suspension resolved, reactor resuming (reason `resolved`, `timeout`, `shutdown`, or `abandoned` when its turn was abandoned and nothing resumes). Emitted for every gate that `reactor.gate.blocked` announced, after that event. A suspend that a delivery resolves while the suspend's commit runs announces neither event: that park is over before anyone sees it. For an ask-flow approval (approved, rejected or timed out) and for an abandoned gate it is emitted only; the director gets the resume event, or nothing
reactor.turn.started      — The reactor starts work for a turn in this process (turn ID, resumed flag, message ID)
reactor.turn.ended        — A turn ended (turn ID, outcome, joined turn ID or error)
reactor.done              — Reactor completed normally
reactor.error             — Reactor failed

fork.created              — New fork spawned (mode, fork ID, parent ID)
fork.done                 — Fork completed (with result if child mode)
fork.error                — Fork failed
fork.aborted              — Fork was aborted
                            (fork.* events are planned and not emitted today; see Forking)
```

### Usage Event Ordering

`inference.usage` fires before `inference.done`. This allows subscribers to process token accounting before the terminal event. `inference.done` also carries a final usage summary for convenience, so clients that only care about totals can ignore `inference.usage` and read usage from `inference.done`.

### Partial State

Every `inference.*` event carries a `partial` field: the full assistant message accumulated so far. Subscribers that connect mid-stream receive current state immediately without replaying deltas.

This is critical for multiplayer: multiple clients watching the same agent conversation see consistent state regardless of when they connect. Late joiners get the partial message, not a gap.

### Sequence Numbers

Every event carries a monotonic sequence number scoped to the session. The sequence is globally monotonic across all event types within a session — inference events, tool events, reactor events, and message events all share the same counter. This enables:

- Client-side gap detection (missed events during brief disconnection)
- Deduplication when the same content arrives via both session channel and message bus
- Ordered replay from a buffer for late-joining subscribers
- Total ordering of all session activity for audit

Fork events are planned (see Forking). In the design, they carry both a session-scoped sequence number and a fork ID, so subscribers can route events to the correct conversation view.

## Message Format

The internal message format is provider-agnostic. Messages are converted to and from provider wire formats at the adapter boundary.

### Content Types

- **Text** — Plain text output
- **Thinking** — Reasoning content with an optional cryptographic signature that providers (Anthropic) require echoed back on follow-up turns
- **Redacted thinking** — Provider-filtered reasoning carrying an opaque `data` blob that must round-trip verbatim on follow-up turns
- **Image** — Visual media carried via the `MediaSource` shape (see Generalized Multimodal Taxonomy)
- **Audio** — Audio media via `MediaSource`; not all providers accept this as input
- **Video** — Video media via `MediaSource`; not all providers accept this as input
- **Document** — Document media (e.g. PDF) via `MediaSource`
- **Citation** — Source attribution for an assistant text region, attributed to the nearest preceding TextBlock in the same turn
- **Code execution request** — The model's request to execute code via a server-side tool
- **Code execution result** — Result of a code execution request, paired by `requestId`
- **Tool call** — Function invocation with name, ID, and arguments
- **Tool result** — Execution result with content blocks, optional detail data, and error flag

### Generalized Multimodal Taxonomy

The content-block surface is shaped to absorb the multimodal capabilities of every provider in the catalog (OpenAI, Anthropic, Gemini, opencode-zen) without forcing each adapter to invent its own wire vocabulary. Three concepts hold this together:

#### MediaSource

Media-bearing blocks (`Image`, `Audio`, `Video`, `Document`) carry their payload through a shared `MediaSource` discriminated union, not a flat data field:

- `base64` — inline payload with `mimeType` and `data` (the base64-encoded bytes).
- `file-reference` — opaque provider-native handle (Anthropic `file_id`, Gemini `fileUri`) with `mimeType` for caller bookkeeping.
- `url` — public URL (`https://...`, `gs://...`) the provider fetches itself, with `mimeType` for caller bookkeeping. The harness does not download bytes; the URL is passed to the provider verbatim on the wire and the provider performs the fetch.

The `mimeType` on `file-reference` and `url` is internal discipline: callers must know the content type even when the provider doesn't need it on the wire. Each adapter marshals the variant to its provider's documented shape — Anthropic's `{ type: "base64", media_type, data }` vs. `{ type: "file", file_id }` vs. `{ type: "url", url }`, OpenAI's `image_url` accepting either a data URL or a public URL, Gemini's `fileData: { fileUri, mimeType }`. `file-reference` handles are provider-scoped by construction: an Anthropic `file_id` is meaningless to OpenAI and adapters surface that constraint loudly rather than attempting cross-provider translation. `url` variants are not provider-scoped and round-trip across adapters as long as the URL is reachable from the provider.

#### Per-index block tracking

A streaming response can interleave thinking, text, tool_use, and other blocks at distinct `content_block` indices. The harness keys block state by index in a `Map<number, BlockState>` discriminated by kind. Insertion order is preserved across all keys (JS Map semantic), so the finalized assistant turn reproduces the wire-arrival order of blocks regardless of their numeric values. Per-block state carries:

- Per-thinking-block running text + signature (signatures attach to the right block by index even when they arrive after a subsequent block's deltas have started).
- Per-tool-call markers anchoring tool_use position relative to text and thinking blocks; the tool-call state machine itself (callId → accumulator) lives separately so per-index ownership of ordering is cleanly separated from per-call ownership of arguments.

Every delta event arriving at the harness must carry an `index`. Providers without a wire-level block index (OpenAI Chat Completions) synthesize one at the adapter boundary in arrival order — whichever kind streams first lands at 0, the other (if it appears) at 1. A missing index at the harness boundary surfaces as a `ProtocolMismatchError`.

Citations participate in per-index ordering when their event payload carries an `index`: the harness routes them into a per-index bucket on arrival and interleaves them into the finalized turn immediately after the block at the matching index. Citations whose event payload omits `index` are collected separately and appended at the tail of `content[]`, where consumers attribute them by adjacency per the CitationBlock attribution rule.

#### InferenceEvent variants

The event protocol extensions that surface multimodal content:

- `inference.citation` — emitted when a provider streams citation metadata attached to a text region. The optional `index` field on the event payload names the source content block; when present, the harness interleaves the citation immediately after the block at that index in the finalized turn's `content[]`.
- `inference.thinking.redacted` — emitted when the provider delivers a redacted_thinking block (one-shot, no delta stream).
- `inference.safety_rating` — emitted when a provider surfaces a structured safety signal. The first landed shape is Gemini `promptFeedback.blockReason` (prompt-level block with no candidates); the payload is a `SafetyRatingBlock` carrying the provider-native reason string. The harness appends the block to the finalized turn's `content[]`.
- `inference.image_output` — emitted mid-stream when an adapter finalizes an image-output block, signaling that the image is ready for downstream handoff before the full `inference.done` lands.
- `inference.code_execution.{start,delta,result}` — emitted when the model invokes a server-side code-execution tool; results pair to requests by `requestId`.

All delta-flavoured events (`inference.text.delta`, `inference.thinking.delta`, `inference.block.signature`, `inference.tool_call.start`, `inference.tool_call.delta`) carry an optional `index` field. Presence of `index` means the provider modeled the block position explicitly; absence means a single-block guarantee from the wire (e.g., OpenAI Chat Completions today). Downstream consumers that care about per-block structure walk the finalized `inference.done` turn's `content[]`.

#### Provider coverage

The adapter retrofits land:

- **Anthropic** — image input (base64 + file-reference + url), document input (base64 + file-reference + url) with optional `title`/`context` emitted as siblings of `source` when present and dropped when absent, `redacted_thinking` round-trip (parser + builder), citation streaming (`citations_delta` to `inference.citation`), full per-index propagation on every delta.
- **OpenAI** — image input via the `image_url` shape (base64 data URL + public url passed verbatim); file-reference rejection with explicit messaging because Chat Completions only accepts data URLs and public URLs; document input via the Chat Completions `file` content type (base64 → data-URI `file_data` with a mime-derived `document.pdf` filename; file-reference → `file_id`; url rejected — no URL form on `file`); `DocumentBlock` `title`/`context` are not on this wire; per-index `tool_calls[]` propagation namespaced into the same counter as text/thinking so a tool_call streamed before text doesn't collide with the later text block.
- **Google GenAI** — `inference.safety_rating` from `promptFeedback.blockReason` on prompt-blocked responses (no candidates); usage is emitted on that terminal path from `usageMetadata`. `SafetyRatingBlock` is rewritten to text via `formatSafetyRatingText` when marshaling follow-up request history (output-only; no input wire shape). Candidate-level `safetyRatings` arrays and `finishReason: "SAFETY"` are not yet observed in the discovery corpus.

The wire shapes for both adapters are exercised end-to-end via the session parser-regression (`packages/inference-testing/src/session-parser-regression.test.ts`), which walks the discovery `SUPPORT_MATRIX` and replays every captured session response through the current adapter with the full Invariant list applied.

### Cross-Provider Message Transformation

When conversations cross provider boundaries (model switch, agent handoff, session replay to a different provider), the message history must be transformed. This is a core architectural layer, not a utility, because interchange agents routinely cross provider boundaries — different tenants use different providers, model selection changes mid-conversation based on cost or availability, and agent-to-agent handoffs may involve different backends.

Transformations:

- **SafetyRatingBlock** — prompt-level structured safety is output-only. Adapters rewrite each `safety_rating` block to text via `formatSafetyRatingText` when marshaling request history (Gemini, Anthropic, OpenAI). `transformMessages` applies the same rewrite when a caller invokes it for a model switch; today transform is not wired automatically into the reactor — adapter-side marshaling is the live path.
- **Tool call ID normalization** — Provider ID formats vary (OpenAI Responses API generates 450+ character IDs with pipes; Anthropic has strict format requirements). `createIDNormalizer` builds a bidirectional map from each provider ID to a portable `tc_` ID and back. Nothing outside its tests calls it today: no adapter, no reactor path, and not `transformMessages` normalizes tool call IDs.
- **Thinking block handling** — Encrypted/redacted reasoning blocks are valid only for the originating model. `transformMessages` strips `thinking` blocks when the target model is different. It does not strip `redacted_thinking` blocks. The adapters handle those on marshal: the Anthropic adapter sends them verbatim, the OpenAI Chat Completions and OpenAI Responses adapters drop them, and the Google GenAI adapter throws.
- **Thinking signature preservation** — Opaque signatures for multi-turn reasoning continuity are kept for same-model, dropped for cross-model.
- **Citation block handling** — Citation blocks are server-emitted attribution metadata for content the model already produced; they are not part of the active conversation state subsequent turns need to make sense of, and not every provider's input wire shape accepts them. Dropped when serializing history to a target provider whose wire shape has no citation input; downstream consumers that need to preserve citation attribution across provider switches read the finalized turn's `content[]` directly rather than relying on echo-back through history.
- **Orphaned tool call recovery** — Interrupted conversations show tool calls without results. Synthetic error results are injected so the target model sees a complete tool sequence.
- **Incomplete turn filtering** — Error/aborted assistant messages are filtered during replay to prevent "reasoning without output" errors on the target model.

`transformMessages` is the shared helper for those rewrites when a caller invokes it for a model switch. Adapter `buildRequest` paths also apply provider-specific history fixes (including SafetyRatingBlock → text) on every request. The originating model is tracked per-message, not per-conversation, because model switches can happen mid-conversation.

## Structured Outputs

`InferenceOptions.responseFormat` constrains the model's output to text, free-form JSON, or JSON conforming to a specific schema. The field is a discriminated union shaped to map onto every provider's native surface:

```
responseFormat?:
  | { kind: "text" }
  | { kind: "json" }
  | { kind: "json-schema"; name: string; schema: unknown; strict?: boolean }
```

When omitted the provider's default applies (typically free-form text). `kind: "text"` makes the default explicit and is portable across every provider. `kind: "json"` requests free-form JSON output (no schema). `kind: "json-schema"` constrains the output to a specific JSON Schema.

### Per-provider translation

**OpenAI** (`response_format`):

- `text` → `{ type: "text" }`
- `json` → `{ type: "json_object" }`
- `json-schema` → `{ type: "json_schema", json_schema: { name, schema, strict? } }`

OpenAI strict mode (the `strict: true` flag inside `json_schema`) requires the schema to declare `additionalProperties: false` on every object and list every property as required. With strict mode on, the model guarantees schema-conformant output and surfaces policy declines via the structured `refusal` field rather than emitting free-form prose.

**Google GenAI** (`generationConfig`):

- `text` → no field set (Gemini's default).
- `json` → `{ responseMimeType: "application/json" }`.
- `json-schema` → `{ responseMimeType: "application/json", responseSchema: <schema> }`.

Gemini enforces a JSON Schema subset that is narrower than OpenAI strict mode. Constructs rejected by the Gemini endpoint as of capture:

- `additionalProperties` — rejected outright with HTTP 400 `INVALID_ARGUMENT`.
- `oneOf` — not in the subset.
- `$ref` and `definitions` — not in the subset.
- `patternProperties` — not in the subset.
- Limited `pattern` regex support.

The adapter forwards the caller's schema verbatim. When Gemini rejects, the HTTP error surfaces verbatim through the existing error classifier rather than failing with an adapter-side message that may lag Google's evolving subset rules. OpenAI's `name` and `strict` flags have no Gemini equivalent and are ignored when present.

**Anthropic**: no native structured-outputs API. The adapter raises at the marshaling boundary for `kind: "json"` and `kind: "json-schema"` rather than synthesizing a hidden tool wrapper. `kind: "text"` is a no-op, so a cross-provider call site can pass `{ kind: "text" }` uniformly without conditional logic.

**OpenAI Responses**: the adapter does not read `responseFormat`. It sends no output-format field for any `kind`, and it gives no error or warning. A `json` or `json-schema` request to a Responses source gets the provider's default output.

### Refusal semantics

A model can decline a request on two different channels. They are not
interchangeable in this runtime.

**Structured wire refusal (OpenAI contract).** OpenAI's documented
strict-mode structured-outputs path can surface a safety-policy decline
through a dedicated `refusal` field instead of `content`. On the stream
that appears as `delta.refusal` fragments rather than `delta.content`.
When those bytes arrive, the OpenAI adapter emits:

```
inference.refusal.delta — Refusal fragment (token: string, index?: number)
```

The event shape mirrors `inference.text.delta` so the harness's per-index
block accumulator routes the fragments without new state. The finalized
assistant turn carries a `RefusalBlock { type: "refusal", reason: string }`
so consumers can branch on block type. That path is distinct from
`inference.error`: the HTTP call succeeded; the response is a coherent
decline on the structured channel, not a transport or protocol failure.

**Content-channel decline.** The model can also refuse in ordinary
assistant text (or, under `json_schema`, in schema-conformant JSON whose
fields hold a textual decline). Those bytes travel as normal
`delta.content` / text content. The adapter does **not** promote them to
`inference.refusal.delta` or `RefusalBlock`. Downstream code that only
looks for `RefusalBlock` will not see a content-channel decline as a
structured refusal.

**What is proven where.** Parser and harness coverage for the structured
channel is synthetic: wire-DSL `chunk({ refusal })` streams drive the
OpenAI adapter and `tests/inference/refusal-harness.test.ts` end-to-end.
A live discovery probe under
`packages/inference-discovery-openai/sessions/openai/gpt-5.5/structured-output-refusal-streaming/exchanges/0/`
is retained as a support-matrix `misled` row: against gpt-5.5, a strict
`json_schema` request plus a policy-sensitive prompt never produced a
non-null `delta.refusal`. The model instead streamed schema-conformant
JSON whose `steps` array carried a textual decline (`finish_reason:
stop`). That fixture documents live classifier behavior on the content
channel; it does not prove the structured `refusal` field and does not
replace the synthetic parser coverage.

Gemini and Anthropic have no equivalent structured refusal field;
declines from those providers surface as ordinary text content or as
HTTP errors — content-channel or error-path only.

## Agent Reactor

The inference package provides an event-driven reactor, not a request-response loop. An interchange agent is a long-lived entity that receives messages from multiple sources, reasons about them, and acts. The reactor processes events as they arrive and asks the director what to do next.

### Terminology

This document uses "context" in three distinct senses:

- **Message history** — The array of messages (user, assistant, tool results, system) that form the conversation. This is what gets sent to the model and stored in git.
- **Reactor state** — The full state visible to the director: message history plus active forks, pending gates, async operations, and token accounting. This is the `state` parameter to the director decision function.
- **Context store** — The git-backed persistent store that holds the message history and reactor metadata. This is the storage layer.

When the distinction matters, this document uses the specific term. When it doesn't, "context" refers to the message history.

This document uses these terms for the work the reactor does:

- **Turn** — One inbound request. A turn spans every cycle and every resume of that request, also across a restart. See [Turn IDs](#turn-ids) and [Turn Lifecycle](#turn-lifecycle).
- **Cycle** — One model call and the actions that follow it. The hub's `inference_turn` row records one cycle, not one turn.
- **Conversation turn** — One message in the message history (`ConversationTurn`), for example an assistant turn or a tool-result turn.

### Relationship to the Harness

The harness (described in ARCHITECTURE.md) is the agent's runtime. The inference package is a library the harness uses. The harness:

- Instantiates the reactor with a director, context store, provider configuration, and director policy
- Delivers inbound messages from the message bus to the reactor
- Routes reactor events to session channel subscribers
- Manages the agent's credential lifecycle (the harness resolves each source's secret at send time; the reactor has no credential gate)
- Handles agent lifecycle (startup, shutdown, health checks) — the reactor handles inference lifecycle

The reactor does not own the message bus, the session channel, or the credential store. It owns the inference loop, tool execution, context management, and event emission. The harness is the integration layer.

### Why Not a Loop

A traditional agent loop assumes one input source (the user), one conversation at a time, and synchronous tool execution. Interchange agents face a fundamentally different environment:

- A **collaborative agent** sends a message to Agent X, continues working on something else, and processes Agent X's response whenever it arrives — potentially mid-task.
- A **customer-facing bot** handles User A's conversation when User B sends a message. That's a separate conversation, not a follow-up.
- A **background worker** has no "conversation" to loop through. It sits idle and reacts to inbound work.
- A **coding assistant** works like a traditional loop but may receive system messages (credential refresh, admin commands) at any time.

A loop that checks a queue "between turns" can't serve these use cases without fighting its own structure. The reactor handles all of them with one model.

### Reactor Structure

The reactor processes one event at a time and asks the director for the next action:

```
Event arrives → Director decides → Reactor executes → Next event
```

**Inbound events** (things that happen to the agent):

- `message.received` — A message arrived (from a human, another agent, the system)
- `inference.done` — A model call completed (with assistant message)
- `inference.error` — A model call failed (with error classification)
- `tool.done` — A tool execution completed (with result)
- `reactor.gate.cleared` — A suspension condition resolved (with gate result)
- `resume.execute_tools` — An approval resolved and a parked tool call is being re-run (carries the calls the reactor is about to dispatch)
- `resume.tool_result` — A parked call is answered with a synthesized result (an approval was rejected or timed out; carries the error tool result). The result is injected, not executed, so no `tool.done` follows
- `abort` — The reactor should shut down (with reason). The reactor handles this event itself and does not give it to the director

**Actions** (things the reactor can do, as directed by the director):

- `infer` — Call a model with the message history and options. `InferenceOptions` has no model field: the model comes from the active inference source
- `execute_tools` — Execute tool calls (sequential or parallel)
- `suspend` — Wait for a gate to clear (approval, payment, credential, custom)
- `fork` — Create a new reactor with copied context (planned; see Forking. The reactor does not run it today)
- `emit` — Send a custom event to session channel subscribers (see below)
- `checkpoint` — Name the next commit. A `checkpoint` alone writes nothing (see [Working State and Commits](#working-state-and-commits))
- `wait` — Return to the event loop without shutting down (idle until next event)
- `done` — Reactor is finished (terminal, no further events processed)

The reactor is a thin dispatch layer. It doesn't decide what to do — the director does. The reactor executes actions reliably: manages the streaming harness for inference, dispatches tool calls, and handles suspension mechanics.

### Event Ordering

Events from multiple sources can land in the reactor's queue simultaneously. During an `executeInfer` call, an inbound message may arrive (via `deliver`) before the inference completes and enqueues its `inference.done` event. Naive FIFO processing would hand the `message.received` event to the director first, which appends a user text message to the conversation history — but the preceding assistant message contains tool calls whose results have not been appended yet. The provider rejects the next inference call because the tool call / tool result pairing is broken.

The reactor enforces a priority invariant: when the last message in the conversation history is an assistant message with tool calls (meaning tool results have not yet been appended), inference-cycle events (`inference.done`, `inference.error`, `tool.done`) are dequeued before other events. This ensures the tool-call cycle always completes before inbound messages are interleaved into the history. Once tool results are in place, the reactor reverts to FIFO ordering so inbound messages are processed promptly.

`abort` events are always processed immediately regardless of cycle state.

An internal abandon event (see Abandoning a Turn) has its own place in that order. While cycle events are queued, an abandon of the turn that owns them goes first, because it drops them; an abandon of another turn waits until the cycle is quiescent, so its history append cannot land in the middle of another turn's tool batch. When the cycle is quiescent, the first queued abandon goes before FIFO order.

### The `emit` Action

The director can emit custom events to session channel subscribers via the `emit` action. Custom events use a `custom.*` type namespace and carry arbitrary data. They receive sequence numbers like all other events. They are ephemeral — not persisted to the context store. Use cases: progress indicators, debug information, UI hints.

The director cannot emit events in the `inference.*`, `tool.*`, `reactor.*`, or `fork.*` namespaces. Those are reserved for the reactor.

### Director Decision Function

The director is a single function:

```
(event, state, capabilities) → action | action[]
```

The director receives:

- **event** — What just happened
- **state** — The current message history, active forks, pending gates, async operations, token accounting
- **capabilities** — What the reactor can do (infer, execute tools, fork, suspend, emit, checkpoint, compact, wait, done)

It returns one or more actions. Multiple actions execute concurrently where possible (parallel tool calls).

**If the director throws an exception**, the reactor catches it, emits `reactor.error` with the exception details, and initiates graceful shutdown. The director is user-provided code and must not be able to crash the reactor without a clean terminal event.

**If the model drives a doom loop** — the same tool batch (identical tool names and, by exact match, arguments) executed `doomLoopThreshold` times in a row in one turn, default 3 — the reactor emits a fatal `reactor.error`, ends the turn with `reactor.turn.ended` (outcome `failed`, `error.kind: "doom_loop"`), and initiates graceful shutdown. This guards against a runaway model that repeats an identical call: it makes no progress but keeps paying for an inference every cycle. Each turn has its own count, so the batches of another turn do not change it. A parked turn keeps its count in memory until it resumes. The count is not persisted, so a restart resets it. Passing `doomLoopThreshold: false` disables the guard entirely.

### Action Validation

The reactor validates the action set returned by the director before executing:

- **No conflicting actions** — At most one `infer` action. At most one `done`. `infer` + `done` is invalid.
- **Fork is composable** — `fork` can appear alongside any other action, and fork IDs must be unique. The reactor does not run a `fork` today: it emits a non-fatal `reactor.error` (`Fork action is not supported in this build`) and runs the other actions (see [Forking](#forking)).
- **Multiple tool executions collapse** — Multiple `execute_tools` actions are merged into a single parallel batch.
- **Suspend is exclusive** — `suspend` cannot appear alongside `infer` or `execute_tools`. You either do work or you wait.
- **Reply is terminal for the cycle** — At most one `reply` action. It carries a `content` string. The reactor flushes any pending cycle work, emits a `connector.reply` event carrying the content (and the current checkpoint hash, when one exists), then returns to the event loop to await the next inbound message. Because `reply` ends the cycle by handing content back to the connector, it cannot appear alongside `infer`, `execute_tools`, `done`, `suspend`, or `wait` — the reactor will not both reply and continue doing work or terminate in the same set. It composes with the always-composable actions (`fork`, `emit`, `checkpoint`), which fire before the reply is emitted.
- **Checkpoint is composable** — At most one `checkpoint` per action set; it can appear alongside any other action (it fires before the other action executes). The checkpoint carries a `message` string used as the git commit message of the next commit. With `execute_tools`, that is the first commit of the batch, before the first tool call runs.
- **Compact selects a registered compactor** — The `compact` action carries a `compactor` name (resolved against the reactor's compactor registry) and a `reason` string recorded in the commit's cycle record. Composition rules with other actions are defined in [Context Transforms and Compactors](#context-transforms-and-compactors). The reactor executes it via `executeCompact`, which runs the selected compactor and overwrites the durable turns (`turns.jsonl`, via `ContextStore.writeTurns`) with its output.
- **Wait is exclusive** — `wait` returns to the event loop immediately. It cannot appear alongside `infer` or `execute_tools`.

Invalid action sets produce a `reactor.error` event with a diagnostic message. The reactor does not guess intent.

### Message Handling

Inbound messages arrive at the reactor regardless of current state. Correlated messages (responses to pending outbound requests) are matched and resolved by the reactor before the director sees them (see Correlation). Non-correlated messages are delivered to the director as `message.received` events. The reactor appends the message to the message history when it dequeues the event, before the director decides. The reactor awaits each inference call and tool batch, and it dequeues their completion events before inbound mail. A message that arrives mid-cycle waits in the queue until the cycle is quiet: the inference, any tool batch that follows, and any inference that those tool results start. The director decides when the model sees the message:

**Infer** — Return `infer` at once. The default director does this.

**Queue** — Return `wait`. The message stays in the history, and the next model call sees it. This is the simple case: a human sends a follow-up while the model is generating.

> **Planned / Not Yet Implemented.** The three options below do not exist today. No action aborts an inference call in flight, the reactor does not run `fork`, and the director cannot drop a message, because the reactor appends it to the history before the director sees it.

**Inject as steering** — Abort the current inference call, add the message to the history, and re-infer. The model sees the message immediately. Use case: an admin sends a priority redirect.

**Fork** — Create a new reactor instance to handle the message independently. The current work continues uninterrupted. Use case: a second user starts a conversation while the agent is already busy.

**Ignore** — Drop the message. Use case: duplicate delivery, irrelevant system notification.

### Turn IDs

A turn is one inbound request. Its turn ID spans every cycle and every resume of that request, also across a restart.

A caller names the turn with `reactor.deliver(message, { turnId })`. When the caller gives no `turnId`, the reactor mints a fresh ID for the delivery. The reactor records the turn ID of each event it queues, and it holds the turn ID of the event that it is handling now. It stamps that ID on `inference.start`, `inference.done`, `connector.reply`, and `reactor.gate.blocked`. The harness does not know turns, so the reactor stamps `inference.start` and `inference.done` as it passes them through.

A gate and the pending operation it parks carry the turn ID of the turn that parked them. A director can suspend on the correlation of a pending operation that the running turn or an earlier turn registered (an async pending marker). When the operation has no live gate, that gate moves the operation to the turn that suspends, and the operation takes the gate's ID: the running turn now waits for the operation, so the operation, its gate and its resume belong to the turn that waits. The earlier turn can also have ended (see [Turn Lifecycle](#turn-lifecycle)), and a gate under an ended turn would resume a turn that cannot end again. When the correlation already has a live gate, of any turn, the reactor refuses the suspend with a non-fatal `reactor.error`, registers no gate and moves no operation. It still commits the cycle (see [Gates](#gates)). The pending operation persists its turn ID. A resume continues the parked turn, not the turn that runs when the resume happens:

- An approved or rejected approval continues the pending operation's turn. The turn ID of the correlated delivery does not apply to the resume.
- A gate that clears or times out continues the gate's turn.

A pending operation persisted before turn IDs existed has no turn ID. When the reactor loads it, the reactor gives it the ID `legacy:<correlationId>`, and its rehydrated gate takes the same ID.

A pending operation records whether a live gate parks it (`gated`). An ask-rail approval and an operation that a director suspend waits on are gated. This includes a marker that a tool returns while a director gate already waits on its correlation: the operation then takes that gate's ID and turn. An async pending marker that no turn waits on is not gated. When a gate goes away and its operation stays registered (for example, a director gate on a marker times out), the operation is no longer gated, and the next commit persists that. A shutdown keeps its operations gated, so a parked turn resumes after the restart. A restart registers every loaded operation, but re-arms a gate only for a gated one. A pending operation persisted before `gated` existed counts as gated, because that state re-armed a gate for every operation.

### Turn Lifecycle

The reactor gives each turn one lifecycle in a process: at most one `reactor.turn.started` and at most one `reactor.turn.ended`.

**Start.** The reactor emits `reactor.turn.started` the first time it handles an event of a turn in this process:

- On the dequeue of a new message, with `resumed: false` and the message's `messageId` when it has one.
- On the first resume of a parked turn, with `resumed: true` and no `messageId`. A resume after a restart is a first resume in the new process.

A resume that arrives while the turn's first cycle still runs emits no second start.

**End.** A turn ends when one of its cycles settles and the turn has no live gate and no queued event. The outcome tells why:

| Outcome      | Cause                                                                                                                                                                  |
| ------------ | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `replied`    | The turn settled after it emitted a `connector.reply`.                                                                                                                 |
| `unanswered` | The turn settled with no reply: `wait`, an empty action set, emit or checkpoint only, `compact` alone, or `done`.                                                      |
| `joined`     | A correlated delivery continued another turn. `joinedTurnId` names the turn it continued: the operation's turn for an approval, the gate's turn for an async response. |
| `failed`     | A fatal path stopped the turn. `error` carries a message and a kind.                                                                                                   |
| `abandoned`  | The turn's caller gave up (`abandonTurn`, see Abandoning a Turn).                                                                                                      |

`infer` and `execute_tools` do not end a turn, because they queue the turn's next cycle event. `suspend` does not end a turn, because the turn then holds a live gate. A gate that clears or times out queues its resume in the same step that removes the gate, so its turn does not settle in between.

**Correlated deliveries.** The delivered turn is the turn the caller named on `deliver`, or the turn the reactor minted for it. A delivery awaits once, for the correlation validator, and changes no state before that await, except that it marks its correlation as in progress until its outcome is applied. After it, the reactor reads the current state once and does one thing, from this table. It uses the operation that is registered for the correlation now, under that operation's current turn: a director suspend can have moved the operation to the turn that waits for it while the validator ran.

A correlation ends the delivered turn only when this process has not seen it: the turn has not ended and this process does not hold it open.

| Reactor | Validation                                                                                                                                                | Operation and gate now                                                    | Outcome                                                                                                                                                                                                                                                                                                                                                                                                                |
| ------- | --------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Done    | Any                                                                                                                                                       | Any                                                                       | The delivered turn ends `failed` (`reactor_done`) when this process has not seen it. Nothing else happens.                                                                                                                                                                                                                                                                                                             |
| Running | Does not correlate (no correlation ID, no registered operation, a delivery for the same correlation in progress, the validator returns `false` or throws) | Any                                                                       | A new message under the delivered turn. When that turn ended while the validator ran, the delivery becomes a new message under a new turn ID, and the reactor logs a warning that names both IDs.                                                                                                                                                                                                                      |
| Running | Correlates                                                                                                                                                | No operation (for example, its gate timed out)                            | `message.correlated`; the delivered turn ends `unanswered`.                                                                                                                                                                                                                                                                                                                                                            |
| Running | Correlates                                                                                                                                                | An approval whose gate is gone (it timed out during its suspend's commit) | As above. The deferred timeout answers the parked call.                                                                                                                                                                                                                                                                                                                                                                |
| Running | Correlates                                                                                                                                                | An approval with a live gate                                              | The approval resumes the operation's turn (re-run or denied result), and the delivery's options apply to that turn; `message.correlated`; the delivered turn ends `joined`, naming that turn.                                                                                                                                                                                                                          |
| Running | Correlates                                                                                                                                                | An async operation with a live gate                                       | The gate clears, and its `reactor.gate.cleared` resumes the gate's turn; the response lands in history; the operation is removed; the delivery's options apply to the gate's turn; `message.correlated`; the delivered turn ends `joined`, naming the gate's turn. A marker registered while a director gate already waits on its correlation takes that gate's turn, so the gate's turn is also the operation's turn. |
| Running | Correlates                                                                                                                                                | An async operation with no gate                                           | The response lands in history; the operation is removed; nothing is queued; `message.correlated`; the delivered turn ends `unanswered`.                                                                                                                                                                                                                                                                                |

Two rows come before the table, right after the done check. A delivery admitted while the abandon of the turn it names is pending is dropped with no event: no `message.received`, no history and no resume. Once the abandoned turn has ended, `deliver()` that names it throws, as for any ended turn. This covers an abort that lands while the delivery validates or waits for startup. When the delivery has its own turn ID, such an abort cancels the delivery and does not abandon the parked turn it would resume. When the delivery names the parked turn itself, the abort abandons that turn. A correlated delivery whose operation would resume a turn that is being abandoned (abandoned, not yet ended) resumes nothing: `message.correlated`; the delivered turn ends `unanswered`; the abandon removes the operation.

Each "ends" in the table applies only to a delivered turn that this process has not seen. A malformed approval decision is a correlation-dispatch failure (see Failures). A caller that names another live turn on `deliver` misuses the reactor.

A turn that **this process holds open** has not ended and is one of these:

- A started turn.
- A turn that owns a registered pending operation.
- A turn with an event in the queue. After a restart, this covers a parked turn whose rehydrated gate fired and queued its resume before the turn started in this process.

**Failures.** These paths end turns `failed`. Each path except `deliver()` after done then shuts the reactor down; `deliver()` after done runs when the reactor is already done:

| Path                         | Turns that end `failed`                                                                         | `error.kind`    |
| ---------------------------- | ----------------------------------------------------------------------------------------------- | --------------- |
| Director throw               | The running turn                                                                                | `reactor_fatal` |
| Invalid action set           | The running turn                                                                                | `reactor_fatal` |
| Compaction failure           | The running turn                                                                                | `reactor_fatal` |
| Doom loop                    | The running turn                                                                                | `doom_loop`     |
| Loop throw                   | The running turn, if one runs                                                                   | `reactor_fatal` |
| Cycle commit failure         | The running turn, or the turn whose abandon commits                                             | `commit_failed` |
| External `abort`             | The turn whose cycle event is queued, if any                                                    | `aborted`       |
| Correlation-dispatch failure | The delivered turn unless this process holds it open or it already ended, then the running turn | `reactor_fatal` |
| `deliver()` after done       | The delivered turn, at once, unless this process holds it open                                  | `reactor_done`  |

The `reactor.error` of a loop throw has the message `Internal reactor error: <cause>`. The `reactor.error` and the end of a cycle commit failure have the message `Cycle commit failed: <cause>` (see Context Store Failures).

A parked or queued turn gets no end on these paths, except a parked turn whose abandon commit fails. A running turn that also holds a gate still ends `failed`; after a restart, that gate can still resume it. A `deliver()` after done that names a turn this process holds open (see Correlated deliveries) ends nothing: the reactor drops the delivery, and the turn survives for the restart. A `deliver()` that names a turn that already ended throws, also after done (see Ended turns). A correlated delivery whose validator settles after the reactor is done follows the same rules, except that a turn that ended while the validator ran gets nothing: it already has its end.

No event that carries a turn's ID follows its `reactor.turn.ended`. A turn can end while work of it is still in flight, for example when a correlation-dispatch failure ends the running turn during its inference or its suspend commit. The reactor drops any later event that carries the ended turn's ID. Events that carry no turn ID (for example `tool.start`, `tool.done`, the inference deltas, `inference.error` and `reactor.gate.cleared`) are not dropped by this rule. During the fatal shutdown that follows such a failure, they can still follow the turn's failed end, up to `reactor.done`. A failed abandon commit is the exception for `reactor.gate.cleared`: the abandon announces its gate clears only after its commit, so none precedes or follows the failed end. The reactor also queues no event for an ended turn. After done it drops the event. Before done it emits a non-fatal `reactor.error` and drops the event.

Only `reactor.turn.ended` follows `reactor.done`. Work that the shutdown does not wait for, for example a director suspend whose commit outlives the shutdown, can settle after `reactor.done`, and the reactor drops its events. A delivery after done still ends its turn, so that event passes.

No `connector.reply` or `reactor.gate.blocked` of an abandoned turn is emitted. A reply or suspend commit can be in flight when the abandon arrives; the reactor still commits, and drops the event. A reply emitted before the abandon is already out.

A dropped event already has its sequence number, so a drop can leave a gap in the sequence numbers. Apart from the abandon rule, drops happen only on a fatal-failure path, right before or after `reactor.done`.

**Turns that end with no start.** These turns get `reactor.turn.ended` with no `reactor.turn.started`: a `joined` turn, a correlated delivery that resumes nothing, a delivery after done, and the delivered turn of a correlation-dispatch failure.

**Turns that never end in this process.** These turns get no `reactor.turn.ended`, by design:

- A turn parked at shutdown. It survives the restart.
- A started turn whose resume is queued, but is not yet a cycle event, at an abort or at `done`. The turn is parked.
- A queued turn that never ran before shutdown.
- A turn this process holds open that a `deliver()` after done names.
- A delivery held for startup when the context load or the gate rehydration fails.

**Ended turns.** The reactor records each ended turn ID for the life of the process, so the set grows by one ID for each turn. The record of abandoned turns and the record of joins (each `joined` turn and the turn it joined) also grow for the life of the process, by one entry for each abandon and each join. `deliver()` throws when its `turnId` names a turn that already ended. A turn can also end while a delivery that names it waits for the validator; that delivery does not throw. If it does not correlate, it becomes a new message under a new turn ID (see Correlated deliveries).

### Abandoning a Turn

`reactor.abandonTurn(turnId)` abandons a turn whose caller gave up. It follows a `joined` turn to the turn it joined. It is idempotent, never throws, does nothing for an ended turn or after the reactor is done, and emits no event during the call: it records the turn as abandoned, aborts the operation in flight when the turn runs (a fresh signal serves the next turn), and queues an internal abandon event under the turn. The director never sees that event. The loop handles it without a director call:

1. It drops every queued event of the turn. An approval travels on its `resume.execute_tools` event, so a dropped re-dispatch takes its approval with it: nothing remains to revoke, and a later call that reuses the call ID still hits the ask gate.
2. It clears each gate of the turn and removes the gate's operation when it belongs to the turn.
3. It answers each open call of the turn with an error result (`turn abandoned`) in one tool-result turn: the calls of its inferences that have no result, the calls that an approval re-dispatched (open from the admission), and the parked calls of its operations.
4. It commits, then emits `reactor.gate.cleared` with reason `abandoned` for each cleared gate, then `reactor.turn.ended` with outcome `abandoned`. A gate whose `reactor.gate.blocked` was dropped, because the abandon landed while its suspend committed, gets no `reactor.gate.cleared` either. When the commit fails, the abandon emits no `reactor.gate.cleared`, and the turn ends `failed` (see Context Store Failures). The store still holds the gates, so a restart re-arms them.

| Phase when abandoned                                     | Effect                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                |
| -------------------------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| Not seen (an unknown ID, or a delivery still validating) | Nothing to remove; the turn ends `abandoned` with no `reactor.turn.started`. The delivery is dropped, and a later `deliver()` that names the turn throws.                                                                                                                                                                                                                                                                                                                                                             |
| Queued, not started                                      | Its queued events are dropped, so its message never reaches history; it ends `abandoned` with no `reactor.turn.started`.                                                                                                                                                                                                                                                                                                                                                                                              |
| Running                                                  | Its inference or tool batch gets the aborted signal; no provider call and no tool starts after the abandon. A call whose before-tool decision lands after the abandon is answered with `turn abandoned`, and the decision is not acted on: a suspend registers no gate and persists no operation. Tool results that arrive go into history, but the director gets no `tool.done`. The actions of a decision in flight are all dropped, `done` included. An abandoned batch does not count toward doom-loop detection. |
| Parked                                                   | Its gates and their operations are removed, its parked call is answered, and the state is committed. Operations of the turn that have no gate stay: a later delivery for one resumes nothing.                                                                                                                                                                                                                                                                                                                         |
| Ended                                                    | Nothing.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                              |
| Joined into another turn                                 | That turn is abandoned.                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |

The outcome is `abandoned` also when the turn replied earlier. Known limits:

- An abandon of a parked turn leaves the hub's approval row pending. A later approval for it arrives as a new uncorrelated message, because the operation is gone. A correlated delivery that finds the operation before the abandon removes it is consumed and resumes nothing. This includes any delivery admitted after `abandonTurn()` and before the loop handles the abandon, and an approval that is still validating when the abandon lands.
- An abandon that the loop has not handled when the reactor is done is lost, and the parked turn survives the restart.

### Agent Sends

`agent.send()` in `@intx/agent` delivers one message with a turn ID (`SendOptions.turnId`, or a fresh ID the agent mints) and settles only on the events of the turn it follows. Another turn's `connector.reply` or `reactor.gate.blocked` never settles it.

- A `connector.reply` of the turn resolves the send with the reply, the last assistant turn of that turn's inferences, and the turn ID.
- A `reactor.gate.blocked` of the turn resolves it as `suspended`, with the correlation ID and the turn ID. A send that answers a park while that park's commit runs does not see it: the reactor announces no park that a delivery resolved during its commit. A later park of the turn settles the send, also when it is on the same correlation.
- A `joined` end means that the send resumed a parked turn. The send then follows that turn and settles on its reply or its next park. The result carries that turn's ID.
- An `unanswered` end rejects the send with `TurnEndedWithoutReplyError`. This covers a director that waits, returns no action, or ends the reactor, and a correlated send that resumes nothing.
- A `replied` end can reach a send that is still waiting: the send joined a parked turn that had replied before it parked, and the turn then ends with no new reply. That reply was not the send's, so the send rejects with `TurnEndedWithoutReplyError` too.
- A `failed` end with no fatal `reactor.error` before it (for example a delivery after the reactor is done) rejects the send with `TurnFailedError`. A fatal `reactor.error` rejects the active send at once, whatever its turn. The queue then starts the next send while the reactor shuts down; its delivery reaches a done reactor, so it rejects with `TurnFailedError` (`reactor_done`).
- `reactor.done` rejects the active send and every send still in the queue with `AgentClosedError`, and every later send rejects the same way.
- A send that names a turn that already ended rejects, and the next send still runs.
- Naming another live turn is misuse. For example, a queued send that names the same turn as the send before it starts when the first send's reply settles it, before that turn ends. The reactor then admits its message under a fresh turn, and the named turn's end rejects the second send with `TurnEndedWithoutReplyError`.
- An `abandoned` end rejects the send with `TurnEndedWithoutReplyError` when another caller abandoned its turn.
- An aborted send (`SendOptions.signal`) rejects with the signal's reason at once, and the agent abandons the turn the send follows: after a join, the joined turn. Before its delivery is admitted, that is the turn the send names. When the send names a parked turn (`SendOptions.turnId`), the abort abandons that turn. When the send uses its own fresh turn ID, the delivery is dropped and a parked turn it would resume stays parked. The next queued send starts once the abandoned turn has ended. A queued send that aborts never reaches the reactor.

A workflow step resumes an approval by a send that carries the approval. When the approval's operation is still registered but its gate is gone, the send resumes nothing, so it rejects with `TurnEndedWithoutReplyError` and the step fails.

### INBOX Consumption

The harness consumes messages from the agent's INBOX after delivering them to the reactor. A message that starts or continues the connector thread is fetched, delivered via `reactor.deliver()`, and then flagged as deleted and expunged from the INBOX. A `passthrough` message, which does not join the thread, and a message the router rejected remain in the INBOX for the agent to discover via mail tools. The harness marks each message it delivered and left in the INBOX `\Seen`, so a search for unseen mail does not return it. A message that is already `\Seen` when the harness fetches it counts as read, whoever set the flag, and the harness does not deliver it.

This means messages routed through the connector or matched as agent-initiated responses are not visible to `mail_search` after delivery. The message content enters the conversation history through the reactor's event processing, not through the INBOX. The model cannot poll for these messages — they arrive as `message.received` events and are appended to the history by the reactor when the event is processed.

### Correlation

Correlation connects outbound async tool calls to inbound responses. The reactor owns correlation matching — it is mechanical protocol behavior, not a policy decision.

**Registration.** When a tool returns a pending marker, the reactor registers the correlation ID in its async state. The correlation ID is the marker's only matching criterion, and the registered operation records no expected responder. The operation records the turn ID of the turn that ran the tool (see Turn IDs). A sender requirement is not carried on the marker: the marker comes from a tool running on the model's behalf, so an expectation stated there is asserted by the same trust domain that wants the gate cleared.

**Matching.** When an inbound event carries a correlation ID, the reactor checks it against registered correlations before delivering it to the director. When a correlation validator is wired, the reactor calls it with the registered operation and the inbound message; the validator returns whether the match is authentic, and a `false` (or a throw) delivers the event to the director as a regular uncorrelated event, under the delivered turn, or under a new turn when that turn ended during validation. When none is wired, a registered correlation ID is sufficient on its own.

Sender identity and signature verification belong to that validator and to nothing else. The reactor performs neither: it does not know which channel a message arrived over, nor which signer is authoritative for an address, and the `From` it can see is a value the message asserts about itself. A composition that requires those checks supplies a validator. See MESSAGE.md (Correlation Security) for which of them the shipped composition runs today.

**On match.** The reactor clears the corresponding gate, resumes the operation, and emits a `message.correlated` event. How it resumes depends on what parked. A pending marker awaiting an inbound response (the async-tool path) resumes by injecting the response as a resolution into the message history and letting the gate-cleared event drive the director to re-infer. An approval ask that parked a specific tool call carries that call on its pending operation; an `approved` decision resumes by re-running that exact call — the reactor passes the approval to the re-run's before-tool extensions (`BeforeToolContext.approved`) so the re-run passes the ask gate, dispatches the call, and answers it with a real tool result. The approval applies only to the `execute_tools` action that the director returns for the `resume.execute_tools` event, in that cycle, and only to a call with the same ID, name and arguments; nothing about it persists. The parked call, not a fresh re-inference, is the authorized unit that runs. In both cases the director sees the correlated event flow but does not participate in the matching itself.

For the approval re-run, the reactor raises a `resume.execute_tools` event carrying the re-dispatched call, and the reactor drives the execution. The two rails are distinct. `execute_tools` re-runs the approved call, and its real `tool.done` answers the call. `resume.tool_result` is the reject/timeout path: the reactor injects a synthetic error result that answers the parked call, and no `tool.done` follows.

The default director tracks the outstanding calls of each tool batch (the calls of one `inference.done`) as a set of call ids. A `tool.done` or a `resume.tool_result` answers one call, and the director re-infers once when the last call of that batch is answered. A parked call stays outstanding until the re-run's `tool.done` or the `resume.tool_result` answers it, so a batch with a parked call does not re-infer, and a different batch never waits on it.

A director built after a respawn holds no batches. When a resumed call's batch is unknown, the director rebuilds it from history and the pending operations: the call that is answered or resumed now, plus each call of the assistant turn that holds it that no `tool_result` answers and that a pending operation still parks. An unanswered call with no pending operation was running when the process stopped. Nothing answers it, so the batch does not wait on it. A re-run call that history does not hold opens a batch of its own, and a `resume.tool_result` for such a call re-infers at once. The rebuild takes the first assistant turn that holds the call. The reactor checks that tool call ids are unique only in the assembled prompt (after the context transforms) at each inference, not across the full history.

**Duplicate responses** (same correlation ID, already resolved, or still in progress) are delivered to the director as regular uncorrelated events. A correlation stays in progress from its validation until its outcome is applied, so a duplicate that arrives in the same tick is a regular message too. The reactor does not deduplicate — the director decides whether to process or ignore.

**Orphaned correlations** (pending operations whose responses never arrive) are cleaned up by gate timeouts.

### Forking

> **Planned / Not Yet Implemented.** Forks do not exist today. The action validator accepts a `fork` action, but the reactor does not run it: it emits a non-fatal `reactor.error` (`Fork action is not supported in this build`). No code emits `fork.*` events, and `ReactorState.activeForks` stays empty.

When the director returns a `fork` action, the reactor creates a new reactor instance. Two fork modes are supported:

**Independent** — The new reactor gets a full copy of the message history up to the fork point. After that, the two reactors share nothing. Each has its own message history, its own director state, its own lifecycle, its own token accounting. In git terms, this is a branch that diverges immediately. The harness manages both reactors. Use case: handling a completely separate conversation.

**Child** — The new reactor gets a copy of the message history and reports results back to the parent. The parent can wait for the child (`suspend` on a child-completion gate) or continue working. When the child completes, its result is delivered to the parent as a `fork.done` event. The child's token usage is tracked independently but the parent can query aggregate usage. In git terms, this is a branch that gets merged back. Use case: delegating a subtask to a cheaper model or a specialized tool set.

In both modes, the fork receives:

- A copy of the message history (not a reference — mutations are independent)
- A fresh token accounting counter (starting from zero)
- A fresh async state (no inherited pending operations)
- Director state initialized by the fork policy callback

Fork lifecycle is managed by the reactor. Forks emit their own events (tagged with the fork ID for session channel routing). Forks can be aborted independently. The director tracks active forks via the state object.

### Tool Execution Semantics

**All tools return synchronously from the reactor's perspective.** A tool execution is an async function that resolves with a result. The reactor never blocks on a tool that's waiting for an external event.

Tools that need to wait for something external (a response from another agent, a payment confirmation, human approval) follow the **pending marker pattern**:

1. The tool does its immediate work (sends the message, submits the payment request).
2. The tool returns immediately with a pending marker: `{ status: "pending", correlationId: "abc123" }`.
3. The reactor registers the correlation ID in its async state.
4. The `tool.done` event fires with the pending result.
5. The director sees the pending marker and decides what to do.

The director has several options when it sees a pending result:

**Suspend** — Enter a gate that waits for the correlated response. The reactor suspends but continues receiving messages. When the reactor resolves the correlation, it clears the gate and injects the resolution into the message history.

**Continue** — Infer with partial results. The model sees "message sent, awaiting response" as the tool result and can do other work while waiting. When the reactor resolves the correlation later, it emits a `message.correlated` event and appends the response to the history, where the next model call sees it.

**Fork** (planned; see Forking) — Spawn a child fork that suspends at the gate while the parent continues working. When the reactor resolves the correlation, the child processes it and reports the result back to the parent.

This pattern is uniform across all async operations: message passing, payment requests, approval gates, credential refresh. The tool does the immediate action; the reactor owns matching responses to pending correlations; the director manages the wait strategy.

**Parallel execution with mixed sync/async tools** works naturally. If the model calls `read_file`, `send_message`, and `grep` in one turn, all three execute concurrently. The sync tools complete and return results. The async tool returns a pending marker. The reactor registers the correlation. All three `tool.done` events fire. The director sees two complete results and one pending, and decides how to proceed.

### Async State Awareness

The model needs to know what async operations are pending and when they resolve. Two mechanisms work together:

**Synthetic resolution messages** — When an async operation resolves (a response arrives, a payment confirms, an approval is granted), the director injects a synthetic message into the conversation history. This is a real message, stored in git, part of the persistent context. The model sees it in the natural conversation flow and can reason about it:

```
[system: async_resolution] Agent X responded to your review request (r1):
"The auth module looks good, but the token refresh logic has a race condition on line 42."
```

**Pending status injection (optional)** —

> **Status: not yet implemented.** The `ContextTransform` chain is wired into the reactor and the reactor tracks async operation state, but no built-in transform that injects a pending-status summary ships. The mechanism described in this subsection is intended design; the synthetic resolution messages above and the async-state tracking are real.

A `ContextTransform` can inject a compact summary of still-pending operations before each inference call. This is ephemeral — generated from the reactor's live async state, never written to `turns.jsonl`. It lands in the materialized prompt and is regenerated on each cycle:

```
[pending: agent-y "check database schema" (sent 4m ago)]
```

Pending status injection is opt-in via the context transform chain. Directors that don't need it (coding assistants with no async operations) pay no context window cost.

**Persistence model:**

| Data                                  | In git?                | Survives compaction?          |
| ------------------------------------- | ---------------------- | ----------------------------- |
| Pending marker (original tool result) | Yes                    | Summarized with conversation  |
| Resolution message (synthetic)        | Yes                    | Summarized with conversation  |
| Pending status line                   | No — ephemeral         | Regenerated from async state  |
| Async state (pending ops list)        | Yes — reactor metadata | Yes (metadata, not compacted) |

After compaction, the original pending marker and resolution message are summarized together ("Sent review request to agent-x, received feedback about race condition"). The pending status injection is unaffected — it's regenerated from the reactor's async state metadata, which persists independently of conversation history.

On reactor resume after suspension or restart, the async state is restored from git. Pending operations that haven't resolved are re-injected as status lines (if a context transform is active for that role). Resolved operations are already in the conversation history as synthetic messages.

### Gates

Before executing an action, the reactor checks **gates**. A gate can pass or block.

When a gate blocks, the reactor emits `reactor.gate.blocked` and suspends. It resumes when the gate clears (`reactor.gate.cleared`). Gates handle platform-level concerns:

> **Planned / Not Yet Implemented.** The payment, credential, budget, and child-completion gates exist only as `GateType` values. No shipped code raises them, and the reactor gives them no behavior of their own. A credential failure does not open a gate: the reactor fails over to the next inference source (see [Source Failover](#source-failover)).

- **Approval** — Tool call requires human approval. The reactor suspends and the request flows through the message bus. On approval, the reactor re-runs the parked call. On a rejection or a timeout, the reactor answers the parked call with an error result (`resume.tool_result`), and the turn continues.
- **Payment** — Next action requires payment. Suspends until wallet is funded.
- **Credential** — Provider credential expired. Suspends while sidecar refreshes via control plane.
- **Budget** — Cost/turn/token threshold exceeded. Director decides: compact, pause, or terminate.
- **Child completion** — Parent waiting for a child fork to finish.
- **Message response** — Waiting for a correlated response from another agent or human. The gate holds a correlation ID; when a `message.received` event matches, the gate clears with the response.

**One gate per turn.** A turn holds at most one gate at a time (`MAX_GATES_PER_TURN = 1`). The limit counts gates of every type, not only approvals. The reactor checks it when a suspend starts, before the suspend changes any state. The check refuses the suspend when the turn holds a gate, or when another suspend is still in flight (between its gate registration and its `reactor.gate.blocked`). The check and the gate registration run with no await between them, so a sibling call of a parallel batch sees the first call's gate while that gate's commit is still in flight. The in-flight condition covers a gate that times out during its suspend's commit: the gate manager has already removed that gate, so the gate count alone would admit a second suspend.

- **A refused before-tool suspend** answers its call with an error result: "Another call in this turn is waiting on a gate. Request this call again after that decision." The call gets no gate, no pending operation and no `reactor.gate.blocked`. The result goes into history and queues its own `tool.done`, like a blocked call, so the director sees the call answered while the parked sibling keeps the batch open.
- **A refused director suspend** registers no gate and emits a non-fatal `reactor.error`. It still commits the cycle, as a suspend does, so a pending operation that an earlier event of the cycle registered, for example an async pending marker, survives a restart while the turn stays parked. The operation that the refused suspend named, which can be that same marker or one of an earlier turn, stays registered under its own turn with no gate, also after a restart, so a later delivery for it resumes nothing (see [Turn Lifecycle](#turn-lifecycle)). The default director never suspends, so only a custom director reaches this path.

A refusal never changes when the turn ends:

- The gate-limit refusal happens only while the turn holds a gate, which keeps the turn open, or while a suspend of the turn is in flight. A gate that times out during that in-flight commit has its clear deferred until after `reactor.gate.blocked`, and the deferred clear then queues the turn's resume, so the turn does not settle in between.
- The refusal of a director suspend on a correlation that already has a live gate (see [Turn IDs](#turn-ids)) can happen while the running turn holds no gate. The turn then settles as it would after any action set that leaves it no gate and no queued event.

**Effect on doom-loop detection.** A refused call did not run, so it does not count toward doom-loop detection. When a batch holds N identical gated calls and the model asks again for each refused call, the same single call runs N times in a row: one park, approval and re-run at a time, each time as the only call that runs in its batch. Three such runs trip the default `doomLoopThreshold` of 3, which ends the turn `failed` with kind `doom_loop`.

To raise the limit, the reactor and its consumers need the items below. The reactor already runs its commits one at a time (see [Working State and Commits](#working-state-and-commits)).

- A per-gate in-flight map in place of the single in-flight suspend slot.
- A `send()` result that reports every parked correlation of its turn, not only one.
- A rule for a director suspend while the turn holds a gate.
- Runtime parking of several correlations for one step.
- A connector router that stores parked turns by more than the correlation ID, because that map stops being one-to-one.

### Gate Timeouts

Every gate has a timeout. The director sets the timeout when defining the gate. If no timeout is specified, the reactor enforces a default maximum (configurable at reactor initialization, default 1 hour).

When a gate times out:

1. The reactor emits `reactor.gate.cleared` with a `reason: "timeout"` field
2. The director receives the event and decides the response — retry, fail, switch to a different strategy
3. The timed-out gate is removed from the active gates list

An ask-flow approval that times out is the exception to step 2: the director gets a `resume.tool_result` with the error result `approval timed out`, not the `reactor.gate.cleared`.

Gates without timeouts are resource leaks. The reactor prevents them.

### Gate Behavior During Suspension

Gates are checked before action execution, not polled. The reactor yields and is resumed by the gate's resolution mechanism.

Inbound messages are still delivered to the director during gate suspension. The reactor appends each one to the history, as at any other time (see Message Handling), and the director decides whether to infer now or wait. Suspension doesn't mean deaf.

If multiple gates are active simultaneously (possible when the director suspends at a compound gate or multiple gates from different operations), they resolve independently. The reactor delivers `reactor.gate.cleared` events in the order gates clear. If two clear simultaneously, delivery order is unspecified but both are delivered.

### Suspension, Checkpoint, and Resumption

**Suspend** and **checkpoint** are distinct operations:

- **Checkpoint** sets the message of the next commit. It does not commit by itself: a `checkpoint` alone writes nothing, and its message waits for the next commit point. A commit point with no other work still writes when a `checkpoint` message is set (see [Working State and Commits](#working-state-and-commits)).
- **Suspend** stops the turn at a gate. The turn is idle until the gate clears. Every suspend commits the gate and its pending operation before it emits `reactor.gate.blocked`, so the park survives a process restart. A `checkpoint` alongside a suspend only names that commit.

When the reactor suspends, its resumable state is:

- The message history
- The pending operations. Each one carries the turn ID of the turn that parked it, whether a gate parks it (`gated`), the gate ID and its absolute deadline when it has one. An ask-rail approval also carries the parked tool call.
- The token usage totals

The reactor does not persist gates as separate state. On a restart, it registers every loaded pending operation and re-arms a gate for each gated one, with the time that remains to its deadline.

If this state has been checkpointed, the harness process can restart and the reactor can resume from the checkpoint. This supports the lifecycle patterns in ARCHITECTURE.md — agents that survive restarts, migrate between harnesses, or hibernate when idle.

### Shutdown

When the reactor receives an `abort` event or the director returns `done` (note: `wait` does _not_ trigger shutdown — it returns to the event loop):

1. The director gets no `abort` event and returns no cleanup actions. On an `abort`, the reactor ends the running turn `failed` (kind `aborted`) and starts the shutdown at once. On `done`, the reactor first commits the cycle and settles the turn
2. In-flight inference calls are aborted (AbortSignal fires)
3. In-flight tool executions are aborted (AbortSignal fires) — tools must handle this gracefully
4. Active gates are cleared with `reason: "shutdown"`
5. Child forks receive abort propagation (planned with forks; see Forking)
6. The reactor emits `reactor.done` as the terminal event. A fatal path emits its `reactor.error` before the shutdown starts
7. No further events are processed after the terminal event

**Cleanup time limit**: the reactor enforces a maximum shutdown duration (configurable, default 30 seconds). If cleanup exceeds this, remaining operations are force-killed and the terminal event fires immediately.

**No cleanup actions.** The director takes no part in the shutdown, so the shutdown cannot open a new gate. Shutdown is not interruptible.

### Keeping It Simple

The reactor is small. It is not a workflow engine, a state machine library, or an actor framework. It is a dispatch loop:

1. Wait for an event
2. Give it to the director (catch exceptions)
3. Validate the returned action(s)
4. Execute the action(s)
5. Repeat

The complexity lives in directors, not in the reactor. A coding assistant's director is roughly 50 lines of decision logic. A collaborative agent's director is larger. The reactor itself is the same either way.

## Reactor Director

The reactor director is the consumer's orchestration policy. One core director is required; optional extension hooks layer on top.

### Core Director

The core director is a decision function. It receives an event and returns action(s):

- On `message.received` — Decide: infer now, or wait. The reactor has already appended the message to the history (see Message Handling).
- On `inference.done` with tool calls — Decide: execute tools (which ones, sequential or parallel), or stop.
- On `inference.done` without tool calls — Decide: reply, wait, or done.
- On `inference.error` — Decide: reply with the error, compact, or fail. The error arrives only after the harness retries and the reactor's source failover (see [Source Failover](#source-failover)). The default director replies with an error message.
- On `tool.done` — Decide: infer again, execute more tools, wait, or done.
- On `reactor.gate.cleared` — Resume the suspended action, or take a different action based on the gate result.
- On `resume.execute_tools` — Execute the re-dispatched calls the reactor supplies (an approved approval re-running its parked call).
- On `resume.tool_result` — Count the synthetic tool result the reactor already appended (an approval rejected or timed out) as the answer to its call, and re-infer when that answer completes the call's batch.
- On `message.received` while suspended — Decide: infer now, or wait, as for any other message.

The director also provides:

- **Tool execution** — The actual tool runner. Receives tool calls, returns results. How and where tools run is the consumer's problem.
- **Gate definitions** — Which gates to check before which actions. Can be static or dynamic.
- **Model selection** (planned) — Which model for each inference call. Per-call, not per-session. Enables cost-based routing, fallback, and capability matching. This does not exist today: `InferenceOptions` has no model field, each call uses the model of the active inference source, and only source failover changes that source.
- **Fork policy** (planned; see Forking) — How to initialize a new fork's director state. Called when a fork action is executed.
- **Commit messages** — The reactor commits at fixed points (see [Working State and Commits](#working-state-and-commits)). The `checkpoint` action names the next commit. It does not commit by itself, but a commit point with no other work still writes when a `checkpoint` message is set.

### Extension Hooks

Extensions layer on top of the core director without replacing it. Extensions are guard-style hooks that block or allow rather than mutate content. Content-mutating roles use the Transform / Compactor surface described in [Context Transforms and Compactors](#context-transforms-and-compactors) — the term `Extension` is reserved for hooks that gate.

> **Planned / Not Yet Implemented.** Only the before-tool hook exists (`BeforeToolExtension`). `AfterToolExtension` is a type in `@intx/types` that the reactor never calls. The provider request intercept and message routing hooks do not exist.

- **Before tool execution** — Can block a tool call with a reason (authorization, policy). The first extension that blocks wins — the chain short-circuits and the tool call produces an error result with the blocking reason. Later extensions in the chain do not see blocked calls. Any decision can carry the `ToolAuthorization` the extension resolved (resource, action, effect, the deciding grant and every matching grant); `createAuthzExtension` returns one for every effect. When `authorize` throws, the extension throws and returns no authorization. The `authorize` callback supplied to `createAuthzExtension` carries three arguments: `(resource, action, context: Ctx) => Promise<AuthzCallResult>`. The first two name what the model wants to do; the third is a generic per-call context that lets a higher-layer runtime (today: `@intx/workflow`) attach its own per-call vocabulary without leaking that vocabulary into the reactor or the agent harness. `AuthzExtensionOptions` is generic in `Ctx` with a default of `unknown`; the reactor's call site supplies `{} as Ctx` because it has no domain knowledge to construct anything else. Callers that want a populated context build it by closure: `@intx/workflow`'s per-step env wraps the workflow-level authorize so every authz call delegates with `{ stepId, attempt, runId }: AuthorizeContext` captured for the originating step. Bare callers (anything instantiating `createAgent` outside a workflow run) leave the third arg unused. The widening is type-level only — the existing call shape is preserved, and `permissiveAuthorize` from `@intx/agent/testing` accepts the third arg and ignores it.
- **After tool execution** — Can modify tool result content, details, or error flag. Extensions run in order; each sees the output of the previous. Enables redaction, enrichment, or audit logging.
- **Provider request intercept** — Inspect or modify the raw provider request before sending. Enables header injection, payload logging, or tenant-specific modifications.
- **Message routing** — Intercept inbound messages before the core director sees them. Can filter, transform, or drop messages. Enables cross-cutting concerns like logging, rate limiting, or content safety filtering. The first extension that drops a message prevents further processing.

### Context Transforms and Compactors

Three role-specific abstractions describe how content flowing into and out of the conversation is mutated. They share a common shape — each takes a typed input, produces a typed output, and emits a `TransformRecord` documenting what was done — but differ in where they fire and which file in the context store's working tree their output lands in. Type definitions live in `@intx/types/context-strategy` and the runtime wiring is in `@intx/inference`.

- **`ToolResultTransform`** — Runs on each tool result entering history. The default size-cap policy (`createSizeCapTransform`) ships out of the box: an oversized payload becomes a blob keyed by its content hash (`sha256-<hex>`, from `toolOutputKey`), which the reactor writes via `ContextStore.writeBlob`, and the inline content is replaced with a marker carrying a `tool-output:///{key}` URI. Two calls with the same output share one spill. The reactor calls the transform chain between `toolRunner.run` and `createToolResultTurn`; the transformed output is appended to `turns.jsonl`.
- **`ContextTransform`** — Runs in order before every inference call, producing the materialized prompt. The output goes only to the provider; the durable history in `turns.jsonl` is untouched. The type and chain are wired into the reactor and accept operator-supplied transforms, but no built-in `ContextTransform` ships yet — pending status injection, aged-result clearing, and post-success collapse are all describable as `ContextTransform`s and are the planned built-ins; the only shipped built-in transform is the `ToolResultTransform` size-cap above.
- **`Compactor`** — Named, registered in a registry, invoked explicitly by the director via the `compact` action. Output overwrites `turns.jsonl`; the `TransformRecord` goes into the next commit's cycle record. The director chooses _when_ to compact based on signals it observes (capacity, cost, overflow recovery); the reactor enforces the mechanics.

Every invocation produces a `TransformRecord` carrying the strategy name, version, parameters, reason, and decision details. Records go into the cycle record of the next commit, so a future operator can walk the commits and reconstruct exactly which strategy made which change to any past prompt.

`ToolResultTransform` and `ContextTransform` are configured as ordered chains on the reactor. `Compactor`s are configured as a name-keyed registry; the director selects one by name when returning a `compact` action.

## Tool Interaction Patterns

The model interacts with the world through tools. How those tools accept input, report results, handle failures, and manage state has measurable impact on agent performance, cost, and reliability. The patterns described here are general — they apply to any tool that mutates state, validates content, or produces results the model must reason about.

### Mutation Formats

When a model needs to modify structured content through a tool (a file, a configuration, a database record, a document), it must express the change in some format. The format affects both reliability and cost.

Research across multiple benchmarks and production systems has identified four primary mutation formats. Each has different reliability characteristics depending on the model and the direction of the task.

**Search/replace blocks.** The model specifies an exact string to find and a replacement. No line numbers, no position arithmetic. The model is good at reproducing a chunk of content it recently read (pattern matching) and bad at counting lines or characters. Search/replace plays to the model's strengths. Benchmark data (Kamoi et al., "Diff-XYZ," arxiv 2510.12487, 2025) shows frontier models achieve 0.74-0.95 exact match for generating search/replace edits — substantially higher than unified diff generation (0.43-0.82 exact match) across the same models and tasks.

**Unified diff.** Standard patch format with hunk headers, context lines, and +/- prefixes. Models are better at applying diffs (reading and executing them: 0.90-0.95 exact match) than generating them. Hunk header arithmetic is a consistent source of errors. The asymmetry matters: unified diff is most useful when the harness generates diffs for the model to review or apply, not when the model generates them for the harness.

**Whole content.** The model produces the entire updated content. Highest token cost, highest reliability for small targets (under ~400 lines or equivalent). No format compliance issues — the model generates text. A variant uses a fine-tuned apply model that takes the model's output and merges it with existing content using speculative decoding, enabling high throughput without sacrificing accuracy.

**Lazy edit with apply model.** The model uses placeholder markers (e.g., `[... unchanged ...]`) to indicate regions that should be preserved from the original. A purpose-trained smaller model resolves the placeholders against the original content. This separates the planning model (which decides what changes) from the apply model (which produces the merged output). Requires an additional model endpoint and adds latency for the apply step.

The inference layer does not mandate a mutation format. Tool definitions choose the format that matches their mutation target and the model's capabilities. The patterns above inform that choice.

**Format compliance varies by model.** From the Aider code editing benchmark, search/replace format compliance rates range from 84% (o1-preview) to 98% (Claude 3.7 Sonnet). Models that cannot reliably produce a structured format should use whole-content tools instead. The tool definition should match the model's demonstrated reliability, not an ideal format. Format compliance should be measured per-model as part of tool development, not assumed.

**Layered matching.** Tools that accept search/replace input should implement fallback matching: exact match, then whitespace-normalized, then fuzzy (Levenshtein/difflib), then progressively looser heuristics. Every production system that achieves high reliability uses this pattern. A single exact-match strategy causes avoidable failures when the model introduces minor whitespace differences.

**Structured error feedback on match failure.** When a mutation target cannot be found (the search string doesn't match the file), the tool result must include what the content actually looks like near the expected match point. Telling the model "not found" is insufficient. Showing the model "you said X, but the content at that location is Y" enables immediate correction.

### Validation Authorities

A validation authority is any external system that can evaluate the correctness of a mutation and return structured diagnostics. The inference layer does not care what the authority is — only that it returns structured feedback with severity, location, and message.

Examples: a language server (LSP) validating code, a JSON schema validator checking configuration, a SQL linter checking queries, a Kubernetes admission controller validating manifests, a prose grammar checker reviewing documentation. The pattern is identical across all of them: tool mutates content, authority validates, diagnostics enrich the tool result.

**Integration through the after-tool-execution extension hook.** Validation does not belong inside individual tool implementations. It belongs in the extension layer. An after-tool-execution extension inspects the mutation (file path, content type, change summary), submits it to the appropriate authority, waits for diagnostics, and enriches the tool result with structured error information. The tool itself handles the mutation; the extension handles validation. This separation means new validation authorities can be added without modifying tool code.

**Diagnostic format.** Diagnostics from any authority are normalized to a common structure: severity (error, warning, info), location (file/path/line/column or equivalent), message, and optionally a machine-readable code and suggested fix. The tool result includes diagnostics in a format the model can read and act on. Raw protocol output (JSON-RPC responses, XML validation reports) is not useful to the model. Formatted, human-readable diagnostics are.

**Severity filtering.** Not all diagnostics warrant model attention. Errors should always be reported. Warnings may or may not be relevant depending on the task. Informational diagnostics are noise. The extension filters by severity and caps the count of diagnostics per result to a model-manageable number configured by the extension. Too few diagnostics and the model misses problems; too many and the context is overwhelmed with validation output that displaces useful information.

**Cross-target diagnostics.** A mutation to one target can cause errors in other targets. Changing a field name in a schema causes validation failures in every document that references it. Modifying an API contract breaks every client that depends on it. The extension should report diagnostics from the mutated target and from a bounded set of affected targets. Reporting every error across all targets is counterproductive; reporting only the mutated target misses cascading failures. The bound is configured by the extension based on the target topology — a system with 5 dependents needs different limits than one with 500.

**Mechanical fixes.** Some validation authorities provide not just diagnostics but also suggested fixes (auto-corrections in linters, suggested edits from schema validators, quick-fix actions from language servers). When a diagnostic includes a fix that can be applied mechanically, the tool can apply the fix internally and re-validate without involving the model. This is the highest-leverage optimization: the error is caught, fixed, and verified in a single tool execution. The model never sees the failure, the context is not polluted, and the cache prefix is not affected.

### Tool Result Lifecycle

Tool results enter the message history and stay there. Over a long session, old tool results accumulate — file contents that have since changed, search results that are no longer relevant, error messages from issues that were resolved cycles ago. This has two costs: token spend (every old result is re-sent on each inference call) and context degradation (model performance measurably worsens as context grows — see Context Window Tracking for measurements). Old tool results sitting in the middle of a long conversation are in the worst position for both cost and retrieval quality.

**Tool result clearing.**

> **Status: not yet implemented.** No built-in `ContextTransform` implementing tool-result clearing ships; the transform chain is wired but this transform is not built. The description below is intended design.

A `ContextTransform` can clear old tool results before each inference call. Cleared results are replaced with a placeholder indicating that the result existed but was removed. The model knows the tool was called and completed, but does not see the full output. Clearing is ephemeral — it affects the materialized prompt for the cycle but not the durable history in `turns.jsonl`.

Clearing strategy: prioritize clearing the oldest and largest tool results first. Results from the current step (the most recent tool call/response cycle) should never be cleared. Results from older steps that have been superseded by newer information (a file was read again, a search was re-run) are safe to clear. The director controls the clearing policy.

**Post-success collapse.**

> **Status: not yet implemented.** No built-in `ContextTransform` implementing post-success collapse ships; the transform chain is wired but this transform is not built. The description and cache analysis below are intended design.

When a tool fails and the model retries, the failure sequence (error result, model apology, retry call, success result) pollutes the conversation. After a successful retry, the failure sequence can be collapsed into a compact annotation on the successful result: "Applied successfully. 2 prior attempts failed: missing required field, invalid reference format." The model retains the lesson without the verbose error/retry/apology turns consuming context.

Collapse should happen before the next inference call so the collapsed form becomes part of the stable cache prefix. The alternative — leaving the full failure sequence — gives better immediate cache hits (the prefix is unchanged) but worse long-term cost (the verbose sequence is re-sent on every future cycle at 10% of base price per cached token).

**Cache invalidation from collapse.** All current providers use prefix-based caching. Modifying content at position N in the conversation invalidates the cache from position N through the end of the request — including content after the collapsed region that is byte-identical to its previous version. The tokens are at different offsets in the sequence, so the KV-cache entries are invalid. This is a fundamental property of how attention-based caching works, not a provider limitation.

The implication: collapse is cheapest when the failure sequence is near the end of the conversation (small tail to rebuild) and most expensive when it is near the beginning (most of the context must be re-cached). Since failure sequences typically occur in the most recent turns, the typical case is favorable. If a failure sequence is deep in history, it may be better to defer its collapse until the next full compaction rather than pay a large cache rebuild for a small token savings.

**Tool-internal retry.** The strongest pattern for handling tool failures is to never let them enter the conversation. When a tool detects a failure it can fix mechanically (validation authority provides a fix, format error has an obvious correction, retry with different parameters), it should retry internally and return only the final result. The model sees one tool call and one successful result. No context pollution, no cache impact, no wasted tokens on error/retry cycles.

Tool-internal retry works for: format validation failures, mechanical fixes from validation authorities, transient errors (network timeouts, lock contention), and idempotent operations that can be re-attempted safely. It does not work for failures that require the model to reason about a different approach — those must enter the conversation so the model can adapt.

**Tool-output spills.** When a tool result exceeds the inline budget, the default `createSizeCapTransform` spills the full payload to the context store and substitutes a pointer for the inline content. The pointer takes the form `tool-output:///{key}` — three slashes, empty authority, the key in the path so case is preserved. The key is `sha256-` and the hex SHA-256 of the spilled bytes. The `read_file` tool recognizes this URI scheme and resolves it through a `BlobReader` capability that the harness backs with the context store. A workflow step keeps its spills in its step state in the workflow-run repository, so a later invocation and a replacement host read them too. Any other scheme, missing or non-empty authority, extra path components, query string, or fragment is rejected; missing blobs throw. The model has no direct path into the context store's working tree — the URI is the only handle, and it does not encode a filesystem location. The transform also emits a `TransformRecord` (`strategy: "size-cap"`, `reason: "exceeded-cap" | "within-cap"`) so the cycle record captures every invocation.

### Mutation Transactions

Tools that mutate state should support transactional semantics: checkpoint before mutation, roll back on failure. The mechanism depends on the mutation target:

- **Filesystem** — Git commit or snapshot before modification; `git restore` or equivalent on failure
- **Database** — SQL transaction; rollback on error
- **API state** — Record the prior state; issue compensating calls on failure
- **Configuration** — Copy-on-write; restore the copy on failure

These are application-level transactions, managed by the tool implementation. The reactor's `checkpoint` action (described in Suspension, Checkpoint, and Resumption) is a separate concern: it commits the conversation state (message history, async state, token accounting) to the context store. A reactor checkpoint does not create a savepoint of the external system being mutated. The reactor commits the conversation before each tool call runs (see [Working State and Commits](#working-state-and-commits)), so the conversation is always checkpointed before a mutation: after a crash, the committed state names the call and its allow decision. Rolling back the external mutation (the database, the filesystem, the API) is the tool's responsibility, not the reactor's.

Transaction granularity is the tool's decision. Per-call transactions maximize safety but add overhead. Batch transactions (one savepoint before a sequence of mutations) balance safety and performance. The inference layer provides conversation checkpointing; tools provide mutation rollback. The two are orthogonal.

## Context Management

### Inference Trace Storage

Inference activity is stored separately from mail. Each inference cycle produces one `inference_turn` row, with its streaming parts stored in `turn_part` rows ordered by `ordinal`. The row captures the model, status, and time bounds of the cycle. Parts capture individual content blocks: text, reasoning, tool calls, tool results, and step markers.

This separation means mail records are pure RFC 5322 MIME objects, and inference traces are queryable independently. The `/turns` endpoint serves these records to UI clients.

### Context Store

The context store is a git-backed persistent store for the message history and reactor metadata. The inference package defines the context store interface; implementations live in separate packages, matching the storage backend pattern from ARCHITECTURE.md:

- **Filesystem git** — Native git on disk for Bun/Node environments. Fast, full git functionality.
- **In-memory git with remote sync** — For browser/worker environments using isomorphic-git or equivalent. Loaded on initialization, synced on commits.
- **Virtual filesystem** — For environments with partial filesystem semantics.

The reactor accepts any implementation that satisfies the interface. This keeps the inference package runtime-agnostic while allowing each deployment environment to use the appropriate backend.

### Context Store Failures

If the context store fails to read on reactor startup, the reactor cannot initialize. It emits `reactor.error` and terminates.

If the context store fails to write during a cycle commit, the turn fails. The reactor ends the running turn `failed` with kind `commit_failed`, emits a fatal `reactor.error` with the message `Cycle commit failed: <cause>`, and shuts down. The turn ends before the error, so the send of the turn rejects with a `TurnFailedError` that carries the kind: the tools of the turn can have run before the failed commit. A parked or queued turn gets no end, except a parked turn whose abandon commit fails: that turn ends `failed`. The work that the failed commit holds does not continue: a suspend does not emit `reactor.gate.blocked`, a reply does not emit `connector.reply`, and no tool call of the batch starts after the failure. The turn fails at once: the shutdown waits for a tool of the batch that still runs only up to the shutdown timeout. A tool that returns after the failure gets no result transforms, so it writes no spill. A tool call whose write-ahead commit fails does not start.

The failure is sticky. After a failed commit, every later commit in the same reactor fails with the same error and writes nothing. A commit that throws can still have landed, so a later commit could store its facts again or conflict with them. The reactor takes the cycle record before the write starts, so it does not retry the facts of a failed commit.

For the in-memory git backend with remote sync: if the sync fails, the commit succeeds locally (data is not lost) and the sync failure is reported. The reactor continues. The next commit retries the sync.

### Git as Context

The message history is stored in the agent's git-backed local storage. This is not an afterthought — git is the context mechanism, not just a persistence layer.

**Audit is built in.** Every context mutation is tracked by git. Who added what message, when, in response to what event — it's in the commit history. No separate audit trail for context changes; git is the audit trail. This satisfies the observability requirements in ARCHITECTURE.md without additional infrastructure.

**Compaction is visible.** Compacting context replaces older messages with a summary. The old messages remain in the repository's commit history, but the working state is compact. Auditors can see what was compacted, when, and why.

**Suspension with checkpoint is durable.** When the reactor checkpoints and suspends, the context is persisted in git. The reactor can be killed and restarted; it reads context from git on resume.

**Migration works.** If an agent migrates from one harness to another, context travels as a git repo. Push and pull.

### Working State and Commits

During active operation, the reactor works with an in-memory representation of the message history for performance. Git captures snapshots at commit points. On resume after suspension, the reactor reconstructs state from the last git commit.

The reactor commits at these points:

| Point                                    | What the commit makes durable                                                                                                        |
| ---------------------------------------- | ------------------------------------------------------------------------------------------------------------------------------------ |
| Before each tool call runs (write-ahead) | The assistant turn that names the call and the call's `allow` decision. The tool starts only after this commit.                      |
| After each batch of tool results         | The tool-result turn, the decisions and the transform records of the batch. The director gets `tool.done` only after this commit.    |
| Suspend, and a refused director suspend  | The gate and its pending operation.                                                                                                  |
| `reply`, `wait`, `done` and `compact`    | The work of the cycle.                                                                                                               |
| Abandon                                  | The answers of the turn's open calls and the removal of its gates. A failed abandon commit fails the turn with kind `commit_failed`. |

An inference alone does not commit. Its assistant turn goes into the next commit, which is the write-ahead commit when the model asks for a tool call. A commit with no work and no `checkpoint` message writes nothing, for example the result commit of a batch whose calls all suspended.

An abort or an abandon can land while a write-ahead commit writes. The tool then does not start, and the call gets an `aborted` or `abandoned` decision after its committed `allow`. A reader takes the last decision for a call ID.

A failure that stops the reactor while a batch runs, such as a correlation-dispatch failure, ends the turn failed. The batch then makes no result commit, and no commit follows `reactor.done`.

The calls of a parallel batch commit at the same time. The commits run one at a time, and each takes the cycle record when it starts to write. The calls that wait behind a write share the next commit, so a batch can make fewer write-ahead commits than it has calls. Each call's `allow` decision is still in a commit that lands before its tool starts.

A director can return `execute_tools` with no inference before it. No assistant turn then names the call, and the write-ahead commit holds only the call ID in its decision. The workflow default director always infers before it runs a tool call.

### Cycle Records

Each commit the reactor makes carries a cycle record (`CycleRecord` in `@intx/types/cycle-record`): the facts it learned since its previous commit, so each fact is stored once.

- **`decisions`** — one `ToolCallDecision` for each settled tool call, in decision order: `allow`, `block` (an extension blocked it or threw), `suspend`, `refused` (the gate limit refused the suspend), `aborted`, `rejected` (the approver rejected the parked call), `expired` (the approval timed out) or `abandoned`. Each entry carries the reason when there is one, whether an approver approved this run, and the `ToolAuthorization` of the first before-tool extension that supplied one. One call can have several entries, for example `suspend` and then `allow`; the last entry is its latest outcome. The call's arguments and result are in the turns.
- **`inferences`** — the source (`LastCycleSource`) and token usage of each inference call.
- **`transforms`** — the `TransformRecord` of each tool-result transform, context transform and compactor invocation.

The reactor takes the record when a commit starts to write, before its first await, so a fact that arrives while a commit writes goes to the next commit.

A workflow step stores the record of each commit in the entry that commit adds to its step state in the workflow-run repository, so the repository's history holds every record of every turn.

### Context Window Tracking

Token usage is tracked per-message from provider usage reports. The context store maintains a running total of consumption alongside the message history.

> **Planned / Not Yet Implemented.** The package has no token estimation. The reactor adds usage to its token accounting only from the `inference.done` of a completed call, so a failed or aborted call adds nothing.

When usage data is unavailable (errored or aborted requests), the package falls back to character-based estimation (characters / 4) calibrated against the last successful response. This heuristic is imprecise — it undercounts for CJK text and overcounts for single-character-heavy code — but it provides a usable floor for compaction decisions and wallet accounting. Providers that return usage data on error responses are preferred.

**Context length degrades performance.** Research (Liu et al., "Lost in the Middle," TACL 2024; arxiv 2510.05381) demonstrates that model performance degrades as context length increases, even when the model can perfectly retrieve all relevant information. The effect is task-dependent and model-dependent — frontier models on simple retrieval tasks show single-digit degradation, while smaller models on complex reasoning tasks show degradation exceeding 50%. The degradation follows a U-shaped curve: information at the beginning and end of context is retrieved most reliably; information in the middle suffers a roughly 20 percentage point accuracy drop relative to the ends. This is not purely a retrieval problem — it is a property of attention mechanisms under long inputs.

The implication for context window tracking is that the token count is not just a budget to stay under. It is a quality signal. A conversation consuming 80% of the model's context window is measurably worse at reasoning than the same conversation at 40%, even if no information has been lost. Context window tracking should inform compaction decisions not just at the overflow boundary but at quality thresholds well before it. The cost-based compaction trigger (described below) serves this purpose indirectly — high input token cost correlates with long context and degraded quality.

### Compaction Triggers

Compaction is invoked by the director via the `compact` action, which selects a named `Compactor` from the reactor's registry (see [Context Transforms and Compactors](#context-transforms-and-compactors)). The director chooses _when_ to compact based on signals it observes:

- **Capacity** — Context usage approaches the model's window limit. This is the standard trigger.
- **Cost** — The per-request input token cost exceeds a threshold. A conversation spending $0.50/request on input tokens when it could spend $0.10 after compaction is wasting wallet balance. The cost threshold is configured by the tenant or agent policy.
- **Overflow recovery** — The model rejects a request as too long. The reactor does not compact automatically, and no compactor ships. A `context_overflow` error does not fail over: it goes to the director, and the default director replies with an error message. A custom director can return `compact` with a compactor it registers.
- **Quality** — Context length has crossed a threshold where model performance is measurably degraded. This is distinct from capacity (which triggers near the hard limit) and cost (which triggers on per-request spend). A quality trigger fires earlier, compacting proactively to maintain reasoning accuracy rather than waiting for the context to approach overflow. The threshold is model-dependent and configured by the agent policy.
- **Explicit** — The director requests compaction directly.

### Compaction Contract

The compaction director receives the current message history, trigger reason, and wallet balance context. It returns a compacted message history that must satisfy:

- Tool call / tool result pairing is preserved. Every tool call in the compacted output has a corresponding tool result. Orphaned calls or results are not permitted.
- Message ordering is preserved. The compacted output is a valid conversation that the target model can process.
- Pending async operations (tool results with pending markers that have not resolved) are preserved in the compacted output. They cannot be removed because the reactor still holds active gates for them.
- The compacted output is shorter (in tokens) than the input. A compaction that produces equal or longer output is a no-op and the reactor logs a warning.

Compaction itself costs tokens (the summary generation is an inference call). If the wallet is nearly empty, a cheaper compaction strategy (or simply truncating old messages without summarization) may be better than generating an expensive summary.

## Error Classification

Provider errors are classified into categories that determine the reactor's response. Classification is provider-aware because each provider reports errors differently.

### Error Categories

- **Retryable** — Rate limits (429), server errors (500, 502, 503, 504), overload, network failures. Response: exponential backoff with retry, then failover to the next source.
- **Context overflow** — Request exceeds the model's context window. Each provider phrases this differently (20+ known patterns). Response: no retry and no failover. The director gets the error. No compactor ships, so the default director replies with an error message.
- **Credential failure** — Authentication rejected, token expired. Response: no retry. The reactor fails over to the next inference source. When no source is left, the director gets the error, and the default director replies with an error message. The reactor has no credential gate and does not suspend for a credential refresh.
- **Quota exhausted** — Provider-level usage limit hit (distinct from transient rate limits). The `runInference` wrapper retries it mechanically (see Retry Behavior); once the wrapper gives up, the reactor fails over to the next inference source rather than re-running the exhausted one.
- **Fatal** — Invalid request, unsupported model, malformed content. Response: fail immediately with diagnostic information.
- **Aborted** — Caller cancelled via AbortSignal. Response: clean termination.
- **Timeout** — Per-call inactivity or total wall-clock cap fired (see Per-Call Timeouts). The call produced no usable response. Response: treat as transient infrastructure failure rather than as a model decision. The `runInference` wrapper retries it, then the reactor fails over to the next source.
- **Protocol mismatch** — Upstream emitted a chunk that violates the provider's streaming protocol: malformed JSON, schema validation failure, or an out-of-order event sequence; the offending chunk is preserved in `error.raw`. Response: no retry — retrying the same request won't fix the bytes. The reactor fails over to the next source.

The classifier inspects HTTP status codes, error response bodies, and provider-specific error message patterns. The classified error is delivered to the director as an `inference.error` event only after the wrapper's retries and the reactor's source failover. The director then decides the response — reply, compact, or fail. The error categories inform the director's decision but do not hardcode the response.

### Retry Behavior

Mechanical retry of a transient failure (the same HTTP call re-issued with the identical body) lives in the inference layer's `runInference` wrapper, not in the director. The wrapper consults a per-call `RetryPolicy` on every `inference.error`; the director sees an error only after the policy has decided the call is not worth re-issuing. This keeps the boundary clear: the inference layer handles transport flakes (TCP resets, 5xx, rate-limit jitter, half-streamed connection drops); the agent layer handles semantic recovery (continuation prompts, role-specific escalation, model swaps).

`InferenceOptions.retryPolicy?: RetryPolicy` overrides the default; when omitted the harness applies `createDefaultRetryPolicy()`. The policy receives a `RetrySituation` carrying the classified `InferenceError`, a 1-indexed attempt counter (the first failure has `attempt: 1`), and `elapsedMs` measured from the first attempt against the harness `Scheduler`. The policy returns `{ kind: "abort" }` to surface the error or `{ kind: "retry", delayMs }` to re-issue after waiting `delayMs`. Async policies are supported.

The default policy's per-category behaviour:

- **`credential_failure`, `context_overflow`, `fatal`, `aborted`, `protocol_mismatch`** — always abort. These categories describe a deterministic per-call failure that re-issuing the identical request cannot resolve.
- **`retryable`, `timeout`** — up to 3 attempts total. 500 ms before attempt 2, then 1000 ms before attempt 3, then abort.
- **`quota_exhausted`** — up to 3 attempts total. The delay is taken from the error's `retryAfterMs` when the provider returned one (the server told us when it would be ready); otherwise a flat 1000 ms baseline that does not grow across retries.

The retry delay is awaited against `Dependencies.scheduler.setTimeout`; the caller-supplied `signal` short-circuits the delay so an abort during the wait wakes the wrapper immediately and the next attempt surfaces `inference.error` of category `"aborted"` from its entry-time signal check. Virtual-clock test harnesses advance the delay without sleeping real wall-clock.

Between attempts the wrapper emits one `inference.retry` event carrying the failed attempt's number, the policy-chosen `delayMs`, and the classified error. Consumers that want telemetry on retry frequency or tuning data subscribe to this event; consumers that do not care can ignore it.

If a custom policy throws synchronously or its returned Promise rejects, the wrapper treats the failure as `{ kind: "abort" }` and surfaces the original `inference.error` to the caller. The policy's own exception is logged at `warn` (so a misbehaving custom policy is not invisible) and dropped — the inference error is what the caller needs to act on, not the bug in the policy callback.

Mechanical retry for `quota_exhausted` is owned solely by this wrapper. The reactor drives one wrapper pass per inference source and then fails over to the next source on any non-source-invariant error, including quota; it adds no same-source retry of its own. The worst case for a sustained `quota_exhausted` response that omits `retryAfterMs` is therefore the wrapper's cap of **3 HTTP calls per source** (a flat 1000 ms baseline between attempts), repeated across at most the configured failover sources — 3 calls times the number of sources, with no reactor-level multiplier on top.

One consequence: a quota error now fails over immediately once the wrapper's attempts are spent. For a multi-source agent this is the intended behaviour — move to a healthy source rather than sit on a throttled one. For a single-source agent whose provider returns `quota_exhausted` without a `Retry-After`, the error surfaces after the wrapper's few short attempts instead of a long same-source wait; operators who need extended pacing for that case supply a custom `RetryPolicy` via `InferenceOptions.retryPolicy`.

### Source Failover

An agent has a priority-ordered list of inference sources (see ARCHITECTURE.md). The head of the list is the active source, and the tail is the failover chain. The reactor takes two optional hooks in its config: `failOverToNextSource` moves the active source to the next entry, and `resetToPreferredSource` moves it back to the head. Without these hooks, the reactor runs the single active source with no failover.

Each inference cycle starts at the most-preferred source, so a failover in an earlier cycle does not demote the agent for good. The reactor runs one `runInference` pass per source. When the pass ends in an error, the reactor uses the error category:

| Category                                                                             | Reactor response                                                                                            |
| ------------------------------------------------------------------------------------ | ----------------------------------------------------------------------------------------------------------- |
| `retryable`, `timeout`, `quota_exhausted`, `credential_failure`, `protocol_mismatch` | Source-specific. Fail over to the next source. When no source is left, give the last error to the director. |
| `context_overflow`, `fatal`, `aborted`                                               | Source-invariant. No other source serves the call differently. Give the error to the director at once.      |

The wrapper has already spent its retries against the failed source, so the reactor adds no same-source retry. A failover clears any pacing delay that the failed source asked for (see Proactive Pacing).

Subscribers see every pass. Each source's pass emits its own `inference.start`, so a cycle that fails over emits a second `inference.start`. The `inference.error` of a failed source also reaches subscribers. The director gets only one terminal event for the cycle: the `inference.done` of the source that served the call, or the last `inference.error`.

### Proactive Pacing

Some adapters read the provider's rate-limit headers on a successful response. When the headers show that a limit is used up, the adapter returns a delay, and the harness puts it on `inference.done` as `pacingDelayMs`:

- **Anthropic** — The `anthropic-ratelimit-{requests,input-tokens,output-tokens,tokens}-remaining` and `-reset` headers. For each dimension whose remaining count is zero, the delay is the time until its reset. The adapter returns the longest delay.
- **OpenAI Chat Completions and OpenAI Responses** — `x-ratelimit-remaining-requests` and `x-ratelimit-reset-requests`. When no requests remain, the delay is the reset duration.
- **Google GenAI** — No pacing.

The reactor waits `pacingDelayMs` on the injected scheduler before its next inference call, of any turn, and logs the wait. An abort during the wait (for example, an abandon of the turn) keeps the delay, so the next inference still waits. A failover to another source clears it.

## Per-Call Timeouts

Every `runInference` call arms two timers: an inactivity timer reset on every chunk the harness receives from the wire, and a total wall-clock cap that starts at `fetch()`. When either timer fires, the harness aborts the underlying fetch's combined `AbortController` and emits an `inference.error` with category `"timeout"` and a message naming which timer fired and its threshold value. The combined controller wires together the caller-supplied signal (if any) and the harness's internal timeout signal, so a fetch implementation that respects `AbortSignal` sees both.

"Wire chunk" means any SSE data line the harness reads, not strictly the events the harness yields downstream — heartbeat frames, sentinel-only chunks (e.g. `[DONE]`), and trailing usage events all count as activity. This is the more permissive of the two natural rules: it treats any sign of provider liveness as defeat of the inactivity timer, which is what "stalled SSE stream" intuitively means and what the safety property actually guards against.

The defaults are conservative:

- `inactivityTimeoutMs: 120_000` (2 min). Reasoning-heavy models emit tokens regularly when actually thinking; two minutes of pure silence is real stall, not legitimate reasoning. Tune higher for models with extended pure-silence thinking stretches — the `interchange-demo-dispatch` planner agent was observed reasoning for roughly seven minutes between tool calls during early benchmarking, which would require a higher inactivity threshold.
- `totalTimeoutMs: 600_000` (10 min). Matches Anthropic's documented per-call recommendation and fits within typical CI budgets. Backstop for streams that keep emitting forever without terminating.

Both can be overridden per call via `InferenceOptions.inactivityTimeoutMs` and `InferenceOptions.totalTimeoutMs`. Set to a smaller number to fail fast; set to a larger number to accommodate slower model behaviour.

A timeout always classifies as `"timeout"`, never as `"aborted"` — even though the underlying mechanism is an `AbortController` firing. Distinguishing the two at the category level lets directors apply different policies: a caller-initiated abort is the user's decision and should not be retried, while a timeout is an infrastructure failure and may be retried.

## Abort Handling

AbortSignal is threaded through every async boundary: stream parsing, tool execution, retry delays, compaction, and the reactor itself.

When abort fires, every layer produces clean termination: streams emit error events, tool executions return error results, gates clear with reason `shutdown`, and the reactor exits with a terminal event. No resource leaks, no dangling promises.

### Abort Reasons

Interchange has more abort sources than a single-user tool, and the reason determines cleanup behavior:

- **User disconnect** — May or may not mean "stop." A background agent should continue. An interactive session should pause. The director decides.
- **Wallet exhaustion** — Hard stop. No more inference calls or paid tool invocations. Checkpoint state for resumption when funded.
- **Admin kill** — Hard stop. The harness is shutting down. No checkpoint.
- **Session timeout** — The session channel has been idle too long. Checkpoint and suspend.
- **Credential revocation** — The creator revoked a capability. Stop exercising it immediately.

The reactor receives abort as an `abort` event with a reason (`AbortReason`). The reactor does not give the event to the director, and it does not use the reason to choose a cleanup. Every abort ends the running turn `failed` and shuts the reactor down (see Shutdown). Cleanup that depends on the reason, such as a checkpoint and suspend, is planned.

## Token Accounting

Every inference call reports full token breakdown:

- **Input tokens** — Tokens in the request
- **Output tokens** — Tokens generated
- **Cache read tokens** — Tokens served from prompt cache
- **Cache write tokens** — Tokens written to prompt cache
- **Thinking tokens** — Tokens consumed by reasoning

The inference package reports raw counts and emits them as `inference.usage` events. Cost calculation is the wallet system's responsibility — the inference layer does not know token prices.

When a request fails or aborts before returning usage data, the package is to emit estimated counts. This estimation is planned and does not exist today (see Context Window Tracking). The wallet must be able to account for every request, successful or not. Provider billing does not forgive failed requests, and neither should the accounting layer.

Token accounting is per-reactor. With forks (planned; see Forking), each fork is to track its own usage independently (starting from zero), and the parent is to query aggregate usage across itself and its children via the state object.

## Prompt Caching

Prompt caching is a provider-level optimization where identical prefixes of the request (tools, system prompt, message history) are cached and reused across cycles. The inference layer must structure requests to maximize cache hits, because caching dominates the cost profile of multi-turn agent sessions.

### Provider Mechanics

Caching is prefix-based. The provider matches the incoming request against previously cached content from the start of the request forward. The longest matching prefix is served from cache; everything after the first divergence is processed fresh.

The cache hierarchy is strict and ordered: **Tools → System → Messages**. A change at any level invalidates that level and everything downstream. Modifying a tool definition invalidates tools, system, and all messages. Modifying the system prompt invalidates system and messages but preserves the tools cache. Modifying messages invalidates only the message cache.

This hierarchy has a critical implication for tool management: adding or removing a tool mid-session invalidates the entire cache. Dynamic tool sets (tools discovered from remote registries, tools that connect and disconnect during a session) break the prefix every time they change.

**Anthropic.** Explicit cache breakpoints via `cache_control` markers, maximum 4 per request. Minimum cacheable length varies by model (1,024-4,096 tokens). Default TTL is 5 minutes, refreshed on each hit; extended TTL of 1 hour is available at 2x write cost. Cache writes cost 1.25x base input price (5-minute) or 2.0x (1-hour). Cache reads cost 0.1x base input price — a 90% discount.

**OpenAI.** Fully automatic prefix caching, no explicit markers. Minimum 1,024 tokens, cached in 128-token increments. TTL varies by usage pattern and load — generally minutes to an hour of inactivity; consult current documentation for specifics as retention policies have changed over time. Cache reads cost 0.5x base input price — a 50% discount. No surcharge for cache writes.

### Request Structure for Cache Performance

Stable content goes first, variable content goes last. This is a hard constraint — prefix matching cannot skip content.

1. **Tool definitions** — Most stable. Change rarely or never during a session. Place cache breakpoints on the last tool in the array.
2. **System prompt** — Stable for the session duration. Do not inject per-request data (timestamps, mode flags, dynamic context) into the system prompt. Put variable context into messages instead.
3. **Message history** — Grows each cycle. The existing prefix is cached; new messages extend it. Modifications to earlier messages (compaction, collapse, clearing) invalidate the cache from the modification point forward.

The reactor should not inject ephemeral data (pending status, dynamic context) into the system prompt. The context transform chain handles ephemeral injection by modifying the message array, leaving the system prompt cache intact.

### Tool Definition Stability

Tool definitions are part of the cached prefix. Their token cost compounds: a set of 15 tools with moderately complex parameters consumes roughly 5,000-6,000 tokens, sent and cached on every cycle.

For agents with dynamic capabilities (tools from remote registries, extension-provided tools), the mitigation is a stable core with deferred loading: a small, fixed set of always-available tools lives in the tool definition array (stable, always cached). Tools that are not always needed are excluded from the array entirely. When the model needs a deferred tool, it discovers it through a search/discovery tool in the core set, and the discovered tool's definition is injected inline as a tool reference in the message history. The tool prefix stays stable; discovered tools are part of the message stream, not the tool array.

The cost of dynamic tool sets without these mitigations is severe. Each MCP server adds 1,500-12,000 tokens to the tool prefix. Three to four servers can add 10,000-18,000 tokens of overhead per cycle. Every connect/disconnect event invalidates the entire cache.

### Cache-Aware Compaction

Compaction (described in Context Management) replaces older messages with a summary. Because caching is strictly prefix-based, any modification to the message history invalidates the cache from the modification point through the end of the request. Content after the compacted region is rebuilt even if it is unchanged — it now sits at different token offsets. The cost of compaction is not just the summarization inference call — it includes a full cache rebuild of everything from the compaction point forward.

For compaction to be worthwhile, the tokens saved per cycle must recoup the one-time cache rebuild cost within the remaining session. The rebuild cost depends on the tail: everything from the compaction point forward must be re-cached, regardless of whether it changed. At Anthropic's pricing, each re-cached token costs 1.25x base price instead of the 0.1x it would have cost as a cache read — a per-token premium of 1.15x base price for the rebuild cycle.

Consider a conversation at 60,000 tokens where compaction at the midpoint removes 10,000 tokens. The post-compaction conversation is 50,000 tokens. The tail from the compaction point is 25,000 tokens (the second half minus the removed content plus the summary). Rebuild premium: 25,000 tokens at 1.15x base price. Per-cycle savings: 10,000 fewer cached tokens at 0.1x base price = 1,000 base-price-equivalents per cycle. Break-even depends on the ratio of tail size to tokens removed — the larger the tail relative to the savings, the longer until break-even. Compaction near the end of the conversation (small tail) pays back quickly. Compaction near the beginning (large tail) takes many cycles to recoup.

The failure collapse pattern (described in Tool Interaction Patterns) is the favorable case: the failure sequence is typically near the end of the conversation, so the tail is small. The stable prefix before the failure point is preserved; only the collapsed region and whatever follows it are rebuilt.

### Parallel Requests and Cache Sharing

Cache entries are only available after the first response begins. Parallel requests sent simultaneously cannot share a fresh cache — each pays full input price for the shared prefix. Sequential requests benefit from caching because each subsequent request finds the prefix already cached.

This affects the planned fork architecture (see Forking). When the reactor forks, each fork makes independent inference calls. If forks share the same tool definitions and system prompt (typical), the prefix cache is shared automatically — these are content-addressed, not session-addressed. But if two forks send requests concurrently, only one benefits from a cache write by the other.

For cost-sensitive deployments, sequential subagent invocations that share a prefix are cheaper than parallel invocations. The tradeoff is latency vs. cost.

## Thinking and Reasoning

Extended thinking (Anthropic) and reasoning tokens (OpenAI) are supported from day one.

### Configuration

Reasoning is configured per-agent as part of the agent definition. The agent's creator decides the default reasoning posture:

- **Off** — No reasoning tokens. Cheapest, fastest.
- **On** — Reasoning enabled with a token budget.

The budget is a ceiling, not a target. The provider adapter translates the on/off + budget into the provider-specific mechanism (Anthropic's `thinking` parameter, OpenAI's `reasoning_effort`, provider-variant formats for OpenRouter, z.ai, Qwen).

The reactor director can override reasoning configuration per-call if needed (for example, enabling reasoning for a complex planning step and disabling it for simple tool result processing). But the default comes from the agent definition, not from the inference package.

A caller can also pass per-send options (`agent.send(content, { inference })`, which a workflow step's `inference` selector feeds). They belong to the turn the send starts, or to the parked turn it resumes, and apply to every later inference call of that turn only. A resume with no options keeps the options the turn has. They sit beneath the director: a key the director sets wins over the per-send value for that same key.

**Effort.** `InferenceOptions.effort` (`low | medium | high | max`) is a provider-neutral name. No provider accepts every name as a wire value, and the accepted values differ by model, so each adapter maps the name onto what its model accepts. Effort and `thinking.budgetTokens` are two spellings of one intent: an effort with no `thinking` setting turns thinking on, and an explicit `thinking.budgetTokens` wins over the budget an effort maps to.

| Family             | Wire result for a named effort                                                                                                                                                      | Unset effort                                                                                                   |
| ------------------ | ----------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------- |
| Adaptive Anthropic | `output_config.effort` with the name, with or without thinking.                                                                                                                     | `output_config.effort: "high"` when thinking is on (the API default for these models); nothing when it is off. |
| Classic Anthropic  | `thinking.budget_tokens` from the budget table, when thinking is on.                                                                                                                | `budget_tokens: 1024` when thinking is on.                                                                     |
| Gemini 2.5         | `thinkingConfig.thinkingBudget` from the budget table, when thinking is on.                                                                                                         | `thinkingBudget: 1024` when thinking is on.                                                                    |
| Gemini 3           | `thinkingConfig.thinkingLevel` with the name; `max` sends `high`, the top level. Never together with `thinkingBudget`, which Google rejects.                                        | `thinkingBudget: 1024` when thinking is on.                                                                    |
| OpenAI-compatible  | `reasoning_effort` with the name for `low`, `medium`, and `high`. `max` sends the source's `maxEffort` quirk (`xhigh` or `max`), or `high` with a warning when the source has none. | No `reasoning_effort`.                                                                                         |

The budget table is `low` 1024, `medium` 8192, `high` 24576, `max` 24576. The low, medium, and high values follow Google's published mapping for its OpenAI-compatible endpoint; 24576 is the largest budget every Gemini 2.5 model accepts.

The output cap bounds thinking and answer together, and the caller owns the cap. When an effort maps to a budget at or above the cap, the adapter refuses the request before it reaches the provider and names the `maxTokens` to set. A request an adapter refuses to build is a `fatal` error, the same as a provider's 400 for an invalid request: it is not retried and does not fail over to another source. Classic Anthropic always sends a cap (4096 when none is set), so an effort above `low` needs an explicit `maxTokens` there. Gemini sends a cap only when one is set.

The adapter drops an effort, with a warning logged once per process, where the model has no place for it: thinking explicitly off on classic Anthropic or Gemini, the Gemini image models (where thinking, when on, keeps its 1024 budget), and gpt-5.6 Chat Completions with tools, which always send `reasoning_effort: "none"`. Adaptive Anthropic drops `thinking.budgetTokens` the same way. Unset effort leaves every request unchanged.

None of these effort values has a provider capture; the adapter tests pin the request bodies.

**Cache interaction.** Changing the thinking budget between cycles invalidates the message cache. Tool and system prompt caches survive, but all message-level cache entries are rebuilt. If the director toggles reasoning on and off per-call, each toggle pays a cache rebuild cost. For cost-sensitive agents, holding a consistent thinking budget across the session is preferable to dynamic adjustment. If variable reasoning depth is needed, achieve it through prompt engineering (instructing the model to think briefly vs. deeply) rather than through the API parameter, preserving the cache.

### Thinking Content

Thinking content flows through the event stream as `inference.thinking.delta` events. The partial message accumulates thinking blocks alongside text blocks.

Opaque signatures for multi-turn reasoning continuity are preserved per-message and handled by cross-provider transformation (kept for same-model, stripped for cross-model).

Redacted thinking blocks (provider chose not to expose reasoning) stay in the history. `transformMessages` does not strip them. On marshal, the Anthropic adapter sends them verbatim, the OpenAI Chat Completions and OpenAI Responses adapters drop them, and the Google GenAI adapter throws.

## Test Provider

> **Planned / Not Yet Implemented.** No test provider adapter exists. Tests use `@intx/inference-testing` instead: it replaces `fetch` with scripted provider wire bytes on a virtual clock and runs them through the real adapters and the streaming harness. It has no token estimation, gate simulation, or message injection.

The package includes a deterministic test provider that faithfully implements the provider adapter contract without making network calls.

### Capabilities

- **Response queuing** — Static messages or factory functions that receive context and return dynamic responses
- **Streaming simulation** — Variable-size chunking with configurable delays for realistic streaming behavior
- **Session-aware caching** — Tracks per-session context prefixes and reports cache hit/miss token counts
- **Token estimation** — Character-count heuristics matching the fallback estimation used for real errors
- **Abort support** — Respects AbortSignal, produces proper error events
- **Gate simulation** — Can trigger approval/payment/credential gates for testing suspension and resumption
- **Message injection** — Can simulate inbound messages arriving mid-inference for testing reactor message handling and forking
- **Full event protocol** — Emits the complete event sequence identical to real providers

The test provider exercises the same code paths as real providers, including the streaming harness, partial state accumulation, and error classification. Tests that pass against the test provider will pass against real providers, modulo provider-specific parsing edge cases that have their own targeted tests.

## Future Considerations

**Branched forking.** A third fork mode where the new reactor shares the message history with the parent up to the fork point (like a git branch) and both append independently. This would enable exploring alternative approaches while preserving the ability to compare or merge results. It is deferred because the semantics are unresolved: compaction interaction with a shared prefix, merge semantics for divergent conversation branches, and shared mutable state between concurrent reactors all require design work that would delay implementation of the core fork modes. If a concrete use case emerges that cannot be served by independent or child forks, branched forking can be designed with the benefit of production experience.
