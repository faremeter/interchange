import { type } from "arktype";
import type { ToolDefinition } from "./tool-execution";

// ---------------------------------------------------------------------------
// Error Classification (INFERENCE.md § Error Classification)
// ---------------------------------------------------------------------------

/**
 * Classified inference error. The category determines the reactor's default
 * response; the director can override per its policy.
 *
 * (INFERENCE.md § Error Classification)
 */
export const InferenceError = type({
  category: type.enumerated(
    "retryable",
    "context_overflow",
    "credential_failure",
    "quota_exhausted",
    "fatal",
    "aborted",
    "timeout",
    "protocol_mismatch",
  ),
  message: "string",
  "statusCode?": "number",
  "retryAfterMs?": "number",
  "raw?": "unknown",
});
export type InferenceError = typeof InferenceError.infer;

// ---------------------------------------------------------------------------
// Inference Source (INFERENCE.md § Providers)
// ---------------------------------------------------------------------------

/**
 * Model-bound default knobs for an inference source. Per-call
 * `InferenceOptions.X` overrides `defaults.X`; the merge happens once at
 * the top of `runInference` before the adapter sees anything. New fields
 * land here as separately-scoped issues.
 */
export const InferenceSourceDefaults = type({
  "maxTokens?": "number",
  // A bag of provider-native knobs the caller wants merged into the
  // outbound request body (Anthropic's `metadata.user_id`,
  // OpenAI's `user`, Gemini's `safetySettings`, etc.). Adapters that
  // recognize keys translate; unrecognized keys are passed through or
  // dropped per the adapter's documented behavior. The merge into
  // per-call `InferenceOptions.providerOptions` is shallow — a per-
  // call providerOptions object wholesale replaces the source-bound
  // one, it does not deep-merge per key.
  "providerOptions?": "Record<string, unknown>",
});
export type InferenceSourceDefaults = typeof InferenceSourceDefaults.infer;

/**
 * A specific (provider, model) bundle the agent runtime can route to.
 * Carries wire reachability, credentials, the model identity at the
 * provider, and the model-bound default knobs.
 *
 * `id` is the catalog offering's primary key, set by the resolver from the
 * matched offering. It is the routing key used by `AgentConfig.defaultSource`
 * and `Agent.setSource`.
 *
 * Multi-model providers become multiple sources — `model` is part of the
 * identity, not an optional override.
 *
 * `capabilities` is carried for the selection-policy layer (the model
 * selector consumes it). The runtime ignores it; populating the field
 * later is not a wire-format change.
 *
 * `quirks` is the opaque per-deployment bag of provider-specific adapter
 * accommodations. The harness reads it once, at adapter instantiation, and
 * passes it to `AdapterRegistry.resolve` as a sibling of the slim
 * `LastCycleSource` — quirks are deliberately kept off `LastCycleSource`,
 * which rides on every usage event. The field is present-and-populated or
 * absent; it is never `null`. A source row with no quirks stores SQL `NULL`,
 * and the catalog resolver translates that absence into an omitted key here,
 * so downstream code sees `undefined`, never `null`.
 *
 * (INFERENCE.md § Providers)
 */
export const InferenceSource = type({
  id: "string",
  provider: "string",
  baseURL: "string",
  // Reference into the run's credential-material cell. The provider's secret
  // (formerly an inline `apiKey`) is resolved from that cell by `credentialId`
  // at call time, so the source config carries no secret and the child never
  // holds the key inline. The same cell backs binding credentials.
  credentialId: "string",
  model: "string",
  "defaults?": InferenceSourceDefaults,
  "capabilities?": "string[]",
  "quirks?": "Record<string, unknown>",
});
export type InferenceSource = typeof InferenceSource.infer;

/**
 * Replace every field on `active` with the corresponding field from
 * `next`, in place. Optional fields (`defaults`, `capabilities`,
 * `quirks`) are `delete`d from `active` when absent on `next` so the
 * swap is exact — no stale value from a previous rotation can survive.
 *
 * Used by both the agent's source registry and the harness's source
 * hot-swap path to mutate the single shared `InferenceSource` object the
 * reactor reads lazily at the start of each inference call. Putting the
 * field list in one place means the next field added to
 * `InferenceSource` only has to be remembered here.
 */
export function applyInferenceSourceFields(
  active: InferenceSource,
  next: InferenceSource,
): void {
  active.id = next.id;
  active.provider = next.provider;
  active.baseURL = next.baseURL;
  active.credentialId = next.credentialId;
  active.model = next.model;
  if (next.defaults !== undefined) {
    active.defaults = next.defaults;
  } else {
    delete active.defaults;
  }
  if (next.capabilities !== undefined) {
    active.capabilities = next.capabilities;
  } else {
    delete active.capabilities;
  }
  if (next.quirks !== undefined) {
    active.quirks = next.quirks;
  } else {
    delete active.quirks;
  }

  // Compile-time exhaustiveness check. `Required<>` forces optional
  // keys to also be required in the guard — so a future optional field
  // (e.g. `region?: string`) added to `InferenceSource` without being
  // handled above is flagged by TypeScript, not silently dropped.
  const _handled: { readonly [K in keyof Required<InferenceSource>]: true } = {
    id: true,
    provider: true,
    baseURL: true,
    credentialId: true,
    model: true,
    defaults: true,
    capabilities: true,
    quirks: true,
  };
  void _handled;
}

/**
 * Outcome of a `RetryPolicy` consultation. Either abort the call
 * (surface the most recent `inference.error` to the caller), or retry
 * after `delayMs` milliseconds, measured against the harness Scheduler.
 *
 * (INFERENCE.md § Providers › Streaming Harness)
 */
export type RetryDecision =
  | { kind: "abort" }
  | { kind: "retry"; delayMs: number };

/**
 * Context supplied to a `RetryPolicy` each time an attempt produces an
 * `inference.error`.
 *
 * (INFERENCE.md § Providers › Streaming Harness)
 */
export type RetrySituation = {
  /** The classified error the most recent attempt produced. */
  readonly error: InferenceError;
  /**
   * 1-indexed attempt counter. The first failure has `attempt: 1`;
   * the second failure (after one retry) has `attempt: 2`; and so on.
   */
  readonly attempt: number;
  /**
   * Milliseconds since the *first* attempt of this call started,
   * measured via the harness `Scheduler.now()`. The default Scheduler
   * uses `performance.now()` (sub-millisecond resolution), so the
   * value may be fractional; virtual-clock test schedulers report
   * integer virtual time. Both are valid; policies that compare
   * against integer thresholds should `Math.floor` if they need that.
   */
  readonly elapsedMs: number;
};

/**
 * Per-call retry policy. The harness invokes the policy once per
 * `inference.error` an attempt produces, in 1-indexed attempt order.
 * Returning `{ kind: "abort" }` ends the call by surfacing the most
 * recent error to the caller; returning `{ kind: "retry", delayMs }`
 * causes the harness to discard the failed attempt's events, sleep
 * `delayMs` milliseconds against the Scheduler, and re-issue the
 * underlying HTTP request with the identical body. The policy may be
 * async; the harness awaits the returned `Promise<RetryDecision>` if
 * it is a thenable.
 *
 * (INFERENCE.md § Providers › Streaming Harness)
 */
export type RetryPolicy = (
  situation: RetrySituation,
) => RetryDecision | Promise<RetryDecision>;

/**
 * Provider-neutral reasoning effort. No provider accepts every name as a
 * wire value, so each adapter maps the name onto what its model accepts.
 * There is no "off": `thinking.enabled: false` already says that.
 *
 * (INFERENCE.md § Thinking and Reasoning)
 */
export const InferenceEffort = type.enumerated("low", "medium", "high", "max");
export type InferenceEffort = typeof InferenceEffort.infer;

/**
 * The subset of `InferenceOptions` a caller may set for a single send (a
 * workflow step's resolved `inference` selector). Excludes anything that
 * displaces the deployed agent definition (`systemPrompt`, `tools`,
 * `providerOptions`).
 */
export const PerCallInferenceOptions = type({
  "+": "reject",
  "maxTokens?": "number.integer > 0",
  "temperature?": "number >= 0",
  "thinking?": {
    "+": "reject",
    enabled: "boolean",
    "budgetTokens?": "number.integer > 0",
  },
  // Reasoning intent. Effort and `thinking.budgetTokens` are two spellings
  // of one intent; each adapter resolves them to the field its model
  // accepts. When omitted the provider default applies.
  "effort?": InferenceEffort,
});
export type PerCallInferenceOptions = typeof PerCallInferenceOptions.infer;

/**
 * Options for a single inference call. Override the defaults from the agent
 * configuration on a per-call basis.
 *
 * (INFERENCE.md § Providers › Streaming Harness)
 */
export type InferenceOptions = PerCallInferenceOptions & {
  systemPrompt?: string;
  tools?: ToolDefinition[];
  /**
   * Modalities the caller wants the model to emit. Adapters translate
   * to the provider-native shape (Gemini's
   * `generationConfig.responseModalities` accepts `"TEXT"` / `"IMAGE"`
   * uppercase; see `packages/inference-discovery-google-genai/sessions/
   * google-genai/gemini-2.5-flash-image/image-output/exchanges/0/request.json`
   * for the captured shape). Providers that do not expose a modality
   * switch ignore the
   * field. When omitted the provider's default modalities apply.
   */
  responseModalities?: ("text" | "image" | "audio")[];
  /**
   * Structured-output constraint. Asks the model to produce text, free-
   * form JSON, or JSON conforming to a specific schema. Adapters
   * translate to the provider-native wire shape:
   *
   * - **OpenAI** (`response_format`):
   *   - `text` → `{ type: "text" }`
   *   - `json` → `{ type: "json_object" }`
   *   - `json-schema` → `{ type: "json_schema", json_schema: { name, schema, strict } }`
   *   When the model declines in strict mode, the wire emits
   *   `delta.refusal` chunks; the adapter surfaces them as
   *   `inference.refusal.delta` events and a final `RefusalBlock` in
   *   the assistant turn's `content[]`.
   * - **Google GenAI** (`generationConfig`):
   *   - `text` → no constraint (default).
   *   - `json` → `{ responseMimeType: "application/json" }`.
   *   - `json-schema` → `{ responseMimeType: "application/json", responseSchema: <schema> }`.
   *   `name` and `strict` are OpenAI-specific and have no Gemini
   *   counterpart; adapters ignore them. Gemini enforces a subset of
   *   JSON Schema (no `oneOf`, limited `pattern`, no `$ref`, etc.) —
   *   the adapter forwards the schema verbatim and surfaces Gemini's
   *   HTTP error if the subset is violated.
   * - **Anthropic**: no native structured-output API.
   *   - `text` is a no-op (the default).
   *   - `json` and `json-schema` throw at the adapter boundary; there
   *     is no shim that synthesizes a tool to extract structured
   *     output.
   *
   * When omitted the provider's default applies (typically free-form
   * text).
   */
  responseFormat?:
    | { kind: "text" }
    | { kind: "json" }
    | {
        kind: "json-schema";
        name: string;
        schema: unknown;
        strict?: boolean;
      };
  /**
   * A bag of provider-native knobs the adapter merges into the outbound
   * request body. Primary home is `InferenceSourceDefaults.providerOptions`
   * (model-bound); this field exists for per-call overrides through the
   * standard merge precedence at the top of `runInference`. The merge is
   * shallow: a per-call providerOptions object wholesale replaces the
   * source-bound one, it does not deep-merge per key.
   */
  providerOptions?: Record<string, unknown>;
  /**
   * Per-call inactivity timeout in milliseconds. If the harness yields no
   * event (other than `inference.start`) for this many ms, the underlying
   * fetch is aborted and the call ends with `inference.error` of category
   * `"timeout"`. Default 120_000 (2 min). Tune higher for reasoning models
   * that exhibit long silent-thinking stretches between token bursts; tune
   * lower to fail fast. `0` arms the timer to fire on the next tick (a
   * "fail-fast even if the fetch is instant" mode useful in tests).
   */
  inactivityTimeoutMs?: number;
  /**
   * Per-call total wall-clock cap in milliseconds. Starts at fetch.
   * Default 600_000 (10 min). Backstop for streams that keep emitting
   * forever without terminating. Same error category as `inactivityTimeoutMs`.
   * `0` arms the timer to fire on the next tick.
   */
  totalTimeoutMs?: number;
  /**
   * Per-call mechanical retry policy. Consulted once per attempt that
   * ends in `inference.error`; see `RetryPolicy` for the contract. If
   * omitted, a built-in default policy is applied.
   */
  retryPolicy?: RetryPolicy;
};

// ---------------------------------------------------------------------------
// Agent / Harness Configuration (ARCHITECTURE.md § Agent Harness)
// ---------------------------------------------------------------------------

/**
 * What the Hub assembles for a deploy. Of this, only the session id reaches
 * the sidecar, on the `agent.deploy` frame.
 */
export const HarnessConfig = type({
  sessionId: "string",
  agentAddress: "string",
  sources: InferenceSource.array(),
  defaultSource: "string",
});
export type HarnessConfig = typeof HarnessConfig.infer;
