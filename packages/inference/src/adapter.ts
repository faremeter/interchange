import type {
  ConversationTurn,
  LastCycleSource,
} from "@intx/types/conversation";
import type { InferenceEvent } from "@intx/types/inference-events";
import type { InferenceOptions } from "@intx/types/inference-config";

// The request shape the harness passes to fetch.
export type BuiltRequest = {
  url: string;
  headers: Record<string, string>;
  body: string;
};

// A request builder takes the internal message format and produces a
// provider-specific HTTP request. Pure function — no state, no side effects.
export type RequestBuilder = (
  messages: ConversationTurn[],
  model: string,
  options: InferenceOptions,
) => BuiltRequest;

// A response parser converts one SSE data payload string into zero or more
// internal inference events. May close over per-request state (e.g., for
// correlating content block indices with tool call IDs). Each adapter
// instance is created per inference call, so state does not leak across
// requests.
//
// The parser may return an empty array for events it doesn't care about
// (e.g., Anthropic's ping events). It MAY throw `ProtocolMismatchError`
// when the upstream chunk violates the provider's protocol (malformed
// JSON, schema validation failure, out-of-order events); the harness's
// stream-error catch converts that into an `inference.error` with
// category `"protocol_mismatch"` via `classifyStreamError`. No other
// throw type is permitted, and adapter-returned `inference.error` or
// `inference.done` events are silently dropped — the harness owns
// emission of those terminal types and the only path through which
// adapter-detected failures can surface is `ProtocolMismatchError`.
export type ResponseParser = (sseData: string) => InferenceEvent[];

// A JSON response parser converts a complete non-streaming response body (a
// single `application/json` document) into the same internal inference events
// the streaming `ResponseParser` produces. It exists for providers that answer
// with a buffered JSON body instead of an SSE stream.
//
// It returns the SAME `InferenceEvent` vocabulary as `parseResponse` —
// text/thinking/refusal deltas, tool_call.*, usage, citation, safety_rating,
// image_output, code_execution.* — re-expressing the whole response in the
// harness's delta/marker protocol (e.g. the entire assistant text as a single
// text.delta). It is not a new "whole message" event shape: the harness runs
// the returned events through the same accumulator as the SSE path, and that
// switch silently drops event types it does not model, so an invented event
// shape yields a silently-empty turn.
//
// Every delta event MUST carry an `index` — the harness's `requireIndex`
// throws otherwise, exactly as on the SSE path — and the parser synthesizes
// indices the same way its SSE sibling does. It MUST emit `inference.usage`
// from the body's usage object, or the harness synthesizes zero token counts.
// Like `ResponseParser` it MAY throw only `ProtocolMismatchError`; no other
// throw type is permitted.
export type JSONResponseParser = (body: string) => InferenceEvent[];

// An adapter pairs a request builder with a response parser. Registration
// is a map keyed by provider identifier — no class hierarchy required.

// Extracts a retry delay from provider-specific response headers on a 429.
// Returns milliseconds to wait, or undefined if no retry info is available.
export type RetryAfterExtractor = (headers: Headers) => number | undefined;

// Extracts a pacing delay from response headers on ANY response (including
// success). Checks remaining rate limit capacity and returns how long to
// wait before the next request, or undefined if no pacing is needed.
export type PacingExtractor = (headers: Headers) => number | undefined;

// Reports whether one SSE data payload is the stream's semantic terminal
// event. Streams whose protocol ends on `[DONE]` or a socket close leave
// this absent and behave exactly as before; a present predicate lets the
// harness stop after a terminal chunk (e.g. a Responses
// `response.completed`) even when the server holds the connection open.
// The predicate sees only raw payload strings and never throws for
// malformed input — a payload that fails to parse reports "not terminal"
// and defers to `parseResponse` as the single error site.
export type StreamTerminalPredicate = (sseData: string) => boolean;

export type ProviderAdapter = {
  buildRequest: RequestBuilder;
  parseResponse: ResponseParser;
  parseJSONResponse: JSONResponseParser;
  extractRetryAfterMs?: RetryAfterExtractor;
  extractPacingDelayMs?: PacingExtractor;
  isStreamTerminal?: StreamTerminalPredicate;
};

// Builds a fresh adapter for one inference call. Invoked per call so the
// returned adapter's per-request parser state never leaks across calls.
//
// `quirks` is an opaque per-source bag of provider-specific accommodations,
// passed as a sibling of `source` rather than a field on it: `source` is the
// slim `LastCycleSource` descriptor that rides on every usage event, whereas
// quirks are deployment configuration supplied at instantiation. The bag is
// opaque to everything above the factory; interpreting and validating it is
// the factory's own responsibility. It is optional: an absent bag means the
// adapter's default behavior, so callers that have no quirks omit it.
export type AdapterFactory = (
  source: LastCycleSource,
  quirks?: unknown,
) => ProviderAdapter;

// Resolves an inference source to a provider adapter. Membership is keyed by
// the source's `provider` identifier; resolution mints a fresh adapter so the
// per-instance stateful parser is isolated per call and per failover attempt.
export type AdapterRegistry = {
  has(provider: string): boolean;
  resolve(source: LastCycleSource, quirks?: unknown): ProviderAdapter;
};

/**
 * Builds an adapter registry from a map of provider identifier to adapter
 * factory. The registry closes over a private copy of the map, so callers
 * cannot mutate the set after construction. The copy is a `Map`, whose
 * lookups never consult `Object.prototype`, so an untrusted provider string
 * (e.g. `"toString"`) cannot reach an inherited member and be invoked as a
 * factory — it resolves to the loud `Unknown inference provider` error.
 *
 * `resolve` invokes the matching factory fresh on every call and never
 * memoizes the adapter instance. That per-call freshness is load-bearing:
 * the response parser holds per-request state, so a cached adapter would
 * leak that state across inference calls and across failover attempts.
 *
 * @param factories - Map of provider identifier to adapter factory
 * @returns A registry exposing membership and per-call resolution
 */
export function createAdapterRegistry(
  factories: Readonly<Record<string, AdapterFactory>>,
): AdapterRegistry {
  const byProvider = new Map<string, AdapterFactory>(Object.entries(factories));

  return {
    has(provider: string): boolean {
      return byProvider.has(provider);
    },
    resolve(source: LastCycleSource, quirks?: unknown): ProviderAdapter {
      const factory = byProvider.get(source.provider);
      if (factory === undefined) {
        throw new Error(`Unknown inference provider: ${source.provider}`);
      }
      return factory(source, quirks);
    },
  };
}
