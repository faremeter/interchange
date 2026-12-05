// Shared streaming harness — the 8-step pipeline described in INFERENCE.md.
//
// The harness:
//   1. Opens an HTTP connection with the adapter's built request
//   2. Parses the SSE byte stream into data lines
//   3. Passes each data line to the adapter's response parser
//   4. Accumulates partial message state from parser output
//   5. Emits events on the common event protocol
//   6. Checks AbortSignal between chunks
//   7. On error: classifies, emits inference.error, cleans up
//   8. On completion: emits inference.usage + inference.done
//
// Provider adapters never touch SSE parsing, connection lifecycle, abort
// handling, or event emission. They translate request/response shapes.

import { type } from "arktype";

import type {
  CitationBlock,
  CodeExecutionRequestBlock,
  CodeExecutionResultBlock,
  ConversationTurn,
  ImageBlock,
  LastCycleSource,
  PartialMessage,
  SafetyRatingBlock,
  TokenUsage,
  AssistantTurn,
  ContentBlock,
} from "@intx/types/conversation";
import type {
  InferenceError,
  InferenceOptions,
  InferenceSource,
  RetryDecision,
} from "@intx/types/inference-config";
import type { InferenceEvent } from "@intx/types/inference-events";

import type { CredentialMaterialResolver } from "@intx/types";

import { getLogger } from "@intx/log";

import {
  detectResponseKind,
  type ResponseKind,
} from "@intx/types/content-type";

import type { AdapterRegistry } from "./adapter";
import { parseSSE } from "./sse";
import { injectCredentials } from "./auth";
import {
  classifyHTTPError,
  classifyNetworkError,
  classifyRequestBuildError,
  classifyAbortError,
  classifyStreamError,
  classifyTimeoutError,
  classifyProtocolMismatch,
  ProtocolMismatchError,
} from "./errors";
import { createDefaultRetryPolicy } from "./retry-policy";

const logger = getLogger(["interchange", "inference", "harness"]);

/**
 * Default per-call inactivity timeout (ms). Two minutes is conservative
 * for reasoning-heavy models that emit `inference.thinking.delta` tokens
 * regularly when actually working — sustained silence past this means
 * the provider stream has genuinely stalled, not that the model is
 * thinking. Operators can tune via `InferenceOptions.inactivityTimeoutMs`.
 */
export const DEFAULT_INACTIVITY_TIMEOUT_MS = 120_000;

/**
 * Default per-call total wall-clock cap (ms). Matches Anthropic's
 * documented per-call recommendation and fits within typical CI
 * timeouts. Operators can tune via `InferenceOptions.totalTimeoutMs`.
 */
export const DEFAULT_TOTAL_TIMEOUT_MS = 600_000;

export const HarnessId: unique symbol = Symbol("HarnessId");

/**
 * Runtime dependencies injected into `runInference`. Code-only — not part of
 * any persisted schema. Test harnesses substitute `fetch` (and stamp the
 * `[HarnessId]` tag for per-harness identity) so production `runInference`
 * never reaches `globalThis.fetch`.
 *
 * `fetch` is intentionally typed as a plain function rather than
 * `typeof globalThis.fetch` — the latter is augmented per-runtime (Bun adds
 * `preconnect`; Node and the DOM lib do not) and `runInference` only ever
 * invokes the call signature.
 *
 * The `[HarnessId]` tag is enumerable via `Object.getOwnPropertySymbols`
 * (and `Reflect.ownKeys`, which is the superset). Do not pass `Dependencies`
 * instances through reflective serializers or expose them across trust
 * boundaries. (`JSON.stringify` is safe — it walks string keys only.)
 */
export type Dependencies = {
  readonly fetch: (
    input: string | URL | Request,
    init?: RequestInit,
  ) => Promise<Response>;
  /**
   * Time-based scheduler used by the harness's per-call timeouts (see
   * `InferenceOptions.inactivityTimeoutMs` / `totalTimeoutMs`). Production
   * passes the default wrapper around `setTimeout` / `clearTimeout`; the
   * deterministic test harness injects a scheduler that wraps its virtual
   * clock so timeout tests fire at virtual-time-N without sleeping real
   * wall-clock. Required — every caller must make an explicit choice
   * between the production scheduler and a virtual one. Use
   * `createDefaultScheduler()` for the production default.
   */
  readonly scheduler: Scheduler;
  /**
   * Registry resolving an inference source to its provider adapter.
   * `runSingleAttempt` consults this on every call via `adapters.resolve`,
   * so it is required — the caller makes an explicit choice of provider set.
   * Construct it via `createDependencies(adapters)` (core) or, for the
   * built-in set, `@intx/inference/providers`' `createDefaultDependencies()`.
   */
  readonly adapters: AdapterRegistry;
  readonly [HarnessId]?: symbol;
};

/**
 * Minimal scheduling abstraction. `setTimeout` returns a canceller; the
 * canceller is idempotent (multiple calls are safe). The harness uses
 * this for both the inactivity timer (which is re-armed on every event)
 * and the total wall-clock cap. `now()` is a monotonic time source in
 * the same `delayMs` units `setTimeout` accepts — deltas across two
 * `now()` reads describe elapsed time the same way `setTimeout(...,
 * delta)` would have measured it.
 */
export type Scheduler = {
  setTimeout(callback: () => void, delayMs: number): () => void;
  now(): number;
};

export function createDefaultScheduler(): Scheduler {
  return {
    setTimeout(callback, delayMs) {
      const handle = setTimeout(callback, delayMs);
      return () => {
        clearTimeout(handle);
      };
    },
    // `performance.now()` is monotonic and survives wall-clock
    // adjustments (NTP, daylight-saving) that could otherwise make a
    // long-running interval read as negative against `Date.now()`. The
    // epoch differs from `Date.now()`, but consumers only ever read
    // deltas across two `now()` calls from the same Scheduler instance.
    now() {
      return performance.now();
    },
  };
}

/**
 * Construct runtime dependencies for `runInference` from an explicit adapter
 * registry, binding `fetch` to `globalThis.fetch` and `scheduler` to the
 * production wrapper. The registry is required so the caller makes an explicit
 * choice of provider set; `@intx/inference/providers`' zero-arg
 * `createDefaultDependencies()` is the honest default that supplies the
 * built-in registry.
 *
 * @param adapters - Registry resolving inference sources to provider adapters
 * @returns Fully-populated dependencies
 */
export function createDependencies(adapters: AdapterRegistry): Dependencies {
  return {
    fetch: globalThis.fetch.bind(globalThis),
    scheduler: createDefaultScheduler(),
    adapters,
  };
}

export type InferenceHarnessOptions = {
  turns: ConversationTurn[];
  source: InferenceSource;
  inferenceOptions?: InferenceOptions;
  signal?: AbortSignal;
  // Sequence number allocator — called once per event to get the next seq.
  nextSeq: () => number;
  // Resolves the source's credential secret by `source.credentialId` from the
  // run's credential cell at send time, so the source config carries no inline
  // secret. Read live per attempt, so a failover to a source with a different
  // `credentialId` resolves that source's credential. Optional: a caller whose
  // adapter emits no credential sentinel (a mock harness in a test) needs none;
  // the harness installs a fail-closed default that throws only if a request
  // actually reaches a credential sentinel without a resolver.
  readMaterial?: CredentialMaterialResolver;
  deps: Dependencies;
};

// Fail-closed default resolver, installed when a caller supplies no
// `readMaterial`. It throws only if a request actually reaches a credential
// sentinel, so a sentinel-free mock harness runs without a resolver while a
// real credentialed request surfaces the missing wiring loudly.
const unconfiguredCredentialResolver: CredentialMaterialResolver = (
  credentialId,
) => {
  throw new Error(
    `no credential resolver supplied to the inference harness, but a request needs the secret for credential ${credentialId}`,
  );
};

/**
 * Run one fetch lifecycle and yield its events. Ends on the first
 * `inference.error` or `inference.done`. The outer `runInference`
 * consumes this generator, decides retry vs flush per the configured
 * `RetryPolicy`, and either flushes the buffered events to the caller
 * or discards them and re-enters this generator with the same opts.
 *
 * Not exported — the wrapper is the public entry point; calling this
 * directly would bypass retry handling.
 */
async function* runSingleAttempt(
  opts: InferenceHarnessOptions,
): AsyncIterable<InferenceEvent> {
  const {
    turns,
    source,
    inferenceOptions,
    signal,
    nextSeq,
    readMaterial,
    deps,
  } = opts;
  // Per-call options override source-bound defaults. The merge happens
  // here, once, so the adapter and timeout-resolution paths below all
  // see the effective option set without having to remember the
  // precedence rule.
  const effectiveOptions: InferenceOptions = {
    ...(source.defaults ?? {}),
    ...(inferenceOptions ?? {}),
  };
  const model = source.model;
  // Snapshot the source identity at call start. The harness reads
  // `source.*` lazily across the rest of this function (and the adapter
  // closes over `source` for its parseResponse), so a `setSource`
  // mid-call would otherwise mutate the identity stamped onto the
  // inference.usage and inference.done events for this very call.
  // Capturing into a local LastCycleSource here is the single point
  // that defends against that hot-swap.
  //
  // Scope of the defense: this snapshot protects *identity attribution*
  // — what the director's policy hook and external event consumers see
  // for `lastCycleSource` and `event.data.source`. It does NOT isolate
  // the in-flight HTTP request from the swap: `resolveURL` reads
  // `source.baseURL` live and `injectCredentials` reads `source.apiKey`
  // live (both below). A mid-call `setSource` will route the request to
  // the new endpoint with the new credentials while the resulting
  // inference.done still carries the pre-swap identity. That is
  // consistent with `LastCycleSource` deliberately excluding
  // baseURL/apiKey, but it is worth knowing: the snapshot is
  // identity-only, not a transactional freeze of the entire source.
  const lastCycleSource: LastCycleSource = {
    sourceId: source.id,
    provider: source.provider,
    model,
  };

  // Emit inference.start immediately.
  yield { type: "inference.start", seq: nextSeq(), data: { model } };

  // Mutable partial state — the harness owns this.
  const partial: PartialMessage = { text: "" };
  // Per-index block tracking. The map preserves insertion order (JS
  // Map guarantee, even for integer keys — unlike plain objects).
  // Each entry records one block's running state; final-turn
  // assembly walks the map in arrival order and emits one ContentBlock
  // per entry. The `tool_use` entries are index markers only — the
  // tool-call state machine lives in `openToolCalls` /
  // `completedToolCalls` and is resolved into the final block at
  // assembly time via the marker's `callId`.
  type BlockState =
    | { kind: "text"; text: string; signature?: string }
    | { kind: "thinking"; text: string; signature?: string }
    | { kind: "redacted_thinking"; data: string }
    | { kind: "refusal"; reason: string }
    | { kind: "tool_use"; callId: string; signature?: string }
    | { kind: "image"; image: ImageBlock; signature?: string }
    | {
        kind: "code_execution_request";
        request: CodeExecutionRequestBlock;
        signature?: string;
      }
    | { kind: "code_execution_result"; result: CodeExecutionResultBlock };
  const blockMap = new Map<number, BlockState>();
  // Citations streamed from the provider. Indexed citations attribute
  // to the block at the matching index and interleave into the
  // finalized turn immediately after that block; unindexed citations
  // append at the end of `content[]` per the CitationBlock attribution
  // rule. The two collections capture distinct semantics, not just
  // different keys.
  const citationsByIndex = new Map<number, CitationBlock[]>();
  const unindexedCitations: CitationBlock[] = [];
  // Prompt-level safety signals (no candidate index on the first
  // capture). Appended to the finalized turn after indexed blocks.
  const unindexedSafetyRatings: SafetyRatingBlock[] = [];
  let usageSeen: TokenUsage | null = null;

  // Tool call state: keyed by callId (or index for OpenAI).
  type ToolCallState = {
    callId: string;
    name: string;
    argsBuffer: string;
  };
  const openToolCalls = new Map<string, ToolCallState>();
  // OpenAI uses index-based tracking before we have a real callId.
  const indexToCallId = new Map<string, string>();

  if (signal?.aborted) {
    yield {
      type: "inference.error",
      seq: nextSeq(),
      data: { error: classifyAbortError(), partial: snapshotPartial(partial) },
    };
    return;
  }

  let adapter;
  try {
    adapter = deps.adapters.resolve(lastCycleSource, source.quirks);
  } catch (cause) {
    yield {
      type: "inference.error",
      seq: nextSeq(),
      data: {
        error: {
          category: "fatal",
          message:
            cause instanceof Error
              ? cause.message
              : `Unknown provider: ${lastCycleSource.provider}`,
        },
        partial: snapshotPartial(partial),
      },
    };
    return;
  }

  let builtRequest;
  try {
    builtRequest = adapter.buildRequest(turns, model, effectiveOptions);
  } catch (cause) {
    yield {
      type: "inference.error",
      seq: nextSeq(),
      data: {
        error: classifyRequestBuildError(cause),
        partial: snapshotPartial(partial),
      },
    };
    return;
  }

  // Resolve the full URL and inject credentials.
  const url = resolveURL(builtRequest.url, source.baseURL);
  const headers = injectCredentials(
    builtRequest.headers,
    source,
    readMaterial ?? unconfiguredCredentialResolver,
  );

  // Per-call timeouts. The inactivity timer fires when the harness
  // hasn't yielded an event for `inactivityTimeoutMs`; the total timer
  // is a wall-clock cap from fetch onwards. We own one AbortController,
  // combine its signal with the caller's, and attribute the abort to
  // whichever timer fired by checking `timeoutReason` at the catch site.
  const inactivityTimeoutMs =
    effectiveOptions.inactivityTimeoutMs ?? DEFAULT_INACTIVITY_TIMEOUT_MS;
  const totalTimeoutMs =
    effectiveOptions.totalTimeoutMs ?? DEFAULT_TOTAL_TIMEOUT_MS;
  const scheduler = deps.scheduler;
  const timeoutAbort = new AbortController();
  let timeoutReason: "inactivity" | "total" | null = null;
  let cancelInactivity: (() => void) | null = null;
  // The live response body, when one has been received. Released by the
  // attempt `finally` so no exit path leaves a held-open socket pinned.
  let openBody: ReadableStream<Uint8Array> | null = null;
  const armInactivity = () => {
    cancelInactivity?.();
    cancelInactivity = scheduler.setTimeout(() => {
      timeoutReason = "inactivity";
      timeoutAbort.abort();
    }, inactivityTimeoutMs);
  };
  const cancelTotal = scheduler.setTimeout(() => {
    timeoutReason = "total";
    timeoutAbort.abort();
  }, totalTimeoutMs);
  // Per-timer cancellers are idempotent (the production scheduler's
  // canceller wraps `clearTimeout`, which no-ops on a fired timer; the
  // test scheduler's canceller flips a `cancelled` flag). Callers may
  // invoke `cleanupTimers` exactly once; the `try/finally` around the
  // generator body below is the single owner of that lifecycle.
  const cleanupTimers = (): void => {
    cancelTotal();
    cancelInactivity?.();
    cancelInactivity = null;
  };
  // Combined signal: the production code's existing caller-signal +
  // our timeout controller, so a fetch implementation that respects
  // AbortSignal sees both. `cleanupSignal` removes the abort listeners
  // `combineSignals` installs on the caller signal so a long-lived
  // caller signal (e.g., a session-scoped controller) does not
  // accumulate one un-removed listener per call.
  const { signal: fetchSignal, cleanup: cleanupSignal } = combineSignals(
    signal,
    timeoutAbort.signal,
  );

  try {
    let response: Response;
    try {
      response = await deps.fetch(url, {
        method: "POST",
        headers,
        body: builtRequest.body,
        signal: fetchSignal,
      });
    } catch (cause) {
      if (timeoutReason !== null) {
        const thresholdMs =
          timeoutReason === "inactivity" ? inactivityTimeoutMs : totalTimeoutMs;
        yield {
          type: "inference.error",
          seq: nextSeq(),
          data: {
            error: classifyTimeoutError(timeoutReason, thresholdMs),
            partial: snapshotPartial(partial),
          },
        };
        return;
      }
      if (signal?.aborted) {
        yield {
          type: "inference.error",
          seq: nextSeq(),
          data: {
            error: classifyAbortError(),
            partial: snapshotPartial(partial),
          },
        };
        return;
      }
      yield {
        type: "inference.error",
        seq: nextSeq(),
        data: {
          error: classifyNetworkError(cause),
          partial: snapshotPartial(partial),
        },
      };
      return;
    }

    if (!response.ok) {
      // Read the body as text once and then try to parse it as JSON.
      // Calling `.json()` first and falling back to `.text()` on the
      // same response does not work — per WHATWG fetch the body stream
      // is locked/disturbed by the first read attempt, so the fallback
      // throws `TypeError: body already consumed` and `errorBody` ends
      // up `undefined`. Reading text-then-parsing covers both JSON and
      // plain-text error bodies in a single pass.
      //
      // The read is bound to the combined fetch signal so a hostile
      // server returning a 4xx/5xx with a body that never terminates
      // cannot hang the call past the total-timeout horizon.
      let errorBody: unknown;
      try {
        const text = await awaitWithSignal(response.text(), fetchSignal);
        try {
          errorBody = JSON.parse(text);
        } catch {
          errorBody = text;
        }
      } catch {
        errorBody = undefined;
      }
      const errorMessage =
        extractErrorMessage(errorBody) ?? response.statusText;
      const retryAfterMs = adapter.extractRetryAfterMs?.(response.headers);
      yield {
        type: "inference.error",
        seq: nextSeq(),
        data: {
          error: classifyHTTPError(
            response.status,
            errorMessage,
            errorBody,
            retryAfterMs,
          ),
          partial: snapshotPartial(partial),
        },
      };
      return;
    }

    if (response.body === null) {
      yield {
        type: "inference.error",
        seq: nextSeq(),
        data: {
          error: classifyNetworkError(new Error("Response body is null")),
          partial: snapshotPartial(partial),
        },
      };
      return;
    }
    // Captured as a const so the non-null narrowing from the guard above
    // carries into the SSE branch of the event-source generator below (a
    // bare `response.body` re-widens to nullable across the closure).
    // Also assigned to the outer slot so the attempt `finally` releases
    // the socket on every exit path, including a `parseResponse` throw on
    // a terminal failure envelope while the server holds the connection.
    const responseBody = response.body;
    openBody = responseBody;

    let responseKind: ResponseKind;
    try {
      responseKind = detectResponseKind(response.headers);
    } catch (cause) {
      // A 2xx whose Content-Type is neither SSE nor JSON is a protocol
      // violation, not a transient failure — surface it loudly rather than
      // pushing unknown bytes through the SSE parser to yield an empty turn.
      yield {
        type: "inference.error",
        seq: nextSeq(),
        data: {
          error: classifyProtocolMismatch(
            cause instanceof Error ? cause.message : String(cause),
          ),
          partial: snapshotPartial(partial),
        },
      };
      return;
    }

    // Arm the inactivity timer now that the SSE stream is open. Every
    // event we yield below resets it; sustained silence past
    // `inactivityTimeoutMs` aborts the controller and the loop's catch
    // surfaces the timeout error. A non-streaming JSON body has no
    // inter-event silence to detect, so the timer stays disarmed there and
    // the total-timeout controller alone bounds the buffered read.
    if (responseKind === "sse") {
      armInactivity();
    }

    // The event source: one branch per response kind, both feeding batches
    // of raw adapter events into the shared accumulator below. SSE yields
    // one batch per wire chunk; JSON buffers the whole body and yields a
    // single batch.
    const rawEventBatches = async function* (): AsyncGenerator<
      InferenceEvent[]
    > {
      if (responseKind === "json") {
        const body = await awaitWithSignal(response.text(), fetchSignal);
        yield adapter.parseJSONResponse(body);
        return;
      }
      // The attempt `finally` releases the body only when the loop below
      // stops early — on a semantic terminal chunk or a `parseResponse`
      // throw — while the server holds the connection open. A drained loop
      // clears the slot first, since the server already closed the socket;
      // adapters without the predicate keep their `[DONE]`/close behavior
      // byte-for-byte, and the predicate is never consulted for them.
      let stoppedEarly = false;
      for await (const sseData of parseSSE(responseBody)) {
        // Reset inactivity timer — we just got something from the wire.
        armInactivity();
        yield adapter.parseResponse(sseData);
        if (adapter.isStreamTerminal?.(sseData) === true) {
          // The protocol ended on a semantic terminal event while the
          // server holds the connection open (a Responses
          // `response.completed` with no `[DONE]` or close to follow).
          // The batch above is already queued for the accumulator, so
          // stopping here processes the terminal chunk's events —
          // including usage — through the normal completion path below.
          stoppedEarly = true;
          break;
        }
      }
      if (!stoppedEarly) openBody = null;
    };

    try {
      for await (const rawEvents of rawEventBatches()) {
        if (timeoutReason !== null) {
          // The timeout aborted the stream; bubble up the right error
          // shape rather than letting the abort masquerade as a
          // caller-initiated cancellation.
          const thresholdMs =
            timeoutReason === "inactivity"
              ? inactivityTimeoutMs
              : totalTimeoutMs;
          yield {
            type: "inference.error",
            seq: nextSeq(),
            data: {
              error: classifyTimeoutError(timeoutReason, thresholdMs),
              partial: snapshotPartial(partial),
            },
          };
          return;
        }
        if (signal?.aborted) {
          yield {
            type: "inference.error",
            seq: nextSeq(),
            data: {
              error: classifyAbortError(),
              partial: snapshotPartial(partial),
            },
          };
          return;
        }

        for (const raw of rawEvents) {
          switch (raw.type) {
            case "inference.text.delta": {
              const idx = requireIndex(raw, "text.delta");
              const existing = blockMap.get(idx);
              if (existing === undefined) {
                blockMap.set(idx, { kind: "text", text: raw.data.token });
              } else if (existing.kind === "text") {
                existing.text += raw.data.token;
              } else {
                throw new ProtocolMismatchError(
                  `harness: text.delta at index ${String(idx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              // Running concat of all text deltas — backwards
              // compatible with consumers that treat `partial.text` as
              // "everything the assistant has typed so far," regardless
              // of which content block it came from.
              partial.text += raw.data.token;
              yield {
                type: "inference.text.delta",
                seq: nextSeq(),
                data: {
                  token: raw.data.token,
                  partial: snapshotPartial(partial),
                  index: idx,
                },
              };
              break;
            }

            case "inference.refusal.delta": {
              const idx = requireIndex(raw, "refusal.delta");
              const existing = blockMap.get(idx);
              if (existing === undefined) {
                blockMap.set(idx, { kind: "refusal", reason: raw.data.token });
              } else if (existing.kind === "refusal") {
                existing.reason += raw.data.token;
              } else {
                throw new ProtocolMismatchError(
                  `harness: refusal.delta at index ${String(idx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              // Re-yield with a fresh seq; the partial snapshot does
              // not currently carry a `refusal` field (PartialMessage
              // only knows text and thinking today), so the snapshot
              // here reflects the surrounding text/thinking state.
              // Subscribers needing the running refusal string
              // accumulate tokens from the emitted delta events
              // themselves, or read the finalized turn's RefusalBlock.
              yield {
                type: "inference.refusal.delta",
                seq: nextSeq(),
                data: {
                  token: raw.data.token,
                  partial: snapshotPartial(partial),
                  index: idx,
                },
              };
              break;
            }

            case "inference.thinking.delta": {
              const idx = requireIndex(raw, "thinking.delta");
              const existing = blockMap.get(idx);
              if (existing === undefined) {
                blockMap.set(idx, { kind: "thinking", text: raw.data.token });
              } else if (existing.kind === "thinking") {
                existing.text += raw.data.token;
              } else {
                throw new ProtocolMismatchError(
                  `harness: thinking.delta at index ${String(idx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              // Running concat of all thinking deltas across every
              // thinking block. Under interleaving (thinking@0 "A",
              // text@1 "X", thinking@2 "B"), `partial.thinking` ends
              // up "AB" — backwards compatible with the pre-per-index
              // single-buffer semantics. Consumers needing per-block
              // structure walk the finalized turn's `content[]`.
              const concat = (partial.thinking ?? "") + raw.data.token;
              partial.thinking = concat;
              yield {
                type: "inference.thinking.delta",
                seq: nextSeq(),
                data: {
                  token: raw.data.token,
                  partial: snapshotPartial(partial),
                  index: idx,
                },
              };
              break;
            }

            case "inference.block.signature": {
              const idx = requireIndex(raw, "block.signature");
              const existing = blockMap.get(idx);
              if (existing === undefined) {
                throw new ProtocolMismatchError(
                  `harness: block.signature at index ${String(idx)} has no preceding block at that index`,
                  raw,
                );
              }
              // A signature authenticates the block whose part it rides on.
              // The signable kinds are the ones whose ContentBlock carries a
              // `signature` field; the others (redacted_thinking, refusal,
              // code_execution_result) have no place to hold one.
              if (
                existing.kind !== "thinking" &&
                existing.kind !== "text" &&
                existing.kind !== "tool_use" &&
                existing.kind !== "image" &&
                existing.kind !== "code_execution_request"
              ) {
                throw new ProtocolMismatchError(
                  `harness: block.signature at index ${String(idx)} targets an existing ${existing.kind} block, which does not carry a signature`,
                  raw,
                );
              }
              existing.signature = raw.data.signature;
              yield {
                type: "inference.block.signature",
                seq: nextSeq(),
                data: { signature: raw.data.signature, index: idx },
              };
              break;
            }

            case "inference.citation": {
              const citation = raw.data.citation;
              const citationIndex = raw.data.index;
              if (citationIndex !== undefined) {
                let list = citationsByIndex.get(citationIndex);
                if (list === undefined) {
                  list = [];
                  citationsByIndex.set(citationIndex, list);
                }
                list.push(citation);
              } else {
                unindexedCitations.push(citation);
              }
              yield {
                type: "inference.citation",
                seq: nextSeq(),
                data:
                  citationIndex !== undefined
                    ? { citation, index: citationIndex }
                    : { citation },
              };
              break;
            }

            case "inference.safety_rating": {
              const safetyRating = raw.data.safetyRating;
              unindexedSafetyRatings.push(safetyRating);
              yield {
                type: "inference.safety_rating",
                seq: nextSeq(),
                data: { safetyRating },
              };
              break;
            }

            case "inference.thinking.redacted": {
              const idx = requireIndex(raw, "thinking.redacted");
              const existing = blockMap.get(idx);
              if (existing !== undefined) {
                throw new ProtocolMismatchError(
                  `harness: thinking.redacted at index ${String(idx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              blockMap.set(idx, {
                kind: "redacted_thinking",
                data: raw.data.redactedThinking.data,
              });
              yield {
                type: "inference.thinking.redacted",
                seq: nextSeq(),
                data: {
                  redactedThinking: raw.data.redactedThinking,
                  index: idx,
                },
              };
              break;
            }

            case "inference.tool_call.start": {
              const toolIdx = requireIndex(raw, "tool_call.start");
              const { callId, name } = raw.data;
              openToolCalls.set(callId, { callId, name, argsBuffer: "" });
              // OpenAI-flavoured adapters synthesize a placeholder
              // callId on tool_call.delta events (the real id is only
              // present on the start). Key the resolution map on the
              // start event's `data.index` so the placeholder the
              // delta emits (`String(blockIndex)`) maps back to the
              // real id even when `tcDelta.index` is non-zero or
              // non-contiguous.
              indexToCallId.set(String(toolIdx), callId);
              // Anchor the tool_use position in the per-index map.
              // The map walk in final assembly will resolve the marker
              // via `completedToolCalls` so the tool_use block lands
              // in its wire-arrival position relative to text and
              // thinking blocks. Collisions with another kind at the
              // same index throw, matching the discipline of the
              // text/thinking/redacted_thinking branches above —
              // distinct kinds cannot share an index without losing
              // the per-index ordering guarantee.
              const existingAtIdx = blockMap.get(toolIdx);
              if (existingAtIdx === undefined) {
                blockMap.set(toolIdx, { kind: "tool_use", callId });
              } else if (
                existingAtIdx.kind !== "tool_use" ||
                existingAtIdx.callId !== callId
              ) {
                throw new ProtocolMismatchError(
                  `harness: tool_call.start at index ${String(toolIdx)} collides with existing ${existingAtIdx.kind} block`,
                  raw,
                );
              }
              partial.toolCalls = [
                ...(partial.toolCalls ?? []),
                {
                  id: callId,
                  name,
                  partialArguments: "",
                },
              ];
              yield {
                type: "inference.tool_call.start",
                seq: nextSeq(),
                data: {
                  callId,
                  name,
                  partial: snapshotPartial(partial),
                  index: toolIdx,
                },
              };
              break;
            }

            case "inference.tool_call.delta": {
              const { callId, argumentFragment } = raw.data;

              // Resolve index-based callId to real callId if we have a mapping.
              const resolvedId = indexToCallId.get(callId) ?? callId;
              const tc = openToolCalls.get(resolvedId);
              if (tc !== undefined) {
                tc.argsBuffer += argumentFragment;
                // Update partial.toolCalls entry.
                if (partial.toolCalls !== undefined) {
                  for (const ptc of partial.toolCalls) {
                    if (ptc.id === resolvedId) {
                      ptc.partialArguments = tc.argsBuffer;
                      break;
                    }
                  }
                }
                yield {
                  type: "inference.tool_call.delta",
                  seq: nextSeq(),
                  data: {
                    callId: resolvedId,
                    argumentFragment,
                    partial: snapshotPartial(partial),
                  },
                };
              }
              break;
            }

            case "inference.image_output": {
              const imgIdx = requireIndex(raw, "image_output");
              const existing = blockMap.get(imgIdx);
              if (existing === undefined) {
                blockMap.set(imgIdx, { kind: "image", image: raw.data.image });
              } else {
                // Image blocks are atomic per event (no streaming
                // chunks the way text deltas accumulate). A second
                // image_output event at the same index, or any
                // collision with a different block kind, is a
                // protocol violation -- there is no coalesce branch
                // for image_output by design.
                throw new ProtocolMismatchError(
                  `harness: image_output at index ${String(imgIdx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              // The `partial` snapshot is intentionally not updated:
              // images are not streamed, so there is no
              // "partial-image" concept to surface to snapshot
              // consumers. The atomic event itself is the signal
              // that the image has arrived. The forwarded payload
              // carries the ImageBlock verbatim; elision (for logs)
              // is the consumer's job and is enforced by the
              // existing invariant test against `image_output`.
              yield {
                type: "inference.image_output",
                seq: nextSeq(),
                data: { image: raw.data.image, index: imgIdx },
              };
              break;
            }

            case "inference.code_execution.start": {
              const ceIdx = requireIndex(raw, "code_execution.start");
              const existing = blockMap.get(ceIdx);
              if (existing === undefined) {
                blockMap.set(ceIdx, {
                  kind: "code_execution_request",
                  request: raw.data.request,
                });
              } else {
                // Code-execution request blocks are atomic per
                // event in their current form (Gemini delivers the
                // full `code` in one part); a `delta` may extend
                // the running request below, but the start handler
                // never reuses an existing slot. Collision with a
                // different kind at the same index is a wire bug.
                throw new ProtocolMismatchError(
                  `harness: code_execution.start at index ${String(ceIdx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              yield {
                type: "inference.code_execution.start",
                seq: nextSeq(),
                data: { request: raw.data.request, index: ceIdx },
              };
              break;
            }

            case "inference.code_execution.delta": {
              // Append a code fragment to the running request at
              // the event's index. Gemini does not emit deltas
              // (its `executableCode` is atomic), but the type
              // system commits to the streaming lifecycle
              // (`start -> delta* -> result`), so the handler is
              // wired for providers that do chunk source code. The
              // per-index router resolves the target block via
              // the event's `index`; the `requestId` is then
              // verified against the block's stored id as a
              // consistency check that the routed block matches
              // the back-pointer the delta carries (a mismatch
              // would mean an upstream rerouting bug producing a
              // confidently-wrong concatenation).
              const ceIdx = requireIndex(raw, "code_execution.delta");
              const existing = blockMap.get(ceIdx);
              if (existing === undefined) {
                throw new ProtocolMismatchError(
                  `harness: code_execution.delta at index ${String(ceIdx)} with no preceding code_execution.start`,
                  raw,
                );
              }
              if (existing.kind !== "code_execution_request") {
                throw new ProtocolMismatchError(
                  `harness: code_execution.delta at index ${String(ceIdx)} routed to a ${existing.kind} block`,
                  raw,
                );
              }
              if (existing.request.id !== raw.data.requestId) {
                throw new ProtocolMismatchError(
                  `harness: code_execution.delta requestId ${JSON.stringify(raw.data.requestId)} does not match the block's request id ${JSON.stringify(existing.request.id)} at index ${String(ceIdx)}`,
                  raw,
                );
              }
              existing.request = {
                ...existing.request,
                code: existing.request.code + raw.data.codeFragment,
              };
              yield {
                type: "inference.code_execution.delta",
                seq: nextSeq(),
                data: {
                  requestId: raw.data.requestId,
                  codeFragment: raw.data.codeFragment,
                  index: ceIdx,
                },
              };
              break;
            }

            case "inference.code_execution.result": {
              const ceIdx = requireIndex(raw, "code_execution.result");
              const existing = blockMap.get(ceIdx);
              if (existing === undefined) {
                blockMap.set(ceIdx, {
                  kind: "code_execution_result",
                  result: raw.data.result,
                });
              } else {
                throw new ProtocolMismatchError(
                  `harness: code_execution.result at index ${String(ceIdx)} collides with existing ${existing.kind} block`,
                  raw,
                );
              }
              yield {
                type: "inference.code_execution.result",
                seq: nextSeq(),
                data: { result: raw.data.result, index: ceIdx },
              };
              break;
            }

            case "inference.usage": {
              // Accumulate usage — providers may send multiple usage events
              // (e.g., Anthropic sends one at message_start with input
              // tokens, then one at message_delta with output tokens
              // and input deliberately set to 0 by the parser to mean
              // "no change to input"). Emit the cumulative
              // post-merge total rather than the raw incoming so
              // downstream consumers and invariants see a monotone
              // non-decreasing stream — the raw incoming would
              // observably "decrease" input from a real count back
              // to 0 between the two events even though no decrease
              // occurred in the underlying counter.
              //
              // The source field uses the call-start `lastCycleSource`
              // snapshot rather than `raw.data.source`. The adapter
              // stamps source on its own emit because the InferenceEvent
              // type requires the field at every producer site, but the
              // harness owns identity attribution for downstream
              // consumers: the harness's snapshot is the single source
              // of truth, the adapter's stamp is type-system overhead
              // that gets replaced here. Both descriptors are equal by
              // construction (the registry passes the same snapshot to
              // the adapter factory), so the override is redundant for
              // correctness; it exists so a future provider that
              // synthesizes its own descriptor cannot drift from the
              // call-start identity the rest of the harness commits to.
              usageSeen = mergeUsage(usageSeen, raw.data.usage);
              yield {
                type: "inference.usage",
                seq: nextSeq(),
                data: { usage: usageSeen, source: lastCycleSource },
              };
              break;
            }

            // inference.done and inference.error from adapters are unexpected —
            // the harness emits those itself. Ignore them.
            default:
              break;
          }
        }
      }
    } catch (cause) {
      if (timeoutReason !== null) {
        const thresholdMs =
          timeoutReason === "inactivity" ? inactivityTimeoutMs : totalTimeoutMs;
        yield {
          type: "inference.error",
          seq: nextSeq(),
          data: {
            error: classifyTimeoutError(timeoutReason, thresholdMs),
            partial: snapshotPartial(partial),
          },
        };
        return;
      }
      if (signal?.aborted) {
        yield {
          type: "inference.error",
          seq: nextSeq(),
          data: {
            error: classifyAbortError(),
            partial: snapshotPartial(partial),
          },
        };
        return;
      }
      yield {
        type: "inference.error",
        seq: nextSeq(),
        data: {
          error: classifyStreamError(cause),
          partial: snapshotPartial(partial),
        },
      };
      return;
    }

    // Finalize any open tool calls that never received an explicit end event.
    const completedToolCalls: ContentBlock[] = [];
    for (const tc of openToolCalls.values()) {
      let parsedArgs: Record<string, unknown>;
      try {
        const raw = tc.argsBuffer.trim() === "" ? "{}" : tc.argsBuffer;
        const parsed = JSON.parse(raw);
        const validated = ParsedToolArgs(parsed);
        parsedArgs = validated instanceof type.errors ? {} : validated;
      } catch {
        parsedArgs = { _raw: tc.argsBuffer };
      }

      completedToolCalls.push({
        type: "tool_call",
        id: tc.callId,
        name: tc.name,
        arguments: parsedArgs,
      });

      yield {
        type: "inference.tool_call.end",
        seq: nextSeq(),
        data: {
          callId: tc.callId,
          name: tc.name,
          arguments: parsedArgs,
          partial: snapshotPartial(partial),
        },
      };
    }

    const finalUsage: TokenUsage = usageSeen ?? {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      thinking: 0,
    };

    // Emit inference.usage before inference.done per the protocol spec.
    if (usageSeen === null) {
      yield {
        type: "inference.usage",
        seq: nextSeq(),
        data: { usage: finalUsage, source: lastCycleSource },
      };
    }

    // Build the final assistant message by walking the per-index map
    // in insertion order. JS `Map` preserves insertion order for all
    // keys (including integers — distinct from plain object behaviour),
    // so iteration here reproduces the wire-arrival order of content
    // blocks regardless of the numeric values. Tool-call markers are
    // resolved to the finalized ContentBlock from the completedToolCalls
    // array via the marker's callId.
    const completedToolCallsByCallId = new Map<string, ContentBlock>();
    for (const tc of completedToolCalls) {
      if (tc.type === "tool_call") {
        completedToolCallsByCallId.set(tc.id, tc);
      }
    }
    const contentBlocks: ContentBlock[] = [];
    // Emit a content block and immediately append (and consume) any
    // citations registered at that block's index. Centralizing the
    // per-emission interleave step here means each arm of the walk
    // below just calls `emit(block, idx)`; a new block kind can't
    // forget the interleave step. Consumed indices are deleted from
    // `citationsByIndex` so the post-walk check below can detect any
    // citation whose index pointed at a block that never emitted
    // (orphan reference or block filtered out during finalization)
    // and surface it loudly rather than silently dropping the
    // citation from `content[]`.
    const emit = (block: ContentBlock, idx: number) => {
      contentBlocks.push(block);
      const atIdx = citationsByIndex.get(idx);
      if (atIdx !== undefined) {
        contentBlocks.push(...atIdx);
        citationsByIndex.delete(idx);
      }
    };
    for (const [idx, entry] of blockMap.entries()) {
      if (entry.kind === "text") {
        // Emit even with empty text if a signature was captured, so a
        // signature riding on an otherwise-empty text carrier still
        // round-trips (mirrors the thinking-block rule below).
        if (entry.text.length === 0 && entry.signature === undefined) {
          continue;
        }
        emit(
          {
            type: "text",
            text: entry.text,
            ...(entry.signature !== undefined
              ? { signature: entry.signature }
              : {}),
          },
          idx,
        );
        continue;
      }
      if (entry.kind === "thinking") {
        // Emit thinking blocks even when text is empty if a signature
        // was captured — Anthropic's redacted-adjacent flow can
        // produce a thinking block whose visible text is empty but
        // whose signature must round-trip on follow-up turns.
        if (entry.text.length === 0 && entry.signature === undefined) {
          continue;
        }
        emit(
          {
            type: "thinking",
            thinking: entry.text,
            ...(entry.signature !== undefined
              ? { signature: entry.signature }
              : {}),
          },
          idx,
        );
        continue;
      }
      if (entry.kind === "redacted_thinking") {
        emit({ type: "redacted_thinking", data: entry.data }, idx);
        continue;
      }
      if (entry.kind === "refusal") {
        // Empty-reason refusals were filtered at the adapter's wire
        // boundary (the OpenAI parser skips delta.refusal chunks with
        // length 0), so an entry that reaches the final walk with an
        // empty reason indicates either a synthetic capture or a
        // future adapter without that guard. Skip rather than emit a
        // RefusalBlock with reason: "" which would fail the type's
        // documented "human-readable text the model emitted" contract.
        if (entry.reason.length === 0) continue;
        emit({ type: "refusal", reason: entry.reason }, idx);
        continue;
      }
      if (entry.kind === "tool_use") {
        const finalized = completedToolCallsByCallId.get(entry.callId);
        if (finalized === undefined) {
          // Every tool_use marker is added in the
          // inference.tool_call.start handler at the same time the
          // entry is inserted into openToolCalls. The finalize loop
          // above turns every openToolCalls entry into a
          // completedToolCalls entry. So a marker whose callId is
          // missing from completedToolCallsByCallId here would mean
          // the start-time bookkeeping diverged from the finalize-
          // time bookkeeping — surface it loudly rather than dropping
          // the tool call from the final turn.
          throw new ProtocolMismatchError(
            `harness: tool_use marker at callId ${entry.callId} has no matching completed tool call`,
            entry,
          );
        }
        if (finalized.type !== "tool_call") {
          throw new ProtocolMismatchError(
            `harness: tool_use marker at callId ${entry.callId} resolved to a ${finalized.type} block, not a tool_call`,
            entry,
          );
        }
        emit(
          entry.signature !== undefined
            ? { ...finalized, signature: entry.signature }
            : finalized,
          idx,
        );
        continue;
      }
      if (entry.kind === "image") {
        // Image blocks land here when an adapter delivered an
        // `inference.image_output` event at this index. The
        // ImageBlock is stored complete on the entry (images are
        // atomic, not streamed), so the final-walk emits it
        // verbatim. Citation interleave applies the same way as
        // any other block kind.
        emit(
          entry.signature !== undefined
            ? { ...entry.image, signature: entry.signature }
            : entry.image,
          idx,
        );
        continue;
      }
      if (entry.kind === "code_execution_request") {
        // The request block carries whatever code accumulated
        // across `code_execution.start` plus any subsequent
        // `code_execution.delta` events at this index. Gemini's
        // current wire delivers all of it atomically on `start`;
        // streaming providers would extend `request.code` via the
        // delta handler before this walk runs.
        emit(
          entry.signature !== undefined
            ? { ...entry.request, signature: entry.signature }
            : entry.request,
          idx,
        );
        continue;
      }
      if (entry.kind === "code_execution_result") {
        emit(entry.result, idx);
        continue;
      }
      entry satisfies never;
    }
    if (citationsByIndex.size > 0) {
      // A citation whose `index` pointed at a block that never made
      // it into `content[]` would otherwise be silently dropped. The
      // cases that get here in practice are upstream bugs: an adapter
      // emitted a citation indexed at a block that doesn't exist, or
      // at a block that the finalize walk filtered out (empty text,
      // empty thinking with no signature). Surface the bookkeeping
      // mismatch loudly rather than papering over it.
      const orphanIndices = Array.from(citationsByIndex.keys()).sort(
        (a, b) => a - b,
      );
      throw new ProtocolMismatchError(
        `harness: ${String(citationsByIndex.size)} citation index/indices have no matching emitted block in the final turn: ${orphanIndices.join(", ")}`,
        { orphanIndices },
      );
    }
    contentBlocks.push(...unindexedCitations);
    contentBlocks.push(...unindexedSafetyRatings);

    const finalTurn: AssistantTurn = {
      role: "assistant",
      content: contentBlocks,
      model,
      timestamp: Date.now(),
    };

    const pacingDelayMs = adapter.extractPacingDelayMs?.(response.headers);

    yield {
      type: "inference.done",
      seq: nextSeq(),
      data: {
        turn: finalTurn,
        usage: finalUsage,
        source: lastCycleSource,
        ...(pacingDelayMs !== undefined && pacingDelayMs > 0
          ? { pacingDelayMs }
          : {}),
      },
    };
  } finally {
    // Single owner of the timer + signal-listener lifecycle. Runs on
    // every exit including normal completion, early `return`, thrown
    // errors, and consumer abandonment via `for await` `break`
    // (which invokes the generator's `return()` and triggers the
    // finally). Both cleanups are idempotent.
    cleanupTimers();
    cleanupSignal();
    // Release a held-open socket: a terminal chunk can arrive while the
    // server keeps the connection open, and a `parseResponse` throw exits
    // before the stream is drained. The slot is already clear when the
    // stream drained naturally, so this only fires on early exits.
    // Cancel is idempotent and safe on an already-cancelled body.
    await openBody?.cancel().catch(() => undefined);
    openBody = null;
  }
}

/**
 * Run a single inference call with mechanical retry. Wraps
 * `runSingleAttempt` and consults the configured `RetryPolicy` (or the
 * default from `createDefaultRetryPolicy`) on every `inference.error`.
 *
 * Events from each attempt are buffered until the attempt terminates;
 * the wrapper only flushes them to the caller once it knows whether
 * the attempt resolved (`inference.done` or a policy-approved abort)
 * or whether the attempt's events should be discarded in favour of a
 * retry. The buffer-and-flush model is what guarantees the caller
 * sees a single clean event stream — exactly one `inference.start`,
 * no orphaned partial deltas, no leaked `inference.error`s from
 * attempts the policy chose to retry. The cost is that no events
 * reach the caller until the wrapper knows the attempt's terminal
 * shape, even on a successful first attempt. That trade-off is the
 * deliberate consequence of making "one clean stream" a hard contract
 * rather than a best-effort one. Consumers that need token-by-token
 * partials must pin a custom non-buffering wrapper — no streaming-
 * partials emission API exists today.
 *
 * The buffer is per-call and bounded by the size of one attempt's
 * event stream — no cross-call accumulation.
 *
 * Caller-visible seqs stay contiguous across retries. Each attempt
 * runs against a private seq allocator; on flush the wrapper
 * re-stamps the buffered events with seqs from the caller's
 * `nextSeq`, so a retry that discards an attempt does not leave a
 * gap in the consumer's seq stream.
 *
 * Between attempts the wrapper emits one `inference.retry` event with
 * the failed attempt's number, the policy-chosen `delayMs`, and the
 * classified error that triggered the retry. The `setTimeout` await
 * is driven by `deps.scheduler`, so virtual-clock test harnesses
 * advance retry delays without sleeping real wall-clock. The
 * caller-supplied `signal` short-circuits the retry delay: aborting
 * the signal mid-delay wakes the await immediately and the next
 * `runSingleAttempt` invocation surfaces `inference.error` of
 * category `aborted` from its entry-time signal check, which the
 * default policy aborts on.
 *
 * Policy-failure handling: if the policy throws synchronously or its
 * returned Promise rejects, the wrapper treats the failure as
 * `{ kind: "abort" }` and surfaces the *original* `inference.error`
 * to the caller. The policy's own exception is logged at `warn` so
 * operators can see when a custom policy is failing under load, and
 * dropped — the inference error is what the caller needs to act on,
 * not the bug in the policy callback.
 *
 * Synchronous throws from `runSingleAttempt` (`ProtocolMismatchError`
 * raised by the streaming parse or the finalization walk, etc.)
 * propagate out of `runInference`. The current attempt's buffered
 * events are discarded along with the throw — those represent
 * protocol bugs the policy mechanism is not equipped to absorb, and
 * the caller's `for await` rejects so the failure surfaces rather
 * than being silently buffered.
 */
export async function* runInference(
  opts: InferenceHarnessOptions,
): AsyncIterable<InferenceEvent> {
  // Crash-loudly guards. The wrapper and the attempts it drives access
  // `deps.fetch` and `deps.adapters` (per `runSingleAttempt` invocation)
  // and `deps.scheduler` (read here for the monotonic time source) before
  // any event yields. A malformed `deps` from a JS caller would otherwise
  // surface as a confusing `Cannot read properties of undefined`. The
  // wrapper is the single public entrypoint to the harness; this is the
  // right layer to own the `deps` shape check.
  if (typeof opts.deps?.fetch !== "function") {
    throw new Error(
      `runInference: deps.fetch must be a function (got ${typeof opts.deps?.fetch}); pass createDefaultDependencies() or a test harness Dependencies object`,
    );
  }
  if (typeof opts.deps.scheduler?.now !== "function") {
    const schedulerType = typeof opts.deps.scheduler;
    const detail =
      schedulerType === "object"
        ? "scheduler is missing the now() method"
        : `got ${schedulerType}`;
    throw new Error(
      `runInference: deps.scheduler must implement now() (${detail}); pass createDefaultDependencies() or a test harness Dependencies object`,
    );
  }
  if (typeof opts.deps.adapters?.resolve !== "function") {
    const adaptersType = typeof opts.deps.adapters;
    const detail =
      adaptersType === "object"
        ? "adapters is missing the resolve() method"
        : `got ${adaptersType}`;
    throw new Error(
      `runInference: deps.adapters must implement resolve() (${detail}); pass createDependencies(adapters), createDefaultDependencies(), or a test harness Dependencies object`,
    );
  }
  const policy =
    opts.inferenceOptions?.retryPolicy ?? createDefaultRetryPolicy();
  // The guards above proved `opts.deps.scheduler` is well-formed; the
  // rest of the wrapper reads it directly without the `?.` ceremony.
  const scheduler = opts.deps.scheduler;
  const startedAtMs = scheduler.now();
  const signal = opts.signal;

  for (let attempt = 1; ; attempt++) {
    const buffered: InferenceEvent[] = [];
    let terminalError: InferenceError | undefined;

    // Per-attempt private allocator. `runSingleAttempt` allocates a
    // seq for every event it yields; if the attempt is discarded on
    // retry, any caller-visible seq it had consumed would leave a
    // gap in the consumer's stream — indistinguishable from the
    // "missed events during brief disconnection" the seq stream is
    // documented to expose. Allocate from a private counter here and
    // re-stamp the buffer with caller-visible seqs at flush time.
    let attemptSeq = 0;
    const attemptOpts: InferenceHarnessOptions = {
      ...opts,
      nextSeq: () => attemptSeq++,
    };
    for await (const event of runSingleAttempt(attemptOpts)) {
      buffered.push(event);
      if (event.type === "inference.error") {
        terminalError = event.data.error;
        break;
      }
      if (event.type === "inference.done") {
        break;
      }
    }

    if (terminalError === undefined) {
      // Successful attempt. Re-stamp the buffer with caller-visible
      // seqs (the private allocator's values are discarded) and
      // flush in order.
      for (const event of buffered) yield { ...event, seq: opts.nextSeq() };
      return;
    }

    // Consult the policy. Sync throws and Promise rejections both
    // resolve to an abort decision; the original inference.error
    // surfaces to the caller, not the policy's exception. The
    // exception is logged at warn so a custom policy that
    // misbehaves under load is not invisible — swallowing the
    // failure silently would hide the bug from operators.
    let decision: RetryDecision;
    try {
      decision = await Promise.resolve(
        policy({
          error: terminalError,
          attempt,
          elapsedMs: scheduler.now() - startedAtMs,
        }),
      );
    } catch (cause) {
      logger.warn`Retry policy threw at attempt ${String(attempt)}; treating as abort. error=${cause instanceof Error ? cause.message : String(cause)}`;
      decision = { kind: "abort" };
    }

    if (decision.kind === "abort") {
      // Flush the buffer (including the terminal inference.error)
      // with re-stamped caller-visible seqs and return. No
      // `inference.retry` event is emitted on the abort path.
      for (const event of buffered) yield { ...event, seq: opts.nextSeq() };
      return;
    }

    // Retry: discard the failed attempt's events, emit a single
    // inference.retry, await the delay, and re-enter the loop.
    yield {
      type: "inference.retry",
      seq: opts.nextSeq(),
      data: {
        attempt,
        delayMs: decision.delayMs,
        previousError: terminalError,
      },
    };

    const retryDelayMs = decision.delayMs;
    // Wire the caller-supplied signal into the delay so an abort
    // during the wait short-circuits to the next attempt within a
    // single virtual tick rather than blocking until the full
    // `retryDelayMs` elapses. A 60-second `retryAfterMs` on a quota
    // error would otherwise pin the wrapper for the full minute
    // before honouring cancellation. The shape is the standard one
    // for racing a scheduled timeout against an abort listener: a
    // single `settled` flag plus a `settle()` helper that cancels
    // whichever side did not fire and removes the listener so the
    // caller signal does not accumulate one stale entry per call.
    await new Promise<void>((resolve) => {
      let settled = false;
      const settle = (): void => {
        if (settled) return;
        settled = true;
        cancelTimer();
        if (signal !== undefined) {
          signal.removeEventListener("abort", onAbort);
        }
        resolve();
      };
      const onAbort = (): void => {
        settle();
      };
      const cancelTimer = scheduler.setTimeout(() => {
        settle();
      }, retryDelayMs);
      if (signal !== undefined) {
        if (signal.aborted) {
          settle();
        } else {
          signal.addEventListener("abort", onAbort, { once: true });
        }
      }
    });
  }
}

/**
 * Combine an optional caller-supplied `AbortSignal` with the harness's
 * internal timeout-driven controller into a single signal the fetch
 * implementation can observe. Returns the internal controller's signal
 * alone if no caller signal exists; otherwise wires both so that either
 * one firing aborts the combined signal.
 *
 * Returns a bundle containing the signal AND an explicit cleanup
 * function. `{ once: true }` on the abort listeners only auto-removes
 * after firing, so on the happy path (no abort) the listeners would
 * accumulate against a long-lived caller signal — one un-removed
 * listener per `runInference` call. The caller MUST invoke
 * `cleanup()` exactly once when the call's interest in the signal
 * ends (whether by completion, error, or abandonment); the harness
 * does this from its `try/finally` block. `cleanup()` is idempotent.
 */
type CombinedSignal = {
  readonly signal: AbortSignal;
  readonly cleanup: () => void;
};

function combineSignals(
  caller: AbortSignal | undefined,
  internal: AbortSignal,
): CombinedSignal {
  if (caller === undefined) {
    const noopCleanup = (): void => {
      /* no listener was attached */
    };
    return { signal: internal, cleanup: noopCleanup };
  }
  const composite = new AbortController();
  const onCallerAbort = (): void => {
    composite.abort(caller.reason);
  };
  const onInternalAbort = (): void => {
    composite.abort(internal.reason);
  };
  let cleanedUp = false;
  const cleanup = (): void => {
    if (cleanedUp) return;
    cleanedUp = true;
    caller.removeEventListener("abort", onCallerAbort);
    internal.removeEventListener("abort", onInternalAbort);
  };
  if (caller.aborted) {
    composite.abort(caller.reason);
  } else {
    caller.addEventListener("abort", onCallerAbort, { once: true });
  }
  if (internal.aborted) {
    composite.abort(internal.reason);
  } else {
    internal.addEventListener("abort", onInternalAbort, { once: true });
  }
  return { signal: composite.signal, cleanup };
}

/**
 * Await `promise` but reject early if `signal` aborts in the meantime.
 * Used for non-streaming reads of the error response body so a hostile
 * server cannot hang the call by returning a 4xx/5xx with a body that
 * never terminates. The signal's listener is always removed before
 * settlement so this helper does not itself leak listeners.
 */
async function awaitWithSignal<T>(
  promise: Promise<T>,
  signal: AbortSignal,
): Promise<T> {
  if (signal.aborted) {
    throw new DOMException("aborted", "AbortError");
  }
  return new Promise<T>((resolve, reject) => {
    const onAbort = (): void => {
      reject(new DOMException("aborted", "AbortError"));
    };
    signal.addEventListener("abort", onAbort, { once: true });
    promise.then(
      (value) => {
        signal.removeEventListener("abort", onAbort);
        resolve(value);
      },
      (err: unknown) => {
        signal.removeEventListener("abort", onAbort);
        reject(err instanceof Error ? err : new Error(String(err)));
      },
    );
  });
}

function snapshotPartial(partial: PartialMessage): PartialMessage {
  return {
    text: partial.text,
    ...(partial.thinking !== undefined ? { thinking: partial.thinking } : {}),
    ...(partial.toolCalls !== undefined
      ? {
          toolCalls: partial.toolCalls.map((tc) => ({
            id: tc.id,
            name: tc.name,
            partialArguments: tc.partialArguments,
          })),
        }
      : {}),
  };
}

// The harness's per-index routing is load-bearing on every delta
// carrying an `index`. Provider adapters synthesize a default at the
// adapter boundary if their wire shape doesn't carry one (e.g.
// OpenAI Chat Completions emits `index: 0` explicitly on text and
// thinking deltas because Chat Completions ships a single content
// block per kind per response). A delta arriving at the harness
// without an index is a wiring bug at the adapter, not data the
// harness should silently route to block 0 — surfacing it as a
// ProtocolMismatchError is the load-bearing alternative to corrupt
// state.
function requireIndex(
  event: {
    type: string;
    data: { index?: number };
  },
  variant: string,
): number {
  const index = event.data.index;
  if (index === undefined) {
    throw new ProtocolMismatchError(
      `harness received ${event.type} (${variant}) without an index; ` +
        `provider adapters must synthesize an index at the boundary even ` +
        `when the wire shape doesn't carry one`,
      event,
    );
  }
  return index;
}

function mergeUsage(
  existing: TokenUsage | null,
  incoming: TokenUsage,
): TokenUsage {
  if (existing === null) return incoming;
  return {
    input: existing.input + incoming.input,
    output: existing.output + incoming.output,
    cacheRead: existing.cacheRead + incoming.cacheRead,
    cacheWrite: existing.cacheWrite + incoming.cacheWrite,
    thinking: existing.thinking + incoming.thinking,
  };
}

function resolveURL(path: string, baseURL: string): string {
  if (path.startsWith("http://") || path.startsWith("https://")) {
    return path;
  }
  const base = baseURL.endsWith("/") ? baseURL.slice(0, -1) : baseURL;
  return base + path;
}

const ParsedToolArgs = type("Record<string, unknown>");

const ErrorBody = type({ error: { message: "string" } });
const DirectMessageBody = type({ message: "string" });

/**
 * Upper bound on the length of a plain-text error body that gets
 * promoted to `InferenceError.message`. Bodies longer than this are
 * truncated with a marker pointing operators at `error.raw`, which
 * always retains the untruncated body. Structured JSON envelopes are
 * not subject to this cap — their `message` fields are server-curated
 * and concise in practice.
 *
 * 500 characters covers a multi-line stack trace or a paragraph of
 * diagnostic text without blowing up the default director's
 * user-facing reply (which concatenates the message into a chat-style
 * string) or the timeline part stored by the hub event collector.
 */
const MAX_PLAIN_TEXT_MESSAGE_CHARS = 500;

function truncatePlainTextMessage(text: string): string {
  if (text.length <= MAX_PLAIN_TEXT_MESSAGE_CHARS) return text;
  return `${text.slice(0, MAX_PLAIN_TEXT_MESSAGE_CHARS)}… (truncated; full body in error.raw)`;
}

function extractErrorMessage(body: unknown): string | null {
  // Anthropic/OpenAI: { error: { message: "..." } }
  const errorBody = ErrorBody(body);
  if (!(errorBody instanceof type.errors)) {
    return errorBody.error.message;
  }

  // Direct message field as fallback.
  const directBody = DirectMessageBody(body);
  if (!(directBody instanceof type.errors)) {
    return directBody.message;
  }

  // Plain-text error bodies (HTML error pages, raw exception strings,
  // load-balancer diagnostics). The body reaches us via the
  // text-then-parse path in the `!response.ok` branch: when
  // JSON.parse failed, the raw string is stored as errorBody.
  // Surfacing it here means the operator-visible message contains
  // the server's actual diagnostic rather than just `statusText`.
  // `error.raw` always holds the untruncated body for audit-time
  // inspection.
  if (typeof body === "string" && body.length > 0) {
    return truncatePlainTextMessage(body);
  }

  return null;
}
