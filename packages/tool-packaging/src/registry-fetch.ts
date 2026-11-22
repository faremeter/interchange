// Registry HTTP helpers for closure materialization: deriving a default
// tarball path and reading a response body under a byte cap.

import { ClosureMaterializationError } from "./materialization-internal";
import { discardBody } from "./registry-http";

/**
 * The path of npm's canonical tarball under a registry,
 * `{name}/-/{basename}-{version}.tgz`, which a registry request joins onto
 * the registry URL.
 */
export function defaultTarballPath(name: string, version: string): string {
  const basename = name.startsWith("@") ? name.split("/")[1] : name;
  if (basename === undefined) {
    throw new Error(`internal: cannot derive tarball basename for ${name}`);
  }
  return `/${name}/-/${basename}-${version}.tgz`;
}

/**
 * Read an HTTP-registry tarball response into a Uint8Array while enforcing
 * `maxBytes`. Two guards:
 *
 *   1. If the upstream sent a `Content-Length` header, parse it (digit-
 *      only, per RFC 9110 §8.6) and reject up front when the declared
 *      length exceeds the cap. A header that fails the digit shape is
 *      also rejected so a header like `1e9` cannot read as 1e9 against
 *      `Number()` while a digit-only cap check would pass.
 *   2. Stream the body chunk-by-chunk, tallying byte length, and abort
 *      the read when the running total crosses the cap. This catches
 *      the missing-or-lying header case.
 *
 * The body is read chunk by chunk rather than buffered up front
 * (`arrayBuffer()`), so the byte guard holds while it streams.
 *
 * An optional `signal` adds a time guard: when it aborts (the caller's
 * fetch deadline), the in-flight read is cancelled and the call rejects,
 * so a registry that streams the body slowly or stalls mid-stream cannot
 * outlast the deadline while staying under the byte cap.
 *
 * A cap or a timeout rejects as `registry.fetch.failed`, so the apply layer
 * routes it the same as any other registry-side fetch defect; any other
 * failed read is rethrown as it is, for the caller to classify.
 *
 * Exported for direct unit testing.
 */
export async function readResponseWithLimit(
  res: Response,
  maxBytes: number,
  ctx: {
    readonly registry: string;
    readonly name: string;
    readonly version: string;
  },
  signal?: AbortSignal,
): Promise<Uint8Array> {
  const declaredLengthRaw = res.headers.get("content-length");
  if (declaredLengthRaw !== null) {
    if (!/^\d+$/.test(declaredLengthRaw)) {
      await discardBody(res);
      throw new ClosureMaterializationError({
        category: "registry.fetch.failed",
        message: `registry "${ctx.registry}" returned non-digit Content-Length ${JSON.stringify(declaredLengthRaw)} for ${ctx.name}@${ctx.version}`,
      });
    }
    const declaredLength = Number(declaredLengthRaw);
    if (!Number.isFinite(declaredLength) || declaredLength > maxBytes) {
      await discardBody(res);
      throw new ClosureMaterializationError({
        category: "registry.fetch.failed",
        message: `tarball for ${ctx.name}@${ctx.version} declares Content-Length ${declaredLengthRaw} which exceeds the ${String(maxBytes)}-byte cap`,
      });
    }
  }

  const timeoutError = (): ClosureMaterializationError =>
    new ClosureMaterializationError({
      category: "registry.fetch.failed",
      message: `tarball read for ${ctx.name}@${ctx.version} exceeded the registry fetch timeout`,
    });
  const capOverflowError = (): ClosureMaterializationError =>
    new ClosureMaterializationError({
      category: "registry.fetch.failed",
      message: `tarball for ${ctx.name}@${ctx.version} streamed past the ${String(maxBytes)}-byte cap`,
    });

  const body = res.body;
  if (body === null) {
    // No body and the upstream returned 2xx: treat as a zero-byte
    // tarball. The cache and tar-extract layers will reject the
    // resulting bytes as non-tar content, but the fetch itself didn't
    // fail — keep this path simple rather than over-rejecting.
    return new Uint8Array(0);
  }

  const chunks: Uint8Array[] = [];
  let total = 0;

  const reader = body.getReader();
  // Cancelling the reader settles any pending read() as done, so the
  // post-read check below surfaces the timeout even when the underlying
  // body stream does not itself observe the abort signal. The cancel can
  // itself reject, as Bun's does for a body that stalled after its
  // headers; the timeout is what the caller reports.
  let timedOut = false;
  const onAbort = () => {
    timedOut = true;
    reader.cancel().catch(() => undefined);
  };
  signal?.addEventListener("abort", onAbort, { once: true });
  if (signal?.aborted === true) onAbort();
  try {
    for (;;) {
      let read: Awaited<ReturnType<typeof reader.read>>;
      try {
        read = await reader.read();
      } catch (cause) {
        // A read the deadline's cancel cut short can reject rather than
        // end; the deadline is still why it stopped.
        if (timedOut) throw timeoutError();
        throw cause;
      }
      const { value, done } = read;
      if (timedOut) throw timeoutError();
      if (done) break;
      if (value === undefined) continue;
      total += value.byteLength;
      if (total > maxBytes) {
        // Stop reading; we already have enough evidence the upstream
        // is over the cap. The reader.cancel() call requests
        // cancellation upstream; the runtime decides whether to drop
        // the in-flight TCP frames or just unsubscribe our reader.
        await reader.cancel().catch(() => undefined);
        throw capOverflowError();
      }
      chunks.push(value);
    }
  } finally {
    signal?.removeEventListener("abort", onAbort);
    reader.releaseLock();
  }

  const out = new Uint8Array(total);
  let offset = 0;
  for (const chunk of chunks) {
    out.set(chunk, offset);
    offset += chunk.byteLength;
  }
  return out;
}
