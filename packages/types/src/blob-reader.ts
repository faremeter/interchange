// ---------------------------------------------------------------------------
// Blob Reader (INFERENCE.md § Tool Result Lifecycle)
// ---------------------------------------------------------------------------

import { sha256Hex } from "./hex";

/**
 * Read-only capability for resolving `tool-output:///{key}` URIs to the
 * underlying blob bytes. A `ToolResultTransform` that spills oversized tool
 * output returns the blob for the reactor to write via `ContextStore.writeBlob`
 * and a pointer of the form `tool-output:///{key}`; the read tool reaches the
 * spill by calling `BlobReader.read(uri)`.
 *
 * The URI scheme is deliberately rigid:
 *
 * - Scheme: `tool-output`
 * - Authority: empty (the `///` makes pathname carry the key)
 * - Path: `/{key}` — preserves case
 * - Query and fragment: rejected
 *
 * Any deviation (different scheme, missing or non-empty hostname, extra path
 * segments, search string, or fragment) throws. Missing blobs throw.
 * `BlobReader` never accepts a filesystem path; the reader has no direct view
 * of the context store's working tree.
 */
export interface BlobReader {
  /**
   * Resolve `uri` to the underlying blob bytes. Throws if the URI is not a
   * well-formed `tool-output:///{key}` reference or if no blob exists for
   * the extracted key.
   */
  read(uri: string): Promise<Uint8Array>;
}

/** Source for blob bytes used by `createBlobReader`. */
export interface BlobSource {
  readBlob(key: string, signal?: AbortSignal): Promise<Uint8Array>;
}

/**
 * The key a tool output spill is stored under: `sha256-` and the hex SHA-256
 * of its bytes. Two calls with the same output share one spill, and writing a
 * spill again with the same bytes changes nothing.
 */
export async function toolOutputKey(bytes: Uint8Array): Promise<string> {
  return `sha256-${await sha256Hex(bytes)}`;
}

/**
 * Parse a `tool-output:///{key}` URI and return the key. Throws on any
 * deviation from the documented shape: wrong scheme, non-empty authority,
 * missing or extra path components, search string, or fragment. The key's
 * shape belongs to the store that resolves it, so a tool call id key also
 * parses.
 *
 * The two-slash form `tool-output://abc` is rejected because the URL parser
 * lowercases the hostname, which silently corrupts a key with uppercase
 * letters. The three-slash form puts the key in `pathname`, where case is
 * preserved.
 */
export function parseToolOutputURI(uri: string): string {
  let parsed: URL;
  try {
    parsed = new URL(uri);
  } catch (cause) {
    throw new Error(`invalid tool-output URI: ${uri}`, { cause });
  }
  if (parsed.protocol !== "tool-output:") {
    throw new Error(
      `invalid tool-output URI scheme: expected "tool-output:", got "${parsed.protocol}"`,
    );
  }
  if (parsed.hostname !== "") {
    throw new Error(
      `invalid tool-output URI: authority must be empty (use the form tool-output:///{key}), got "${parsed.hostname}"`,
    );
  }
  if (parsed.search !== "") {
    throw new Error(
      `invalid tool-output URI: query string is not allowed, got "${parsed.search}"`,
    );
  }
  if (parsed.hash !== "") {
    throw new Error(
      `invalid tool-output URI: fragment is not allowed, got "${parsed.hash}"`,
    );
  }
  const path = parsed.pathname;
  if (!path.startsWith("/")) {
    throw new Error(`invalid tool-output URI: empty path: ${uri}`);
  }
  const key = path.slice(1);
  if (key === "") {
    throw new Error(`invalid tool-output URI: missing key: ${uri}`);
  }
  if (key.includes("/")) {
    throw new Error(
      `invalid tool-output URI: path must contain a single key segment, got "${key}"`,
    );
  }
  return key;
}

/**
 * Construct a `BlobReader` that resolves `tool-output:///{key}` URIs by
 * delegating to `source.readBlob(key)`. The most common source is a
 * `ContextStore` (Phase 2 added `readBlob` to that interface), but any object
 * implementing `BlobSource` works — this keeps tests trivial.
 *
 * URI parsing is performed in this layer; the source only ever sees the
 * extracted key. Missing blobs surface as whatever error the source
 * raises (`ContextStore.readBlob` already throws for unknown keys).
 */
export function createBlobReader(source: BlobSource): BlobReader {
  return {
    async read(uri: string): Promise<Uint8Array> {
      const key = parseToolOutputURI(uri);
      return source.readBlob(key);
    },
  };
}
