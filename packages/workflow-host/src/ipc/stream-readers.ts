// Portable adapters from a child's web-stream pipes to the readers a
// `SubprocessHandle` carries. A host's spawner turns its process pipes
// into `ReadableStream`s and passes them here.
//
// Both adapters read without cancelling: when the consumer stops early,
// the reader lock is released and the pipe stays open.

import type { NdjsonReader } from "./control-sender";
import type { FrameReader } from "./event-channel";
import { splitLines } from "./lines";

/**
 * The supervisor's control-channel reader over the child's stdout. Yields
 * one line per frame. An unterminated tail at end of stream is yielded
 * too; the control-channel parser rejects it if it is not a whole frame.
 * Each `read()` keeps its own line buffer, so a consumer that stops early
 * drops the rest of the chunk it was reading; a later `read()` starts at
 * the next chunk.
 */
export function ndjsonReaderFromStream(
  stream: ReadableStream<Uint8Array>,
): NdjsonReader {
  return {
    async *read(): AsyncIterableIterator<string> {
      for await (const { line } of splitLines(
        stream.values({ preventCancel: true }),
      )) {
        yield line;
      }
    },
  };
}

/**
 * The supervisor's event-channel reader over the parent end of the
 * event-channel pipe. Yields each non-empty chunk as the kernel delivers
 * it; the event-channel receiver does the framing.
 */
export function frameReaderFromStream(
  stream: ReadableStream<Uint8Array>,
): FrameReader {
  return {
    async *read(): AsyncIterableIterator<Uint8Array> {
      for await (const chunk of stream.values({ preventCancel: true })) {
        if (chunk.byteLength > 0) yield chunk;
      }
    },
  };
}
