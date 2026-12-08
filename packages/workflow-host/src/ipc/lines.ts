// Newline framing for the byte streams between the supervisor and its
// children. A chunk boundary is not a line boundary: the kernel can
// coalesce several writes into one chunk or split one write across
// chunks, so the splitter buffers until each `\n` arrives.
//
// This module imports nothing, so the workflow child can load it without
// reaching the rest of the IPC layer.

export type SplitLine = {
  readonly line: string;
  /**
   * False only for the text left after the last `\n` at end of stream.
   * Each caller decides what an unterminated tail means: the control
   * channel takes it as a line, the event channel takes it as a
   * truncated frame.
   */
  readonly terminated: boolean;
};

/**
 * Split a stream of chunks into lines. A terminated line loses one
 * trailing `\r` and is skipped when it is then empty. The unterminated
 * tail is yielded as is, when it is not empty. The decoder is flushed at
 * end of stream, so an incomplete multi-byte character reaches the tail
 * instead of disappearing.
 */
export async function* splitLines(
  chunks: AsyncIterable<Uint8Array | string>,
): AsyncGenerator<SplitLine, void, void> {
  const decoder = new TextDecoder("utf-8");
  let pending = "";
  for await (const chunk of chunks) {
    pending +=
      typeof chunk === "string"
        ? chunk
        : decoder.decode(chunk, { stream: true });
    let nl = pending.indexOf("\n");
    while (nl >= 0) {
      const line = pending.slice(0, nl).replace(/\r$/, "");
      pending = pending.slice(nl + 1);
      if (line.length > 0) yield { line, terminated: true };
      nl = pending.indexOf("\n");
    }
  }
  pending += decoder.decode();
  if (pending.length > 0) yield { line: pending, terminated: false };
}
