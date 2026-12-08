import { describe, expect, test } from "bun:test";

import {
  frameReaderFromStream,
  ndjsonReaderFromStream,
} from "./stream-readers";

const encoder = new TextEncoder();
const decoder = new TextDecoder();

function streamOf(chunks: Uint8Array[]): {
  stream: ReadableStream<Uint8Array>;
  cancelled: () => boolean;
} {
  let wasCancelled = false;
  const queue = [...chunks];
  const stream = new ReadableStream<Uint8Array>({
    pull(controller) {
      const next = queue.shift();
      if (next === undefined) controller.close();
      else controller.enqueue(next);
    },
    cancel() {
      wasCancelled = true;
    },
  });
  return { stream, cancelled: () => wasCancelled };
}

describe("ndjsonReaderFromStream", () => {
  test("yields each line of the stream, the tail included", async () => {
    const { stream } = streamOf([
      encoder.encode('{"a":1}\r\n{"b"'),
      encoder.encode(':2}\n\n{"c":3}'),
    ]);
    const lines: string[] = [];
    for await (const line of ndjsonReaderFromStream(stream).read()) {
      lines.push(line);
    }
    expect(lines).toEqual(['{"a":1}', '{"b":2}', '{"c":3}']);
  });

  test("leaves the stream open for a later read when the consumer stops early at a chunk boundary", async () => {
    const { stream, cancelled } = streamOf([
      encoder.encode("first\n"),
      encoder.encode("second\n"),
    ]);
    const reader = ndjsonReaderFromStream(stream);
    for await (const line of reader.read()) {
      expect(line).toBe("first");
      break;
    }
    expect(cancelled()).toBe(false);
    expect(stream.locked).toBe(false);
    const rest: string[] = [];
    for await (const line of reader.read()) rest.push(line);
    expect(rest).toEqual(["second"]);
  });
});

describe("frameReaderFromStream", () => {
  test("yields each non-empty chunk as delivered", async () => {
    const { stream } = streamOf([
      encoder.encode("one"),
      new Uint8Array(0),
      encoder.encode("two"),
    ]);
    const chunks: string[] = [];
    for await (const chunk of frameReaderFromStream(stream).read()) {
      chunks.push(decoder.decode(chunk));
    }
    expect(chunks).toEqual(["one", "two"]);
  });

  test("leaves the stream open for the next read when the consumer stops early", async () => {
    const { stream, cancelled } = streamOf([
      encoder.encode("one"),
      encoder.encode("two"),
    ]);
    const reader = frameReaderFromStream(stream);
    for await (const chunk of reader.read()) {
      expect(decoder.decode(chunk)).toBe("one");
      break;
    }
    expect(cancelled()).toBe(false);
    expect(stream.locked).toBe(false);
    const rest: string[] = [];
    for await (const chunk of reader.read()) rest.push(decoder.decode(chunk));
    expect(rest).toEqual(["two"]);
  });
});
