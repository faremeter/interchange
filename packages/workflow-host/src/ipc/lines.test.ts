import { describe, expect, test } from "bun:test";

import { splitLines, type SplitLine } from "./lines";

const encoder = new TextEncoder();

async function* chunksOf(
  ...chunks: (Uint8Array | string)[]
): AsyncGenerator<Uint8Array | string> {
  for (const chunk of chunks) {
    yield chunk;
  }
}

async function collect(
  chunks: AsyncIterable<Uint8Array | string>,
): Promise<SplitLine[]> {
  const out: SplitLine[] = [];
  for await (const line of splitLines(chunks)) out.push(line);
  return out;
}

describe("splitLines", () => {
  test("joins a line split across chunks and splits lines that share a chunk", async () => {
    expect(
      await collect(
        chunksOf(encoder.encode('{"a":'), encoder.encode('1}\n{"b":2}\n{"c"')),
      ),
    ).toEqual([
      { line: '{"a":1}', terminated: true },
      { line: '{"b":2}', terminated: true },
      { line: '{"c"', terminated: false },
    ]);
  });

  test("joins a multi-byte character split across chunks", async () => {
    const bytes = encoder.encode("é\n");
    expect(await collect(chunksOf(bytes.slice(0, 1), bytes.slice(1)))).toEqual([
      { line: "é", terminated: true },
    ]);
  });

  test("strips CR from a terminated line and skips empty terminated lines", async () => {
    expect(await collect(chunksOf("a\r\n\n\r\nb\n"))).toEqual([
      { line: "a", terminated: true },
      { line: "b", terminated: true },
    ]);
  });

  test("yields a non-empty tail unchanged, CR included", async () => {
    expect(await collect(chunksOf("a\n\r"))).toEqual([
      { line: "a", terminated: true },
      { line: "\r", terminated: false },
    ]);
  });

  test("yields nothing for an empty stream", async () => {
    expect(await collect(chunksOf())).toEqual([]);
  });

  test("keeps an incomplete multi-byte character at end of stream", async () => {
    const tail = await collect(
      chunksOf(encoder.encode("a\n"), encoder.encode("é").slice(0, 1)),
    );
    expect(tail).toEqual([
      { line: "a", terminated: true },
      { line: "�", terminated: false },
    ]);
  });

  test("accepts string chunks", async () => {
    expect(await collect(chunksOf("x\ny", "z\n"))).toEqual([
      { line: "x", terminated: true },
      { line: "yz", terminated: true },
    ]);
  });

  test("closes the source when the consumer stops early", async () => {
    let closed = false;
    async function* source(): AsyncGenerator<string> {
      try {
        yield "a\nb\n";
        yield "c\n";
      } finally {
        closed = true;
      }
    }
    for await (const { line } of splitLines(source())) {
      expect(line).toBe("a");
      break;
    }
    expect(closed).toBe(true);
  });
});
