import { describe, test, expect } from "bun:test";

import { createSizeCapTransform } from "./size-cap";
import { createHash } from "node:crypto";
import type { ReactorState } from "@intx/types/reactor";
import type { StrategyContext } from "@intx/types/context-strategy";
import type { ToolCall, ToolResult } from "@intx/types/tool-execution";

function emptyState(): ReactorState {
  return {
    turns: [],
    activeForks: [],
    pendingOperations: [],
    activeGates: [],
    tokenUsage: {
      input: 0,
      output: 0,
      cacheRead: 0,
      cacheWrite: 0,
      thinking: 0,
    },
    lastCycleUsage: null,
    lastCycleSource: null,
    sessionId: "test-session",
  };
}

function emptyContext(): StrategyContext {
  return { state: emptyState(), trigger: "test" };
}

function call(id: string, name = "tool"): ToolCall {
  return { id, name, arguments: {} };
}

describe("createSizeCapTransform", () => {
  test("passes a within-cap result through unchanged with a within-cap record", async () => {
    const transform = createSizeCapTransform({ maxChars: 100 });

    const result: ToolResult = { callId: "c1", content: "hello world" };
    const out = await transform.apply(
      { call: call("c1"), result },
      emptyContext(),
    );

    expect(out.output).toBe(result);
    expect(out.record.strategy).toBe("size-cap");
    expect(out.record.reason).toBe("within-cap");
    expect(out.record.decisions["callId"]).toBe("c1");
    expect(out.record.decisions["length"]).toBe(11);
    expect(out.blobs).toBeUndefined();
  });

  test("oversize result returns a blob keyed by its content hash and a truncated marker", async () => {
    const transform = createSizeCapTransform({ maxChars: 10 });

    const full = "x".repeat(50);
    const key = `sha256-${createHash("sha256").update(full).digest("hex")}`;
    const result: ToolResult = { callId: "callABC", content: full };
    const out = await transform.apply(
      { call: call("callABC"), result },
      emptyContext(),
    );

    expect(out.output).not.toBe(result);
    const content = out.output.content;
    if (typeof content !== "string") throw new Error("expected string content");
    expect(content.startsWith("xxxxxxxxxx\n")).toBe(true);
    expect(content).toContain(`tool-output:///${key}`);
    expect(content).toContain("omitted 40 chars");
    expect(out.record.strategy).toBe("size-cap");
    expect(out.record.reason).toBe("exceeded-cap");
    expect(out.record.decisions["callId"]).toBe("callABC");
    expect(out.record.decisions["originalLength"]).toBe(50);
    expect(out.record.decisions["kept"]).toBe(10);
    expect(out.record.decisions["spillKey"]).toBe(key);
    expect(out.record.decisions["spillURI"]).toBe(`tool-output:///${key}`);

    // The blob is returned for the reactor to persist.
    expect(out.blobs).toHaveLength(1);
    expect(out.blobs?.[0]?.key).toBe(key);
    expect(out.blobs?.[0]?.contentType).toBe("text/plain");
    expect(new TextDecoder().decode(out.blobs?.[0]?.bytes)).toBe(full);
  });

  test("one call id with two different outputs gets two spill keys", async () => {
    const transform = createSizeCapTransform({ maxChars: 3 });
    const keyOf = async (content: string) => {
      const out = await transform.apply(
        { call: call("same"), result: { callId: "same", content } },
        emptyContext(),
      );
      return out.blobs?.[0]?.key;
    };
    expect(await keyOf("first output")).not.toBe(await keyOf("second output"));
  });

  test("a multibyte output is keyed by the hash of its UTF-8 bytes", async () => {
    const transform = createSizeCapTransform({ maxChars: 2 });
    const content = "héllo wörld ✓";
    const out = await transform.apply(
      { call: call("c"), result: { callId: "c", content } },
      emptyContext(),
    );
    expect(out.blobs?.[0]?.key).toBe(
      `sha256-${createHash("sha256").update(Buffer.from(content, "utf8")).digest("hex")}`,
    );
  });

  test("two calls with the same output share one spill key", async () => {
    const transform = createSizeCapTransform({ maxChars: 3 });
    const keyOf = async (id: string) => {
      const out = await transform.apply(
        { call: call(id), result: { callId: id, content: "same output" } },
        emptyContext(),
      );
      return out.blobs?.[0]?.key;
    };
    expect(await keyOf("a")).toBe(await keyOf("b"));
  });

  test("structured (non-string) content is JSON-stringified before length check", async () => {
    const transform = createSizeCapTransform({ maxChars: 5 });

    const result: ToolResult = {
      callId: "json-1",
      content: { hello: "world", n: 42 },
    };
    const out = await transform.apply(
      { call: call("json-1"), result },
      emptyContext(),
    );
    expect(out.record.reason).toBe("exceeded-cap");
  });

  test("preserves isError and detail on the transformed output", async () => {
    const transform = createSizeCapTransform({ maxChars: 4 });

    const result: ToolResult = {
      callId: "x1",
      content: "abcdefghij",
      isError: true,
      detail: { stack: "..." },
    };
    const out = await transform.apply(
      { call: call("x1"), result },
      emptyContext(),
    );

    expect(out.output.isError).toBe(true);
    expect(out.output.detail).toEqual({ stack: "..." });
  });

  test("rejects non-positive maxChars at construction time", () => {
    let thrown: Error | undefined;
    try {
      createSizeCapTransform({ maxChars: 0 });
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("positive finite");
  });
});
