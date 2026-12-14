import { describe, test, expect, beforeEach } from "bun:test";
import { inferenceTurn, turnPart } from "@intx/db/schema";
import { createReactor, type ReactorEmittedEvent } from "@intx/inference";
import { createDefaultDependencies } from "@intx/inference/providers";
import { createInboundMessage } from "@intx/mime";
import type { InferenceEvent } from "@intx/types/inference-events";
import { waitUntil } from "@intx/types/testing";

import {
  createEventCollector,
  type EventCollector,
  type TurnFinalized,
  type TurnUsage,
} from "./event-collector";
import { createEventCollectorRegistry } from "./event-collector-registry";
import { emptyStore, testSource } from "./event-collector.test-helpers";

// ---------------------------------------------------------------------------
// Test helpers: fake DB that records insert/update calls
// ---------------------------------------------------------------------------

type InsertCall = {
  table: "inference_turn" | "turn_part";
  values: Record<string, unknown>;
};

type UpdateCall = {
  table: "inference_turn" | "turn_part";
  set: Record<string, unknown>;
};

function createFakeDB() {
  const inserts: InsertCall[] = [];
  const updates: UpdateCall[] = [];

  function tableName(table: unknown): "inference_turn" | "turn_part" {
    if (table === inferenceTurn) return "inference_turn";
    if (table === turnPart) return "turn_part";
    throw new Error(`Unexpected table: ${String(table)}`);
  }

  const db = {
    insert(table: unknown) {
      const name = tableName(table);
      return {
        values(vals: Record<string, unknown>) {
          inserts.push({ table: name, values: vals });
          return Promise.resolve();
        },
      };
    },
    update(table: unknown) {
      const name = tableName(table);
      return {
        set(vals: Record<string, unknown>) {
          return {
            where(_condition: unknown) {
              updates.push({ table: name, set: vals });
              return Promise.resolve();
            },
          };
        },
      };
    },
  };

  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- fake DB satisfies the shape required by event-collector at runtime
  return { db: db as never, inserts, updates };
}

function event(type: string, seq: number, data: unknown): InferenceEvent {
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test helper: type string is the correct discriminant, validated by the test setup
  return { type, seq, data } as InferenceEvent;
}

function at<T>(arr: T[], index: number): T {
  const item = arr[index];
  if (item === undefined) {
    throw new Error(`Expected element at index ${index}`);
  }
  return item;
}

// ---------------------------------------------------------------------------
// Tests
// ---------------------------------------------------------------------------

describe("EventCollector", () => {
  let fakeDB: ReturnType<typeof createFakeDB>;
  let collector: EventCollector;

  beforeEach(() => {
    fakeDB = createFakeDB();
    collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });
  });

  test("inference.start creates an inference_turn row and step-start part", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));

    const turns = fakeDB.inserts.filter((i) => i.table === "inference_turn");
    expect(turns).toHaveLength(1);
    const insert = at(turns, 0);
    expect(insert.values.model).toBe("gpt-4");
    expect(insert.values.status).toBe("running");
    expect(insert.values.sessionId).toBe("ses_test");
    expect(insert.values.tenantId).toBe("tnt_test");
    expect(insert.values.startedAt).toBeInstanceOf(Date);

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    expect(parts).toHaveLength(1);
    expect(at(parts, 0).values.type).toBe("step-start");
    expect(at(parts, 0).values.metadata).toEqual({ model: "gpt-4" });
  });

  test("reactor.start alone does not create a turn", async () => {
    await collector.onEvent(event("reactor.start", 1, {}));

    expect(fakeDB.inserts).toHaveLength(0);
  });

  test("inference.done inserts text, reasoning, and tool-call parts", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            { type: "text", text: "Hello world" },
            { type: "thinking", thinking: "Let me think..." },
            {
              type: "tool_call",
              id: "call_1",
              name: "search",
              arguments: { query: "test" },
            },
          ],
          model: "gpt-4",
        },
        usage: { input: 10, output: 20 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    // step-start + text + reasoning + tool_call + step-finish = 5 parts
    expect(parts).toHaveLength(5);

    expect(at(parts, 0).values.type).toBe("step-start");

    expect(at(parts, 1).values.type).toBe("text");
    expect(at(parts, 1).values.content).toBe("Hello world");

    expect(at(parts, 2).values.type).toBe("reasoning");
    expect(at(parts, 2).values.content).toBe("Let me think...");

    expect(at(parts, 3).values.type).toBe("tool");
    expect(at(parts, 3).values.metadata).toEqual({
      kind: "call",
      callId: "call_1",
      name: "search",
      arguments: { query: "test" },
    });

    expect(at(parts, 4).values.type).toBe("step-finish");
  });

  test("refusal content blocks insert a refusal part carrying the reason", async () => {
    // RefusalBlock landed in the ContentBlock union as part of the
    // structured-outputs work; the collector's switch must handle
    // it explicitly or the refusal text silently disappears from
    // session persistence. Pin a dedicated `refusal` part kind so
    // session readers can distinguish a policy decline from
    // ordinary assistant text or an HTTP error.
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            { type: "text", text: "Let me see..." },
            { type: "refusal", reason: "I cannot help with that." },
          ],
          model: "gpt-4",
          timestamp: 1234,
        },
        usage: { input: 10, output: 20 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    // step-start + text + refusal + step-finish = 4 parts
    expect(parts).toHaveLength(4);
    expect(at(parts, 1).values.type).toBe("text");
    expect(at(parts, 1).values.content).toBe("Let me see...");
    expect(at(parts, 2).values.type).toBe("refusal");
    expect(at(parts, 2).values.content).toBe("I cannot help with that.");
  });

  test("safety_rating content blocks insert a safety_rating part carrying the reason", async () => {
    // SafetyRatingBlock lands as prompt-level structured safety
    // (Gemini promptFeedback.blockReason). The collector must persist
    // it explicitly or a blocked turn looks empty in the audit trail.
    await collector.onEvent(
      event("inference.start", 1, { model: "gemini-2.5-flash" }),
    );
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            { type: "safety_rating", blockReason: "PROHIBITED_CONTENT" },
          ],
          model: "gemini-2.5-flash",
          timestamp: 1234,
        },
        usage: { input: 18, output: 0 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    expect(parts).toHaveLength(3);
    expect(at(parts, 1).values.type).toBe("safety_rating");
    expect(at(parts, 1).values.content).toBe("PROHIBITED_CONTENT");
  });

  test("media content blocks insert a file part keyed by source kind", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            {
              type: "image",
              source: {
                kind: "base64",
                mimeType: "image/png",
                data: "aGVsbG8=",
              },
            },
            {
              type: "image",
              source: {
                kind: "file-reference",
                mimeType: "application/pdf",
                reference: "file_abc123",
              },
            },
            {
              type: "audio",
              source: {
                kind: "base64",
                mimeType: "audio/wav",
                data: "UklGRg==",
              },
            },
            {
              type: "video",
              source: {
                kind: "file-reference",
                mimeType: "video/mp4",
                reference: "file_video",
              },
            },
            {
              type: "document",
              source: {
                kind: "file-reference",
                mimeType: "application/pdf",
                reference: "file_report",
              },
            },
            {
              type: "image",
              source: {
                kind: "url",
                mimeType: "image/jpeg",
                url: "https://example.com/photo.jpg",
              },
            },
          ],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    // step-start + 6 media parts + step-finish = 8 parts
    expect(parts).toHaveLength(8);

    expect(at(parts, 1).values.type).toBe("file");
    expect(at(parts, 1).values.metadata).toEqual({
      kind: "base64",
      mimeType: "image/png",
      dataLength: 8,
    });

    expect(at(parts, 2).values.type).toBe("file");
    expect(at(parts, 2).values.metadata).toEqual({
      kind: "file-reference",
      mimeType: "application/pdf",
      reference: "file_abc123",
    });

    expect(at(parts, 3).values.type).toBe("file");
    expect(at(parts, 3).values.metadata).toEqual({
      kind: "base64",
      mimeType: "audio/wav",
      dataLength: 8,
    });

    expect(at(parts, 4).values.type).toBe("file");
    expect(at(parts, 4).values.metadata).toEqual({
      kind: "file-reference",
      mimeType: "video/mp4",
      reference: "file_video",
    });

    expect(at(parts, 5).values.type).toBe("file");
    expect(at(parts, 5).values.metadata).toEqual({
      kind: "file-reference",
      mimeType: "application/pdf",
      reference: "file_report",
    });

    expect(at(parts, 6).values.type).toBe("file");
    expect(at(parts, 6).values.metadata).toEqual({
      kind: "url",
      mimeType: "image/jpeg",
      url: "https://example.com/photo.jpg",
    });
  });

  test("tool.done inserts a tool result part", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("tool.done", 3, {
        result: {
          callId: "call_1",
          content: "Result text",
          isError: false,
        },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    // step-start from inference.start + tool result = 2 parts
    expect(parts).toHaveLength(2);
    expect(at(parts, 0).values.type).toBe("step-start");
    expect(at(parts, 1).values.type).toBe("tool");
    expect(at(parts, 1).values.metadata).toEqual({
      kind: "result",
      callId: "call_1",
      content: "Result text",
      isError: false,
    });
  });

  test("reactor.done marks turn as completed with endedAt", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(event("reactor.done", 10, {}));

    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).table).toBe("inference_turn");
    expect(at(fakeDB.updates, 0).set.status).toBe("completed");
    expect(at(fakeDB.updates, 0).set.endedAt).toBeInstanceOf(Date);
  });

  test("reactor.error with fatal=true marks turn as failed", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("reactor.error", 10, { error: "boom", fatal: true }),
    );

    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).table).toBe("inference_turn");
    expect(at(fakeDB.updates, 0).set.status).toBe("failed");
    expect(at(fakeDB.updates, 0).set.endedAt).toBeInstanceOf(Date);
  });

  test("reactor.error with fatal=false does not update status", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("reactor.error", 10, { error: "transient", fatal: false }),
    );

    expect(fakeDB.updates).toHaveLength(0);
  });

  test("parts before inference.start are dropped", async () => {
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "orphan" }],
          model: "gpt-4",
        },
        usage: { input: 1, output: 1 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    expect(parts).toHaveLength(0);
  });

  test("ordinals increment correctly across parts", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            { type: "text", text: "hello" },
            { type: "thinking", thinking: "hmm" },
          ],
          model: "gpt-4",
        },
        usage: { input: 1, output: 1 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    const ordinals = parts.map((p) => p.values.ordinal);
    // step-start (0), text (1), reasoning (2), step-finish (3)
    expect(ordinals).toEqual([0, 1, 2, 3]);
  });

  test("abandon marks pending turn as failed", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.abandon();

    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).table).toBe("inference_turn");
    expect(at(fakeDB.updates, 0).set.status).toBe("failed");
    expect(at(fakeDB.updates, 0).set.endedAt).toBeInstanceOf(Date);
  });

  test("abandon with no active turn is a no-op", async () => {
    await collector.abandon();
    expect(fakeDB.updates).toHaveLength(0);
  });

  test("tool_result content blocks are skipped to avoid duplication", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            {
              type: "tool_result",
              callId: "call_1",
              content: "already persisted",
            },
            { type: "text", text: "final answer" },
          ],
          model: "gpt-4",
        },
        usage: { input: 1, output: 1 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    const types = parts.map((p) => p.values.type);
    expect(types).toEqual(["step-start", "text", "step-finish"]);
  });

  test("streaming deltas are not persisted", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.text.delta", 2, {
        token: "hi",
        partial: { text: "hi" },
      }),
    );
    await collector.onEvent(
      event("inference.thinking.delta", 3, {
        token: "hmm",
        partial: { text: "hi", thinking: "hmm" },
      }),
    );
    await collector.onEvent(
      event("inference.usage", 4, {
        usage: { input: 10, output: 5 },
      }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    // Only the step-start from inference.start; deltas are not persisted
    expect(parts).toHaveLength(1);
    expect(at(parts, 0).values.type).toBe("step-start");
  });

  test("full reactor cycle produces correct sequence with per-turn rows", async () => {
    // Simulate: inference turn 1 (text + tool call) ->
    // tool result -> inference turn 2 (text) -> reactor.done
    //
    // Each inference.start creates a new turn. The second inference.start
    // finalizes the first turn as failed (via the orphan-guard path) and
    // starts a fresh one.

    // Turn 1
    await collector.onEvent(event("inference.start", 2, { model: "claude-3" }));
    await collector.onEvent(
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [
            { type: "text", text: "Let me search" },
            {
              type: "tool_call",
              id: "call_1",
              name: "search",
              arguments: { q: "test" },
            },
          ],
          model: "claude-3",
        },
        usage: { input: 10, output: 20 },
      }),
    );

    // Tool execution
    await collector.onEvent(
      event("tool.done", 7, {
        result: { callId: "call_1", content: "found: test data" },
      }),
    );

    // Turn 2 — inference.start finalizes turn 1 as completed
    await collector.onEvent(event("inference.start", 8, { model: "claude-3" }));
    await collector.onEvent(
      event("inference.done", 12, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "Here are the results" }],
          model: "claude-3",
        },
        usage: { input: 30, output: 15 },
      }),
    );

    await collector.onEvent(event("reactor.done", 13, {}));

    // Two turn rows created (one per inference.start)
    const turns = fakeDB.inserts.filter((i) => i.table === "inference_turn");
    expect(turns).toHaveLength(2);

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    const types = parts.map((p) => p.values.type);
    expect(types).toEqual([
      "step-start", // inference turn 1 start
      "text", // "Let me search"
      "tool", // tool call
      "step-finish", // inference turn 1 end
      "tool", // tool result
      "step-start", // inference turn 2 start
      "text", // "Here are the results"
      "step-finish", // inference turn 2 end
    ]);

    // Both turns finalized as completed
    expect(fakeDB.updates).toHaveLength(2);
    expect(at(fakeDB.updates, 0).set.status).toBe("completed");
    expect(at(fakeDB.updates, 1).set.status).toBe("completed");
  });

  test("second inference.start finalizes first turn as completed", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(event("inference.start", 5, { model: "gpt-4" }));

    // Two turn rows created
    const turns = fakeDB.inserts.filter((i) => i.table === "inference_turn");
    expect(turns).toHaveLength(2);

    // First turn finalized as completed (superseded by next inference step)
    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).set.status).toBe("completed");
  });

  test("abandon after reactor.done is a no-op", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(event("reactor.done", 5, {}));
    await collector.abandon();

    // Only one update from reactor.done, not two
    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).set.status).toBe("completed");
  });

  test("fatal reactor.error with no active turn creates a turn and inserts error part", async () => {
    await collector.onEvent(
      event("reactor.error", 1, {
        error: "context store unavailable",
        fatal: true,
      }),
    );

    const turns = fakeDB.inserts.filter((i) => i.table === "inference_turn");
    expect(turns).toHaveLength(1);
    expect(at(turns, 0).values.model).toBe("unknown");
    expect(at(turns, 0).values.status).toBe("running");

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    expect(parts).toHaveLength(1);
    expect(at(parts, 0).values.type).toBe("error");
    expect(at(parts, 0).values.content).toBe("context store unavailable");
    expect(at(parts, 0).values.metadata).toEqual({ category: "reactor_error" });

    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).table).toBe("inference_turn");
    expect(at(fakeDB.updates, 0).set.status).toBe("failed");
  });

  test("fatal reactor.error inserts error part before finalizing", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("reactor.error", 5, { error: "fatal failure", fatal: true }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    const types = parts.map((p) => p.values.type);
    expect(types).toContain("error");

    const errorPart = parts.find((p) => p.values.type === "error");
    if (errorPart === undefined) throw new Error("Expected an error part");
    expect(errorPart.values.content).toBe("fatal failure");
    expect(errorPart.values.metadata).toEqual({ category: "reactor_error" });

    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).set.status).toBe("failed");
  });

  test("inference.error persists error part and connector.reply persists text", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.error", 3, {
        error: {
          message: "rate limit exceeded",
          category: "rate_limit",
          statusCode: 429,
        },
      }),
    );
    await collector.onEvent(
      event("connector.reply", 4, { content: "I encountered an error." }),
    );

    const parts = fakeDB.inserts.filter((i) => i.table === "turn_part");
    const types = parts.map((p) => p.values.type);
    expect(types).toEqual(["step-start", "error", "text"]);

    expect(at(parts, 1).values.content).toBe("rate limit exceeded");
    expect(at(parts, 1).values.metadata).toEqual({
      category: "rate_limit",
      statusCode: 429,
    });
    expect(at(parts, 2).values.content).toBe("I encountered an error.");

    expect(fakeDB.updates).toHaveLength(1);
    expect(at(fakeDB.updates, 0).set.status).toBe("failed");
  });

  describe("onTurnFinalized callback", () => {
    let notifications: TurnFinalized[];
    let notifyCollector: EventCollector;

    beforeEach(() => {
      notifications = [];
      notifyCollector = createEventCollector({
        db: fakeDB.db,
        sessionId: "ses_test",
        runId: "run_test",
        tenantId: "tnt_test",
        onTurnFinalized: (turn) => notifications.push(turn),
      });
    });

    test("reactor.done fires callback with accumulated text and hadReply false", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "Hello world" }],
            model: "gpt-4",
          },
          usage: { input: 10, output: 20 },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).status).toBe("completed");
      expect(at(notifications, 0).text).toBe("Hello world");
      expect(at(notifications, 0).hadReply).toBe(false);
      expect(at(notifications, 0).hadError).toBe(false);
    });

    test("callback excludes thinking blocks from text", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [
              { type: "thinking", thinking: "Let me think..." },
              { type: "text", text: "The answer" },
            ],
            model: "gpt-4",
          },
          usage: { input: 10, output: 20 },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).text).toBe("The answer");
    });

    test("multi-step tool loop fires callback with hadReply false for each turn", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 3, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "Searching" }],
            model: "gpt-4",
          },
          usage: { input: 10, output: 5 },
        }),
      );
      // Second inference.start finalizes the first turn via orphan guard
      await notifyCollector.onEvent(
        event("inference.start", 5, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 8, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "Results" }],
            model: "gpt-4",
          },
          usage: { input: 20, output: 10 },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(2);
      expect(at(notifications, 0).text).toBe("Searching");
      expect(at(notifications, 0).hadReply).toBe(false);
      expect(at(notifications, 1).text).toBe("Results");
      expect(at(notifications, 1).hadReply).toBe(false);
    });

    test("abandon does not fire callback", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "Some text" }],
            model: "gpt-4",
          },
          usage: { input: 10, output: 20 },
        }),
      );
      await notifyCollector.abandon();

      expect(notifications).toHaveLength(0);
    });

    test("connector.reply sets hadReply true and hadError true on error path", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.error", 3, {
          error: { message: "rate limit", category: "rate_limit" },
        }),
      );
      await notifyCollector.onEvent(
        event("connector.reply", 4, { content: "I encountered an error." }),
      );

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).status).toBe("failed");
      expect(at(notifications, 0).text).toBe("I encountered an error.");
      expect(at(notifications, 0).hadReply).toBe(true);
      expect(at(notifications, 0).hadError).toBe(true);
    });

    test("tool-only turn with no text fires callback with empty text", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 3, {
          turn: {
            role: "assistant",
            content: [
              {
                type: "tool_call",
                id: "call_1",
                name: "search",
                arguments: { q: "test" },
              },
            ],
            model: "gpt-4",
          },
          usage: { input: 10, output: 5 },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).text).toBe("");
    });

    test("fatal reactor.error fires callback with failed status and hadReply false", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("reactor.error", 5, { error: "boom", fatal: true }),
      );

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).status).toBe("failed");
      expect(at(notifications, 0).hadReply).toBe(false);
    });

    test("fatal reactor.error with no active turn includes error in TurnFinalized", async () => {
      await notifyCollector.onEvent(
        event("reactor.error", 1, {
          error: "context store unavailable",
          fatal: true,
        }),
      );

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).status).toBe("failed");
      expect(at(notifications, 0).errors).toEqual([
        { category: "reactor_error", message: "context store unavailable" },
      ]);
    });

    test("TurnFinalized includes accumulated errors with hadReply true", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.error", 3, {
          error: { message: "rate limit exceeded", category: "rate_limit" },
        }),
      );
      await notifyCollector.onEvent(
        event("connector.reply", 4, { content: "I hit a rate limit." }),
      );

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).hadReply).toBe(true);
      expect(at(notifications, 0).errors).toEqual([
        { category: "rate_limit", message: "rate limit exceeded" },
      ]);
    });

    test("TurnFinalized includes tool errors from failed tool results", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 3, {
          turn: {
            role: "assistant",
            content: [
              {
                type: "tool_call",
                id: "call_1",
                name: "file_read",
                arguments: { path: "/etc/shadow" },
              },
            ],
            model: "gpt-4",
          },
          usage: { input: 10, output: 5 },
        }),
      );
      await notifyCollector.onEvent(
        event("tool.done", 5, {
          result: {
            callId: "call_1",
            content: "Permission denied",
            isError: true,
          },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).toolErrors).toEqual([
        { name: "file_read", content: "Permission denied" },
      ]);
    });

    test("TurnFinalized includes non-fatal reactor errors", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("reactor.error", 3, {
          error: "checkpoint failed",
          fatal: false,
        }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "Continuing" }],
            model: "gpt-4",
          },
          usage: { input: 5, output: 5 },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).errors).toEqual([
        { category: "reactor_error", message: "checkpoint failed" },
      ]);
      expect(at(notifications, 0).hadError).toBe(true);
    });

    test("non-fatal reactor.error with no active turn creates a turn and surfaces error", async () => {
      await notifyCollector.onEvent(
        event("reactor.error", 1, {
          error: "checkpoint hook failed",
          fatal: false,
        }),
      );
      // The non-fatal error created a synthetic turn. The next
      // inference.start auto-finalizes it before starting a new turn.
      await notifyCollector.onEvent(
        event("inference.start", 5, { model: "gpt-4" }),
      );

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).status).toBe("completed");
      expect(at(notifications, 0).hadError).toBe(true);
      expect(at(notifications, 0).errors).toEqual([
        { category: "reactor_error", message: "checkpoint hook failed" },
      ]);
    });

    test("TurnFinalized errors array is empty when no errors occurred", async () => {
      await notifyCollector.onEvent(
        event("inference.start", 1, { model: "gpt-4" }),
      );
      await notifyCollector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "All good" }],
            model: "gpt-4",
          },
          usage: { input: 5, output: 5 },
        }),
      );
      await notifyCollector.onEvent(event("reactor.done", 10, {}));

      expect(notifications).toHaveLength(1);
      expect(at(notifications, 0).errors).toEqual([]);
    });
  });

  describe("getAccumulatedText", () => {
    test("returns empty string before any events", () => {
      expect(collector.getAccumulatedText()).toBe("");
    });

    test("returns accumulated text after inference.done events with text blocks", async () => {
      await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
      await collector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "Hello " }],
            model: "gpt-4",
          },
          usage: { input: 10, output: 5 },
        }),
      );
      await collector.onEvent(
        event("inference.done", 6, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "world" }],
            model: "gpt-4",
          },
          usage: { input: 10, output: 5 },
        }),
      );

      expect(collector.getAccumulatedText()).toBe("Hello world");
    });

    test("resets to empty string after a new inference.start event", async () => {
      await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
      await collector.onEvent(
        event("inference.done", 5, {
          turn: {
            role: "assistant",
            content: [{ type: "text", text: "First turn text" }],
            model: "gpt-4",
          },
          usage: { input: 10, output: 5 },
        }),
      );
      expect(collector.getAccumulatedText()).toBe("First turn text");

      await collector.onEvent(event("inference.start", 8, { model: "gpt-4" }));
      expect(collector.getAccumulatedText()).toBe("");
    });
  });
});

describe("EventCollectorRegistry getAccumulatedText", () => {
  function createFakeDBForRegistry() {
    const db = {
      insert(_table: unknown) {
        return {
          values(_vals: Record<string, unknown>) {
            return Promise.resolve();
          },
        };
      },
      update(_table: unknown) {
        return {
          set(_vals: Record<string, unknown>) {
            return {
              where(_condition: unknown) {
                return Promise.resolve();
              },
            };
          },
        };
      },
    };
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- fake DB satisfies the shape required by event-collector-registry at runtime
    return { db: db as never };
  }

  test("returns undefined for unknown run address", () => {
    const { db } = createFakeDBForRegistry();
    const registry = createEventCollectorRegistry({ db });
    expect(registry.getAccumulatedText("agent://unknown")).toBeUndefined();
  });

  test("returns accumulated text from the collector for a known address", async () => {
    const { db } = createFakeDBForRegistry();
    const registry = createEventCollectorRegistry({ db });
    const address = "agent://test-instance";

    registry.create(address, "tnt_test", "ses_test", "run_test");

    registry.dispatch(address, event("inference.start", 1, { model: "gpt-4" }));
    registry.dispatch(
      address,
      event("inference.done", 5, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "streaming text" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );
    // dispatch is non-blocking and serialized onto a per-address tail; yield to
    // the macrotask queue so the queued onEvent work drains before asserting.
    await new Promise<void>((resolve) => setTimeout(resolve, 0));

    expect(registry.getAccumulatedText(address)).toBe("streaming text");
  });
});

describe("EventCollectorRegistry dispatch serialization", () => {
  // A fake DB that records every write and can gate them on a caller-held
  // promise, so a test can hold one collector's onEvent mid-flight and observe
  // whether a second dispatch interleaves.
  function createRecordingRegistryDB() {
    const ops: {
      kind: "insert" | "update";
      values: Record<string, unknown>;
    }[] = [];
    let gate: Promise<void> | null = null;
    const db = {
      insert(_table: unknown) {
        return {
          async values(vals: Record<string, unknown>) {
            ops.push({ kind: "insert", values: vals });
            if (gate !== null) await gate;
          },
        };
      },
      update(_table: unknown) {
        return {
          set(vals: Record<string, unknown>) {
            return {
              async where(_condition: unknown) {
                ops.push({ kind: "update", values: vals });
                if (gate !== null) await gate;
              },
            };
          },
        };
      },
    };
    return {
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- fake DB satisfies the shape required by event-collector-registry at runtime
      db: db as never,
      ops,
      setGate(p: Promise<void>) {
        gate = p;
      },
    };
  }

  // Yield to the macrotask queue so every pending microtask (the tail's chained
  // continuations and the collector's awaits) settles.
  function drain(): Promise<void> {
    return new Promise<void>((resolve) => setTimeout(resolve, 0));
  }

  test("queues a second event behind an in-flight one instead of interleaving", async () => {
    const fake = createRecordingRegistryDB();
    const registry = createEventCollectorRegistry({ db: fake.db });
    const address = "agent://serialize";
    registry.create(address, "tnt_test", "ses_test", "run_test");

    let release!: () => void;
    fake.setGate(new Promise<void>((r) => (release = r)));

    registry.dispatch(address, event("inference.start", 1, { model: "gpt-4" }));
    await drain();
    // The first event's onEvent has begun a write and is now blocked on the gate.
    const afterFirst = fake.ops.length;
    expect(afterFirst).toBeGreaterThanOrEqual(1);

    registry.dispatch(address, event("inference.start", 2, { model: "gpt-4" }));
    await drain();
    // The second event must wait for the first; no new writes yet.
    expect(fake.ops.length).toBe(afterFirst);

    release();
    await drain();
    // With the gate open both events drain, so more writes land.
    expect(fake.ops.length).toBeGreaterThan(afterFirst);
  });

  test("a deferred terminal removal does not delete a replacement collector", async () => {
    const fake = createRecordingRegistryDB();
    const registry = createEventCollectorRegistry({ db: fake.db });
    const address = "agent://replace";

    registry.create(address, "tnt_test", "ses_test", "run_a");
    // Start a turn so the terminal event issues a finalize write we can gate.
    registry.dispatch(address, event("inference.start", 1, { model: "gpt-4" }));
    await drain();

    let release!: () => void;
    fake.setGate(new Promise<void>((r) => (release = r)));
    // The terminal event's finalize blocks, deferring its collector removal.
    registry.dispatch(address, event("reactor.done", 2, {}));
    await drain();

    // Replace collector A with B while A's terminal removal is still pending.
    registry.create(address, "tnt_test", "ses_test", "run_b");
    expect(registry.has(address)).toBe(true);

    release();
    await drain();

    // A's deferred terminal removal must not have deleted the replacement B.
    expect(registry.has(address)).toBe(true);
  });

  test("abandon finalizes a turn a still-queued event started, not orphaning it", async () => {
    const fake = createRecordingRegistryDB();
    const registry = createEventCollectorRegistry({ db: fake.db });
    const address = "agent://orphan";
    registry.create(address, "tnt_test", "ses_test", "run_test");

    // The inference.start onEvent is queued on the tail but has not run yet;
    // teardown arrives before it. With serialization, abandon chains AFTER the
    // queued beginTurn, so the `running` turn it creates is finalized. Without
    // it, abandon would run first against no open turn and the later beginTurn
    // would leave a `running` row nobody finalizes. The abandon MUST be issued
    // before draining, or beginTurn has already set the open turn and even the
    // unserialized path would finalize it -- masking the orphan.
    registry.dispatch(address, event("inference.start", 1, { model: "gpt-4" }));
    registry.abandon(address);

    await drain();

    const started = fake.ops.filter(
      (o) => o.kind === "insert" && o.values["status"] === "running",
    );
    const finalizedFailed = fake.ops.filter(
      (o) => o.kind === "update" && o.values["status"] === "failed",
    );
    expect(started).toHaveLength(1);
    // The turn is finalized failed by the abandon, not left orphaned as running.
    expect(finalizedFailed).toHaveLength(1);
  });

  test("threads onUsage to the registry hook with the run address", async () => {
    const fake = createRecordingRegistryDB();
    const usages: { address: string; usage: TurnUsage }[] = [];
    const registry = createEventCollectorRegistry({
      db: fake.db,
      onUsage: (address, usage) => usages.push({ address, usage }),
    });
    const address = "agent://usage";
    registry.create(address, "tnt_test", "ses_test", "run_test");

    registry.dispatch(address, event("inference.start", 1, { model: "gpt-4" }));
    registry.dispatch(
      address,
      event("inference.usage", 2, {
        usage: {
          input: 42,
          output: 7,
          cacheRead: 0,
          cacheWrite: 0,
          thinking: 0,
        },
        source: { sourceId: "s1", provider: "anthropic", model: "gpt-4" },
      }),
    );
    registry.dispatch(address, event("reactor.done", 3, {}));
    await drain();

    expect(usages).toHaveLength(1);
    const u = at(usages, 0);
    expect(u.address).toBe(address);
    expect(u.usage.usage).toEqual({
      input: 42,
      output: 7,
      cacheRead: 0,
      cacheWrite: 0,
      thinking: 0,
    });
  });
});

describe("EventCollector.getCurrentTurnId", () => {
  let fakeDB: ReturnType<typeof createFakeDB>;
  let collector: EventCollector;

  beforeEach(() => {
    fakeDB = createFakeDB();
    collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });
  });

  test("returns null before any turn starts", () => {
    expect(collector.getCurrentTurnId()).toBeNull();
  });

  test("returns turn id after inference.start", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    expect(collector.getCurrentTurnId()).not.toBeNull();
    expect(collector.getCurrentTurnId()).toMatch(/^itn_/);
  });

  test("retains turn id after inference.done", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    const turnId = collector.getCurrentTurnId();

    await collector.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "hello" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );

    expect(collector.getCurrentTurnId()).toBe(turnId);
  });

  test("returns null after connector.reply finalizes the turn", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "hello" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );

    await collector.onEvent(event("connector.reply", 3, { content: "hello" }));

    expect(collector.getCurrentTurnId()).toBeNull();
  });

  test("updates turn id when a new turn starts", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    const firstTurnId = collector.getCurrentTurnId();

    await collector.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "step 1" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );

    await collector.onEvent(event("inference.start", 3, { model: "gpt-4" }));
    const secondTurnId = collector.getCurrentTurnId();

    expect(secondTurnId).not.toBeNull();
    expect(secondTurnId).not.toBe(firstTurnId);
  });
});

describe("EventCollector post-finalization guard", () => {
  let fakeDB: ReturnType<typeof createFakeDB>;
  let collector: EventCollector;

  async function finalizeTurn(c: EventCollector): Promise<void> {
    await c.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await c.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "hello" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );
    await c.onEvent(event("connector.reply", 3, { content: "hello" }));
  }

  beforeEach(() => {
    fakeDB = createFakeDB();
    collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });
  });

  test("tool.done after finalization does not insert a part", async () => {
    await finalizeTurn(collector);
    const partsBefore = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;

    await collector.onEvent(
      event("tool.done", 4, {
        result: { callId: "call_1", content: "stale result", isError: false },
      }),
    );

    const partsAfter = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;
    expect(partsAfter).toBe(partsBefore);
  });

  test("inference.error after finalization does not insert a part", async () => {
    await finalizeTurn(collector);
    const partsBefore = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;

    await collector.onEvent(
      event("inference.error", 4, {
        error: { category: "rate_limit", message: "too many requests" },
      }),
    );

    const partsAfter = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;
    expect(partsAfter).toBe(partsBefore);
  });

  test("non-fatal reactor.error after finalization does not insert a part", async () => {
    await finalizeTurn(collector);
    const partsBefore = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;

    await collector.onEvent(
      event("reactor.error", 4, {
        fatal: false,
        error: "context store failed",
      }),
    );

    const partsAfter = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;
    expect(partsAfter).toBe(partsBefore);
  });

  test("fatal reactor.error after finalization does not open a spurious turn", async () => {
    await finalizeTurn(collector);
    const turnsBefore = fakeDB.inserts.filter(
      (i) => i.table === "inference_turn",
    ).length;
    const partsBefore = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;

    await collector.onEvent(
      event("reactor.error", 4, { fatal: true, error: "reactor crashed" }),
    );

    const turnsAfter = fakeDB.inserts.filter(
      (i) => i.table === "inference_turn",
    ).length;
    const partsAfter = fakeDB.inserts.filter(
      (i) => i.table === "turn_part",
    ).length;
    expect(turnsAfter).toBe(turnsBefore);
    expect(partsAfter).toBe(partsBefore);
  });

  test("non-fatal reactor.error after finalization does not mutate delivered TurnFinalized", async () => {
    const deliveries: TurnFinalized[] = [];
    const tracked = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
      onTurnFinalized: (turn) => {
        deliveries.push(turn);
      },
    });

    await tracked.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await tracked.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "hello" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );
    await tracked.onEvent(event("connector.reply", 3, { content: "hello" }));

    expect(deliveries).toHaveLength(1);
    // eslint-disable-next-line @typescript-eslint/no-non-null-assertion -- length asserted above
    const snapshot = deliveries[0]!;
    expect(snapshot.errors).toHaveLength(0);
    expect(snapshot.hadError).toBe(false);

    await tracked.onEvent(
      event("reactor.error", 4, { fatal: false, error: "onShutdown failed" }),
    );

    expect(snapshot.errors).toHaveLength(0);
    expect(snapshot.hadError).toBe(false);
  });

  test("connector.reply after finalization does not mutate accumulatedText", async () => {
    const tracked = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });

    // inference.error sets pendingError = true
    await tracked.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await tracked.onEvent(
      event("inference.error", 2, {
        error: { category: "rate_limit", message: "limit reached" },
      }),
    );
    // reactor.done finalizes the turn (pendingError is NOT cleared)
    await tracked.onEvent(event("reactor.done", 3, {}));

    const textAfterFinalize = tracked.getAccumulatedText();

    // Late connector.reply arrives — should be ignored
    await tracked.onEvent(
      event("connector.reply", 4, { content: "stale reply" }),
    );

    expect(tracked.getAccumulatedText()).toBe(textAfterFinalize);
  });
});

describe("EventCollector.getLastTurnId", () => {
  let fakeDB: ReturnType<typeof createFakeDB>;
  let collector: EventCollector;

  beforeEach(() => {
    fakeDB = createFakeDB();
    collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });
  });

  test("returns null before any turn starts", () => {
    expect(collector.getLastTurnId()).toBeNull();
  });

  test("matches getCurrentTurnId during active turn", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    expect(collector.getLastTurnId()).toBe(collector.getCurrentTurnId());
  });

  test("retains turn id after connector.reply finalizes the turn", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    const turnId = collector.getCurrentTurnId();

    await collector.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "hello" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );
    await collector.onEvent(event("connector.reply", 3, { content: "hello" }));

    expect(collector.getCurrentTurnId()).toBeNull();
    expect(collector.getLastTurnId()).toBe(turnId);
  });

  test("updates to new turn id when a second turn starts", async () => {
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    const firstTurnId = collector.getLastTurnId();

    await collector.onEvent(
      event("inference.done", 2, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "step 1" }],
          model: "gpt-4",
        },
        usage: { input: 10, output: 5 },
      }),
    );
    await collector.onEvent(event("inference.start", 3, { model: "gpt-4" }));

    expect(collector.getLastTurnId()).not.toBe(firstTurnId);
  });
});

describe("EventCollector onUsage", () => {
  function fullUsage(input: number, output: number) {
    return { input, output, cacheRead: 0, cacheWrite: 0, thinking: 0 };
  }

  function setup() {
    const usages: TurnUsage[] = [];
    const { db } = createFakeDB();
    const collector = createEventCollector({
      db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
      onUsage: (u) => usages.push(u),
    });
    return { collector, usages };
  }

  test("emits per-turn usage once with the final cumulative total, not summed", async () => {
    const { collector, usages } = setup();
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    // inference.usage carries a cumulative running total and fires repeatedly.
    await collector.onEvent(
      event("inference.usage", 2, {
        usage: fullUsage(100, 0),
        source: { sourceId: "s1", provider: "anthropic", model: "gpt-4" },
      }),
    );
    await collector.onEvent(
      event("inference.usage", 3, {
        usage: fullUsage(100, 50),
        source: { sourceId: "s1", provider: "anthropic", model: "gpt-4" },
      }),
    );
    expect(usages).toHaveLength(0); // nothing emitted before the turn finalizes

    await collector.onEvent(event("reactor.done", 4, {}));

    expect(usages).toHaveLength(1);
    const u = at(usages, 0);
    // The last cumulative total, NOT the sum of the two events (200/50).
    expect(u.usage).toEqual(fullUsage(100, 50));
    expect(u.provider).toBe("anthropic");
    expect(u.model).toBe("gpt-4");
  });

  test("carries full run identity and a non-null turnId", async () => {
    const { collector, usages } = setup();
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.usage", 2, {
        usage: fullUsage(10, 5),
        source: { sourceId: "s1", provider: "openai", model: "gpt-4" },
      }),
    );
    await collector.onEvent(event("reactor.done", 3, {}));

    expect(usages).toHaveLength(1);
    const u = at(usages, 0);
    expect(u.tenantId).toBe("tnt_test");
    expect(u.sessionId).toBe("ses_test");
    expect(u.runId).toBe("run_test");
    expect(collector.getLastTurnId()).toBe(u.turnId);
    expect(u.turnId.length).toBeGreaterThan(0);
  });

  test("reports usage even when the turn ends in an error", async () => {
    const { collector, usages } = setup();
    await collector.onEvent(event("inference.start", 1, { model: "gpt-4" }));
    await collector.onEvent(
      event("inference.usage", 2, {
        usage: fullUsage(20, 0),
        source: { sourceId: "s1", provider: "anthropic", model: "gpt-4" },
      }),
    );
    await collector.onEvent(
      event("inference.error", 3, {
        error: { category: "fatal", message: "boom" },
        partial: { role: "assistant", content: [] },
      }),
    );
    await collector.onEvent(event("reactor.done", 4, {}));

    expect(usages).toHaveLength(1);
    expect(at(usages, 0).usage).toEqual(fullUsage(20, 0));
  });

  test("does not emit for a turn that ran no inference", async () => {
    const { collector, usages } = setup();
    // A fatal reactor.error with no preceding inference opens and finalizes a
    // turn, but no usage was ever observed for it.
    await collector.onEvent(
      event("reactor.error", 1, { error: "boom", fatal: true }),
    );
    expect(usages).toHaveLength(0);
  });

  test("finalizing turn 1 via a bare inference.start emits its usage and does not carry it into turn 2", async () => {
    const { collector, usages } = setup();
    await collector.onEvent(event("inference.start", 1, { model: "m1" }));
    await collector.onEvent(
      event("inference.usage", 2, {
        usage: fullUsage(100, 10),
        source: { sourceId: "s1", provider: "anthropic", model: "m1" },
      }),
    );
    const turn1Id = collector.getCurrentTurnId();

    // Turn 2 starts with no intervening reactor.done: beginTurn must finalize
    // turn 1 (emitting its usage) BEFORE it resets the accumulators.
    await collector.onEvent(event("inference.start", 3, { model: "m2" }));

    expect(usages).toHaveLength(1);
    expect(turn1Id).toBe(at(usages, 0).turnId);
    expect(at(usages, 0).usage).toEqual(fullUsage(100, 10));
    expect(at(usages, 0).model).toBe("m1");

    // Turn 2 carries only its own usage, never turn 1's.
    await collector.onEvent(
      event("inference.usage", 4, {
        usage: fullUsage(5, 5),
        source: { sourceId: "s2", provider: "openai", model: "m2" },
      }),
    );
    await collector.onEvent(event("reactor.done", 5, {}));

    expect(usages).toHaveLength(2);
    expect(at(usages, 1).usage).toEqual(fullUsage(5, 5));
    expect(at(usages, 1).model).toBe("m2");
    expect(at(usages, 1).turnId).not.toBe(turn1Id ?? "");
  });

  test("a second turn with no usage does not re-emit the first turn's usage", async () => {
    const { collector, usages } = setup();
    await collector.onEvent(event("inference.start", 1, { model: "m1" }));
    await collector.onEvent(
      event("inference.usage", 2, {
        usage: fullUsage(100, 10),
        source: { sourceId: "s1", provider: "anthropic", model: "m1" },
      }),
    );
    await collector.onEvent(event("reactor.done", 3, {}));
    expect(usages).toHaveLength(1);

    await collector.onEvent(event("inference.start", 4, { model: "m2" }));
    await collector.onEvent(event("reactor.done", 5, {}));

    expect(usages).toHaveLength(1);
  });

  test("inference.done usage overrides a prior inference.usage in the same turn", async () => {
    const { collector, usages } = setup();
    await collector.onEvent(event("inference.start", 1, { model: "m1" }));
    await collector.onEvent(
      event("inference.usage", 2, {
        usage: fullUsage(100, 10),
        source: { sourceId: "s1", provider: "anthropic", model: "m1" },
      }),
    );
    await collector.onEvent(
      event("inference.done", 3, {
        turn: { role: "assistant", content: [], model: "m1" },
        usage: fullUsage(100, 25),
        source: { sourceId: "s1", provider: "anthropic", model: "m1" },
      }),
    );
    await collector.onEvent(event("reactor.done", 4, {}));

    expect(usages).toHaveLength(1);
    expect(at(usages, 0).usage).toEqual(fullUsage(100, 25));
  });
});

describe("EventCollector — reactor turn end", () => {
  let fakeDB: ReturnType<typeof createFakeDB>;
  let collector: EventCollector;

  beforeEach(() => {
    fakeDB = createFakeDB();
    collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });
  });

  function rowStatuses(): unknown[] {
    return fakeDB.updates
      .filter((u) => u.table === "inference_turn")
      .map((u) => u.set.status);
  }

  async function start(reactorTurnId: string): Promise<void> {
    await collector.onEvent(
      event("inference.start", 1, { model: "gpt-4", turnId: reactorTurnId }),
    );
  }

  test("an unanswered end of the row's turn finalizes the row completed", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-a",
        outcome: "unanswered",
      }),
    );
    expect(rowStatuses()).toEqual(["completed"]);
  });

  test("a failed end of the row's turn finalizes the row failed", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-a",
        outcome: "failed",
        error: { message: "boom", kind: "reactor_fatal" },
      }),
    );
    expect(rowStatuses()).toEqual(["failed"]);
  });

  test("a failed commit records its reason on the row once, the end then the fatal error", async () => {
    await start("turn-a");
    const message = "Cycle commit failed: storage full";
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-a",
        outcome: "failed",
        error: { message, kind: "commit_failed" },
      }),
    );
    await collector.onEvent(
      event("reactor.error", 3, { error: message, fatal: true }),
    );
    const errors = fakeDB.inserts.filter(
      (i) => i.table === "turn_part" && i.values.type === "error",
    );
    expect(errors.map((i) => i.values.content)).toEqual([message]);
    expect(rowStatuses()).toEqual(["failed"]);
  });

  test("a fatal error then a failed end records the reason on the row once", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.error", 2, { error: "boom", fatal: true }),
    );
    await collector.onEvent(
      event("reactor.turn.ended", 3, {
        turnId: "turn-a",
        outcome: "failed",
        error: { message: "boom", kind: "reactor_fatal" },
      }),
    );
    const errors = fakeDB.inserts.filter(
      (i) => i.table === "turn_part" && i.values.type === "error",
    );
    expect(errors.map((i) => i.values.content)).toEqual(["boom"]);
    expect(rowStatuses()).toEqual(["failed"]);
  });

  test("an aborted end finalizes the row failed and records no error", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-a",
        outcome: "failed",
        error: {
          message: "Reactor aborted: user_disconnect",
          kind: "aborted",
        },
      }),
    );
    const errors = fakeDB.inserts.filter(
      (i) => i.table === "turn_part" && i.values.type === "error",
    );
    expect(errors).toEqual([]);
    expect(rowStatuses()).toEqual(["failed"]);
  });

  test("an abandoned end of the row's turn finalizes the row failed", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-a",
        outcome: "abandoned",
      }),
    );
    expect(rowStatuses()).toEqual(["failed"]);
  });

  test("a replied end after the reply does not finalize the row again", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("connector.reply", 2, { content: "hi", turnId: "turn-a" }),
    );
    await collector.onEvent(
      event("reactor.turn.ended", 3, { turnId: "turn-a", outcome: "replied" }),
    );
    expect(rowStatuses()).toEqual(["completed"]);
  });

  test("the end of another turn does not finalize the row", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-x",
        outcome: "unanswered",
      }),
    );
    expect(rowStatuses()).toEqual([]);
  });

  test("a joined end does not finalize the row", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.turn.ended", 2, {
        turnId: "turn-a",
        outcome: "joined",
        joinedTurnId: "turn-p",
      }),
    );
    expect(rowStatuses()).toEqual([]);
  });

  test("another turn's inference leaves a parked turn's row open until that turn ends", async () => {
    await start("turn-a");
    await collector.onEvent(
      event("reactor.gate.blocked", 2, {
        reason: "approval",
        gateId: "g-a",
        correlationId: "corr-a",
        turnId: "turn-a",
      }),
    );
    await start("turn-b");
    await collector.onEvent(
      event("reactor.turn.ended", 4, { turnId: "turn-b", outcome: "replied" }),
    );
    expect(rowStatuses()).toEqual(["completed"]);
    await collector.onEvent(
      event("reactor.turn.ended", 5, {
        turnId: "turn-a",
        outcome: "failed",
        error: { message: "boom", kind: "reactor_fatal" },
      }),
    );
    expect(rowStatuses()).toEqual(["completed", "failed"]);
  });

  test("a new inference of the same turn finalizes that turn's previous row", async () => {
    await start("turn-a");
    await start("turn-a");
    expect(rowStatuses()).toEqual(["completed"]);
    expect(
      fakeDB.inserts.filter((i) => i.table === "inference_turn"),
    ).toHaveLength(2);
  });

  test("a reply finalizes the row of the turn it names", async () => {
    await start("turn-a");
    await start("turn-b");
    await collector.onEvent(
      event("connector.reply", 3, { content: "hi", turnId: "turn-a" }),
    );
    expect(rowStatuses()).toEqual(["completed"]);
    // B's row is still the open one, and its end finalizes it.
    await collector.onEvent(
      event("reactor.turn.ended", 4, {
        turnId: "turn-b",
        outcome: "unanswered",
      }),
    );
    expect(rowStatuses()).toEqual(["completed", "completed"]);
  });
});

describe("EventCollector — a tool result of a parked turn", () => {
  const usage = {
    input: 0,
    output: 0,
    cacheRead: 0,
    cacheWrite: 0,
    thinking: 0,
  };
  const source = { sourceId: "s", provider: "anthropic", model: "m" };

  function callTurn(callId: string) {
    return {
      role: "assistant",
      content: [
        {
          type: "tool_call",
          id: callId,
          name: `tool_${callId}`,
          arguments: {},
        },
      ],
      model: "m",
    };
  }

  function rowIds(fakeDB: ReturnType<typeof createFakeDB>): string[] {
    return fakeDB.inserts
      .filter((i) => i.table === "inference_turn")
      .map((i) => String(i.values.id));
  }

  function resultPartRow(
    fakeDB: ReturnType<typeof createFakeDB>,
  ): unknown | undefined {
    return fakeDB.inserts.find((i) => {
      if (i.table !== "turn_part") return false;
      const metadata = i.values.metadata;
      return (
        typeof metadata === "object" &&
        metadata !== null &&
        "kind" in metadata &&
        metadata.kind === "result"
      );
    })?.values.turnId;
  }

  // Turn A asks for call-a and parks on its approval.
  function parkA(): InferenceEvent[] {
    return [
      event("reactor.turn.started", 1, { turnId: "turn-a", resumed: false }),
      event("inference.start", 2, { model: "m", turnId: "turn-a" }),
      event("inference.done", 3, {
        turn: callTurn("call-a"),
        usage,
        source,
        turnId: "turn-a",
      }),
      event("reactor.gate.blocked", 4, {
        reason: "approval",
        gateId: "g-a",
        correlationId: "corr-a",
        turnId: "turn-a",
      }),
    ];
  }

  test("a resumed call's result goes to its own turn's row, not to another parked turn's row", async () => {
    const fakeDB = createFakeDB();
    const finalized: TurnFinalized[] = [];
    const collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
      onTurnFinalized: (turn) => finalized.push(turn),
    });
    for (const e of [
      ...parkA(),
      event("reactor.turn.started", 5, { turnId: "turn-b", resumed: false }),
      event("inference.start", 6, { model: "m", turnId: "turn-b" }),
      event("inference.done", 7, {
        turn: callTurn("call-b"),
        usage,
        source,
        turnId: "turn-b",
      }),
      event("reactor.gate.blocked", 8, {
        reason: "approval",
        gateId: "g-b",
        correlationId: "corr-b",
        turnId: "turn-b",
      }),
      event("reactor.gate.cleared", 9, { gateId: "g-a", reason: "resolved" }),
      event("tool.start", 10, {
        call: { id: "call-a", name: "tool_call-a", arguments: {} },
      }),
      event("tool.done", 11, { result: { callId: "call-a", content: "ok" } }),
      event("reactor.turn.ended", 12, {
        turnId: "turn-a",
        outcome: "unanswered",
      }),
    ]) {
      await collector.onEvent(e);
    }

    const [rowA] = rowIds(fakeDB);
    expect(resultPartRow(fakeDB)).toBe(rowA);
    // A's end finalizes A's row, with A's call under its own name.
    expect(finalized.map((f) => f.turnId)).toEqual(rowIds(fakeDB).slice(0, 1));
    expect(finalized[0]?.toolCalls).toEqual([
      { name: "tool_call-a", arguments: {}, result: "ok", isError: false },
    ]);
  });

  test("a resumed call's result after another turn replied and ended goes to its turn's open row", async () => {
    const fakeDB = createFakeDB();
    const collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
    });
    for (const e of [
      ...parkA(),
      event("reactor.turn.started", 5, { turnId: "turn-b", resumed: false }),
      event("inference.start", 6, { model: "m", turnId: "turn-b" }),
      event("inference.done", 7, {
        turn: {
          role: "assistant",
          content: [{ type: "text", text: "hi" }],
          model: "m",
        },
        usage,
        source,
        turnId: "turn-b",
      }),
      event("connector.reply", 8, { content: "hi", turnId: "turn-b" }),
      event("reactor.turn.ended", 9, { turnId: "turn-b", outcome: "replied" }),
      event("reactor.gate.cleared", 10, { gateId: "g-a", reason: "resolved" }),
      event("tool.done", 11, { result: { callId: "call-a", content: "ok" } }),
    ]) {
      await collector.onEvent(e);
    }

    const [rowA] = rowIds(fakeDB);
    expect(resultPartRow(fakeDB)).toBe(rowA);
  });
});

describe("EventCollector — a row opened by a non-fatal reactor.error", () => {
  test("is finalized at the end of the reactor turn that started it", async () => {
    // Turn H parks on a correlation. Turn T's director suspends on the same
    // correlation, which the reactor refuses with a non-fatal
    // reactor.error. T runs no inference, so that error opens T's row.
    const fakeDB = createFakeDB();
    const finalized: TurnFinalized[] = [];
    const collector = createEventCollector({
      db: fakeDB.db,
      sessionId: "ses_test",
      runId: "run_test",
      tenantId: "tnt_test",
      onTurnFinalized: (turn) => finalized.push(turn),
    });
    const events: ReactorEmittedEvent[] = [];
    let persisted: Promise<void> = Promise.resolve();
    const reactor = createReactor({
      sessionId: "nonfatal-row",
      director: {
        async decide(e, _s, caps) {
          if (e.type === "message.received") {
            return caps.suspend({
              type: "message_response",
              gateId: `gate-${e.message.content ?? ""}`,
              timeoutMs: 60_000,
              correlationId: "corr-held",
            });
          }
          return caps.wait();
        },
      },
      source: testSource,
      toolRunner: {
        async run(call) {
          return { callId: call.id, content: "ok" };
        },
      },
      contextStore: emptyStore(),
      deps: createDefaultDependencies(),
      shutdownTimeoutMs: 100,
      onEvent: (e) => {
        events.push(e);
        if (e.type !== "message.received") {
          persisted = persisted.then(() => collector.onEvent(e));
        }
      },
    });
    reactor.start();
    reactor.deliver(
      createInboundMessage({ from: "a@local", to: "b@local", content: "hold" }),
      { turnId: "turn-h" },
    );
    await waitUntil(() =>
      events.some((e) => e.type === "reactor.gate.blocked"),
    );
    reactor.deliver(
      createInboundMessage({ from: "a@local", to: "b@local", content: "go" }),
      { turnId: "turn-t" },
    );
    await waitUntil(() =>
      events.some(
        (e) => e.type === "reactor.turn.ended" && e.data.turnId === "turn-t",
      ),
    );
    await persisted;
    const statusesAtTurnEnd = fakeDB.updates
      .filter((u) => u.table === "inference_turn")
      .map((u) => u.set.status);
    const finalizedAtTurnEnd = finalized.length;

    reactor.abort("admin_kill");
    await waitUntil(() => events.some((e) => e.type === "reactor.done"));

    expect(
      fakeDB.inserts.filter((i) => i.table === "inference_turn"),
    ).toHaveLength(1);
    expect(statusesAtTurnEnd).toEqual(["completed"]);
    expect(finalizedAtTurnEnd).toBe(1);
  });
});
