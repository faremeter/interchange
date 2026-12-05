import { describe, expect, test } from "bun:test";
import { type } from "arktype";

import { InferenceEvent, parseInferenceEvent } from "./inference-events";

describe("parseInferenceEvent turn and gate events", () => {
  test("accepts a turn that ended abandoned", () => {
    const parsed = parseInferenceEvent({
      type: "reactor.turn.ended",
      seq: 1,
      data: { turnId: "t1", outcome: "abandoned" },
    });
    expect(parsed instanceof type.errors).toBe(false);
  });

  test("accepts a gate cleared because its turn was abandoned", () => {
    const parsed = parseInferenceEvent({
      type: "reactor.gate.cleared",
      seq: 1,
      data: { gateId: "g1", reason: "abandoned" },
    });
    expect(parsed instanceof type.errors).toBe(false);
  });

  test("rejects a joined end with no joined turn", () => {
    const parsed = parseInferenceEvent({
      type: "reactor.turn.ended",
      seq: 1,
      data: { turnId: "t1", outcome: "joined" },
    });
    expect(parsed instanceof type.errors).toBe(true);
  });
});

describe("inference.citation event", () => {
  test("accepts an inference.citation event wrapping a CitationBlock", () => {
    const result = InferenceEvent({
      type: "inference.citation",
      seq: 7,
      data: {
        citation: {
          type: "citation",
          citedText: "the answer is 42",
          source: { uri: "https://example.com/" },
          location: { kind: "char", start: 0, end: 16 },
          textOffset: { start: 0, end: 16 },
        },
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects an inference.citation event missing the citation payload", () => {
    const result = InferenceEvent({
      type: "inference.citation",
      seq: 7,
      data: {},
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects an inference.citation event with a malformed citation", () => {
    const result = InferenceEvent({
      type: "inference.citation",
      seq: 7,
      data: { citation: { type: "citation", citedText: "x" } },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("inference.safety_rating event", () => {
  test("accepts an inference.safety_rating event wrapping a SafetyRatingBlock", () => {
    const result = InferenceEvent({
      type: "inference.safety_rating",
      seq: 3,
      data: {
        safetyRating: {
          type: "safety_rating",
          blockReason: "PROHIBITED_CONTENT",
        },
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects an inference.safety_rating event missing the payload", () => {
    const result = InferenceEvent({
      type: "inference.safety_rating",
      seq: 3,
      data: {},
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("inference.code_execution.* events", () => {
  test("accepts a start event wrapping a CodeExecutionRequestBlock", () => {
    const result = InferenceEvent({
      type: "inference.code_execution.start",
      seq: 4,
      data: {
        request: {
          type: "code_execution_request",
          id: "srvtoolu_01",
          code: "print('hi')",
          language: "python",
        },
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a delta event with a code fragment", () => {
    const result = InferenceEvent({
      type: "inference.code_execution.delta",
      seq: 5,
      data: { requestId: "srvtoolu_01", codeFragment: "print(" },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a result event wrapping a CodeExecutionResultBlock", () => {
    const result = InferenceEvent({
      type: "inference.code_execution.result",
      seq: 6,
      data: {
        result: {
          type: "code_execution_result",
          requestId: "srvtoolu_01",
          status: "ok",
          stdout: "hi\n",
          returnCode: 0,
        },
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a code_execution event with a malformed payload", () => {
    const result = InferenceEvent({
      type: "inference.code_execution.start",
      seq: 4,
      data: { request: { type: "code_execution_request", id: "x" } },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("optional index on delta event variants", () => {
  const partial = { text: "" };

  const cases: { name: string; type: string; data: Record<string, unknown> }[] =
    [
      {
        name: "inference.text.delta",
        type: "inference.text.delta",
        data: { token: "x", partial },
      },
      {
        name: "inference.thinking.delta",
        type: "inference.thinking.delta",
        data: { token: "x", partial },
      },
      {
        name: "inference.block.signature",
        type: "inference.block.signature",
        data: { signature: "sig_abc" },
      },
      {
        name: "inference.tool_call.start",
        type: "inference.tool_call.start",
        data: { callId: "call_1", name: "fn", partial },
      },
      {
        name: "inference.tool_call.delta",
        type: "inference.tool_call.delta",
        data: { callId: "call_1", argumentFragment: "{", partial },
      },
      {
        name: "inference.tool_call.end",
        type: "inference.tool_call.end",
        data: { callId: "call_1", name: "fn", arguments: {}, partial },
      },
    ];

  for (const c of cases) {
    test(`${c.name} accepts an optional index field`, () => {
      const result = InferenceEvent({
        type: c.type,
        seq: 1,
        data: { ...c.data, index: 3 },
      });
      expect(result instanceof type.errors).toBe(false);
    });
  }

  test("two text.delta events with different indices round-trip distinctly", () => {
    // Locks the per-block semantic: index 0 and index 1 are distinct
    // blocks, not aliases for "same buffer."
    const e0 = InferenceEvent({
      type: "inference.text.delta",
      seq: 1,
      data: { token: "hello", partial, index: 0 },
    });
    const e1 = InferenceEvent({
      type: "inference.text.delta",
      seq: 2,
      data: { token: "world", partial, index: 1 },
    });
    expect(e0 instanceof type.errors).toBe(false);
    expect(e1 instanceof type.errors).toBe(false);
    if (e0 instanceof type.errors || e1 instanceof type.errors) return;
    if (e0.type !== "inference.text.delta") {
      throw new Error("e0 narrowed incorrectly");
    }
    if (e1.type !== "inference.text.delta") {
      throw new Error("e1 narrowed incorrectly");
    }
    expect(e0.data.index).toBe(0);
    expect(e1.data.index).toBe(1);
  });

  test("rejects a malformed (non-number) index value", () => {
    const result = InferenceEvent({
      type: "inference.text.delta",
      seq: 1,
      data: { token: "x", partial, index: "two" },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("inference.image_output event", () => {
  test("accepts an event wrapping an ImageBlock with a base64 source", () => {
    const result = InferenceEvent({
      type: "inference.image_output",
      seq: 8,
      data: {
        image: {
          type: "image",
          source: {
            kind: "base64",
            mimeType: "image/png",
            data: "iVBORw0KGgo=",
          },
        },
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts an event with an index field", () => {
    const result = InferenceEvent({
      type: "inference.image_output",
      seq: 8,
      data: {
        image: {
          type: "image",
          source: {
            kind: "base64",
            mimeType: "image/png",
            data: "iVBORw0KGgo=",
          },
        },
        index: 1,
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts an event wrapping an ImageBlock with a file-reference", () => {
    const result = InferenceEvent({
      type: "inference.image_output",
      seq: 8,
      data: {
        image: {
          type: "image",
          source: {
            kind: "file-reference",
            mimeType: "image/png",
            reference: "file_generated",
          },
        },
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects an event missing the image payload", () => {
    const result = InferenceEvent({
      type: "inference.image_output",
      seq: 8,
      data: {},
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects an event with a malformed image block", () => {
    const result = InferenceEvent({
      type: "inference.image_output",
      seq: 8,
      data: {
        image: {
          type: "image",
          // Missing `source` field.
        },
      },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});
