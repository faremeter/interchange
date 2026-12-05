import { describe, expect, test } from "bun:test";
import { type } from "arktype";

import { ContentBlock, MediaSource } from "./conversation";
import { formatSafetyRatingText } from "./format-safety-rating";
import { InferenceEvent } from "./inference-events";

describe("MediaSource validator", () => {
  test("accepts a well-formed base64 source", () => {
    const result = MediaSource({
      kind: "base64",
      mimeType: "image/png",
      data: "aGVsbG8=",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a well-formed file-reference source", () => {
    const result = MediaSource({
      kind: "file-reference",
      mimeType: "application/pdf",
      reference: "file_abc123",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a base64 source missing mimeType", () => {
    const result = MediaSource({ kind: "base64", data: "aGVsbG8=" });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a base64 source missing data", () => {
    const result = MediaSource({ kind: "base64", mimeType: "image/png" });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a file-reference source missing mimeType", () => {
    const result = MediaSource({
      kind: "file-reference",
      reference: "file_abc",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a file-reference source missing reference", () => {
    const result = MediaSource({
      kind: "file-reference",
      mimeType: "image/png",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("accepts a well-formed url source", () => {
    const result = MediaSource({
      kind: "url",
      mimeType: "image/png",
      url: "https://example.com/img.png",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a url source missing mimeType", () => {
    const result = MediaSource({
      kind: "url",
      url: "https://example.com/img.png",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a url source missing url", () => {
    const result = MediaSource({
      kind: "url",
      mimeType: "image/png",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects an unknown kind", () => {
    const result = MediaSource({
      kind: "data-uri",
      mimeType: "image/png",
      data: "aGVsbG8=",
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("ImageBlock shape on ContentBlock", () => {
  test("accepts an image block with a base64 source", () => {
    const result = ContentBlock({
      type: "image",
      source: { kind: "base64", mimeType: "image/png", data: "aGVsbG8=" },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts an image block with a file-reference source", () => {
    const result = ContentBlock({
      type: "image",
      source: {
        kind: "file-reference",
        mimeType: "application/pdf",
        reference: "file_abc",
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects the legacy flat shape (mimeType/data without source)", () => {
    const result = ContentBlock({
      type: "image",
      mimeType: "image/png",
      data: "aGVsbG8=",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects an image block without a source", () => {
    const result = ContentBlock({ type: "image" });
    expect(result instanceof type.errors).toBe(true);
  });

  test("accepts an image inside a tool_result content array", () => {
    const result = ContentBlock({
      type: "tool_result",
      callId: "call_abc",
      content: [
        { type: "text", text: "the screenshot:" },
        {
          type: "image",
          source: { kind: "base64", mimeType: "image/png", data: "aGVsbG8=" },
        },
      ],
    });
    expect(result instanceof type.errors).toBe(false);
  });
});

describe("AudioBlock / VideoBlock / DocumentBlock variants on ContentBlock", () => {
  test.each([
    ["audio", "audio/wav", "UklGRg=="],
    ["video", "video/mp4", "AAAAGGZ0eXA="],
    ["document", "application/pdf", "JVBERi0="],
  ])("accepts a %s block with a base64 source", (kind, mimeType, data) => {
    const result = ContentBlock({
      type: kind,
      source: { kind: "base64", mimeType, data },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test.each([
    ["audio", "audio/wav"],
    ["video", "video/mp4"],
    ["document", "application/pdf"],
  ])("accepts a %s block with a file-reference source", (kind, mimeType) => {
    const result = ContentBlock({
      type: kind,
      source: { kind: "file-reference", mimeType, reference: "file_abc" },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test.each(["audio", "video", "document"])(
    "rejects a %s block without a source",
    (kind) => {
      const result = ContentBlock({ type: kind });
      expect(result instanceof type.errors).toBe(true);
    },
  );

  test.each(["audio", "video", "document"])(
    "rejects a %s block with the legacy flat shape (mimeType/data, no source)",
    (kind) => {
      const result = ContentBlock({
        type: kind,
        mimeType: "application/octet-stream",
        data: "aGVsbG8=",
      });
      expect(result instanceof type.errors).toBe(true);
    },
  );

  test.each([
    ["audio", "audio/wav", "UklGRg=="],
    ["video", "video/mp4", "AAAAGGZ0eXA="],
    ["document", "application/pdf", "JVBERi0="],
  ])(
    "accepts a %s block (base64) inside a tool_result content array",
    (kind, mimeType, data) => {
      const result = ContentBlock({
        type: "tool_result",
        callId: "call_xyz",
        content: [
          { type: "text", text: "the payload:" },
          { type: kind, source: { kind: "base64", mimeType, data } },
        ],
      });
      expect(result instanceof type.errors).toBe(false);
    },
  );

  test.each([
    ["audio", "audio/wav", "file_audio"],
    ["video", "video/mp4", "file_video"],
    ["document", "application/pdf", "file_doc"],
  ])(
    "accepts a %s block (file-reference) inside a tool_result content array",
    (kind, mimeType, reference) => {
      const result = ContentBlock({
        type: "tool_result",
        callId: "call_xyz",
        content: [
          { type: "text", text: "the payload:" },
          {
            type: kind,
            source: { kind: "file-reference", mimeType, reference },
          },
        ],
      });
      expect(result instanceof type.errors).toBe(false);
    },
  );
});

describe("CitationBlock", () => {
  test("accepts a minimal citation with a uri source", () => {
    const result = ContentBlock({
      type: "citation",
      citedText: "the answer is 42",
      source: { uri: "https://example.com/article", title: "Article" },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a citation with a documentRef source", () => {
    const result = ContentBlock({
      type: "citation",
      citedText: "per the report",
      source: { documentRef: { index: 0 }, title: "Q3.pdf" },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a citation with both location and textOffset", () => {
    const result = ContentBlock({
      type: "citation",
      citedText: "Martinis.",
      source: { uri: "https://example.com/" },
      location: { kind: "char", start: 100, end: 109 },
      textOffset: { start: 99, end: 108 },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test.each(["page", "char", "content-block"] as const)(
    "accepts a citation with location kind=%s",
    (kind) => {
      const result = ContentBlock({
        type: "citation",
        citedText: "x",
        source: { uri: "https://example.com/" },
        location: { kind, start: 1, end: 2 },
      });
      expect(result instanceof type.errors).toBe(false);
    },
  );

  test("rejects a citation with an unknown location kind", () => {
    const result = ContentBlock({
      type: "citation",
      citedText: "x",
      source: { uri: "https://example.com/" },
      location: { kind: "span", start: 1, end: 2 },
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a citation missing citedText", () => {
    const result = ContentBlock({
      type: "citation",
      source: { uri: "https://example.com/" },
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a citation missing source", () => {
    const result = ContentBlock({ type: "citation", citedText: "x" });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a citation block inside a tool_result content array", () => {
    // tool_result.content is deliberately narrow; citations annotate
    // model output, not tool output.
    const result = ContentBlock({
      type: "tool_result",
      callId: "call_abc",
      content: [
        {
          type: "citation",
          citedText: "x",
          source: { uri: "https://example.com/" },
        },
      ],
    });
    expect(result instanceof type.errors).toBe(true);
  });
});

describe("SafetyRatingBlock", () => {
  // Captured Gemini shape (2026-07-28): promptFeedback.blockReason only.
  test("accepts a block with the captured PROHIBITED_CONTENT reason", () => {
    const result = ContentBlock({
      type: "safety_rating",
      blockReason: "PROHIBITED_CONTENT",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a safety_rating block missing blockReason", () => {
    const result = ContentBlock({ type: "safety_rating" });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects an empty blockReason", () => {
    const result = ContentBlock({
      type: "safety_rating",
      blockReason: "",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a safety_rating block inside a tool_result content array", () => {
    const result = ContentBlock({
      type: "tool_result",
      callId: "call_abc",
      content: [{ type: "safety_rating", blockReason: "PROHIBITED_CONTENT" }],
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("formatSafetyRatingText owns the display string", () => {
    expect(
      formatSafetyRatingText({
        type: "safety_rating",
        blockReason: "PROHIBITED_CONTENT",
      }),
    ).toBe("Request blocked: PROHIBITED_CONTENT");
  });
});

describe("CodeExecutionRequestBlock and CodeExecutionResultBlock", () => {
  test("accepts a minimal code_execution_request", () => {
    const result = ContentBlock({
      type: "code_execution_request",
      id: "srvtoolu_01",
      code: "print('hi')",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a code_execution_request with a language hint", () => {
    const result = ContentBlock({
      type: "code_execution_request",
      id: "srvtoolu_01",
      code: "print('hi')",
      language: "python",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a code_execution_request missing id", () => {
    const result = ContentBlock({
      type: "code_execution_request",
      code: "print('hi')",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a code_execution_request missing code", () => {
    const result = ContentBlock({
      type: "code_execution_request",
      id: "srvtoolu_01",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test.each(["ok", "error", "aborted", "timeout"] as const)(
    "accepts a code_execution_result with status=%s",
    (status) => {
      const result = ContentBlock({
        type: "code_execution_result",
        requestId: "srvtoolu_01",
        status,
      });
      expect(result instanceof type.errors).toBe(false);
    },
  );

  test("accepts a code_execution_result with all optional fields populated", () => {
    const result = ContentBlock({
      type: "code_execution_result",
      requestId: "srvtoolu_01",
      status: "ok",
      stdout: "144\n",
      stderr: "",
      returnCode: 0,
      providerOutcome: "OUTCOME_OK",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts a code_execution_result with abortReason on an aborted run", () => {
    const result = ContentBlock({
      type: "code_execution_result",
      requestId: "srvtoolu_01",
      status: "aborted",
      abortReason: "execution time exceeded the 30s limit",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a code_execution_result missing requestId", () => {
    const result = ContentBlock({
      type: "code_execution_result",
      status: "ok",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a code_execution_result with an unknown status value", () => {
    const result = ContentBlock({
      type: "code_execution_result",
      requestId: "srvtoolu_01",
      status: "unknown",
    });
    expect(result instanceof type.errors).toBe(true);
  });

  test("rejects a code_execution_request or _result inside tool_result content", () => {
    // tool_result.content is deliberately narrow; server-side code
    // execution has a distinct lifecycle from the user-tool round-trip.
    const requestInTool = ContentBlock({
      type: "tool_result",
      callId: "call_abc",
      content: [
        { type: "code_execution_request", id: "srvtoolu_01", code: "x" },
      ],
    });
    expect(requestInTool instanceof type.errors).toBe(true);

    const resultInTool = ContentBlock({
      type: "tool_result",
      callId: "call_abc",
      content: [
        {
          type: "code_execution_result",
          requestId: "srvtoolu_01",
          status: "ok",
        },
      ],
    });
    expect(resultInTool instanceof type.errors).toBe(true);
  });
});

describe("RedactedThinkingBlock and inference.thinking.redacted event", () => {
  test("accepts a minimal redacted_thinking block", () => {
    const result = ContentBlock({
      type: "redacted_thinking",
      data: "EncryptedOpaqueBlobAAAA==",
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects a redacted_thinking block missing data", () => {
    const result = ContentBlock({ type: "redacted_thinking" });
    expect(result instanceof type.errors).toBe(true);
  });

  test("accepts an inference.thinking.redacted event wrapping the block", () => {
    const result = InferenceEvent({
      type: "inference.thinking.redacted",
      seq: 3,
      data: {
        redactedThinking: {
          type: "redacted_thinking",
          data: "EncryptedOpaqueBlobAAAA==",
        },
        index: 1,
      },
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("rejects an inference.thinking.redacted event with a malformed payload", () => {
    const result = InferenceEvent({
      type: "inference.thinking.redacted",
      seq: 3,
      data: { redactedThinking: { type: "redacted_thinking" } },
    });
    expect(result instanceof type.errors).toBe(true);
  });
});
