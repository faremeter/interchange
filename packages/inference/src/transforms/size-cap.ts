// Tool-result size-cap transform.
//
// When a tool result's content exceeds `maxChars`, the full bytes become a
// blob that the reactor writes, and the inline result is replaced with the
// first `maxChars` characters plus a marker pointing at the spill via a
// `tool-output:///{key}` URI, where the key is the bytes' content hash. The
// `read_file` tool resolves the URI through its `BlobReader` capability.
//
// Within-cap results pass through unchanged (no blob is written) but still
// produce a `TransformRecord` so the cycle record captures every invocation.

import { toolOutputKey } from "@intx/types/blob-reader";
import type {
  StrategyContext,
  StrategyResult,
  ToolResultTransform,
} from "@intx/types/context-strategy";
import type { ToolResult } from "@intx/types/tool-execution";

const SIZE_CAP_VERSION = "1";
const SIZE_CAP_NAME = "size-cap";

export type SizeCapTransformOptions = {
  maxChars: number;
};

/**
 * Create a `ToolResultTransform` that caps inline tool result content at
 * `maxChars` characters. An oversized result becomes a blob keyed by its
 * content hash, and the inline content becomes a truncated marker referencing
 * the spill by `tool-output:///{key}` URI.
 */
export function createSizeCapTransform(
  options: SizeCapTransformOptions,
): ToolResultTransform {
  const { maxChars } = options;
  if (!Number.isFinite(maxChars) || maxChars <= 0) {
    throw new Error(
      `createSizeCapTransform: maxChars must be a positive finite number, got ${String(maxChars)}`,
    );
  }

  return {
    name: SIZE_CAP_NAME,
    version: SIZE_CAP_VERSION,
    async apply(
      input: { call: { id: string; name: string }; result: ToolResult },
      _ctx: StrategyContext,
    ): Promise<StrategyResult<ToolResult>> {
      const { call, result } = input;
      const text =
        typeof result.content === "string"
          ? result.content
          : JSON.stringify(result.content);

      if (text.length <= maxChars) {
        return {
          output: result,
          record: {
            strategy: SIZE_CAP_NAME,
            version: SIZE_CAP_VERSION,
            parameters: { maxChars },
            reason: "within-cap",
            decisions: { callId: call.id, length: text.length },
          },
        };
      }

      const bytes = new TextEncoder().encode(text);
      const spillKey = await toolOutputKey(bytes);
      const omitted = text.length - maxChars;
      const kept = text.slice(0, maxChars);
      const spillURI = `tool-output:///${spillKey}`;
      const marker =
        `${kept}\n[Tool output truncated: omitted ${String(omitted)} chars. ` +
        `Full output available at ${spillURI} -- use read_file with that URI to see the rest.]`;

      const output: ToolResult = {
        ...result,
        content: marker,
      };

      return {
        output,
        record: {
          strategy: SIZE_CAP_NAME,
          version: SIZE_CAP_VERSION,
          parameters: { maxChars },
          reason: "exceeded-cap",
          decisions: {
            callId: call.id,
            originalLength: text.length,
            kept: maxChars,
            spillKey,
            spillURI,
          },
        },
        blobs: [
          {
            key: spillKey,
            bytes,
            contentType: "text/plain",
          },
        ],
      };
    },
  };
}
