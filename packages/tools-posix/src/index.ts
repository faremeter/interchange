import { statSync } from "node:fs";
import type { BaseEnv } from "@intx/agent/authoring";
import type { BlobReader } from "@intx/types/blob-reader";
import type { ToolRunner, ToolDefinition } from "@intx/types/tool-execution";
import { TOOL_DEFINITIONS, makeHandlerRegistry } from "./registry";
import {
  composeMiddleware,
  type Middleware,
  type ToolPlugin,
  type ToolHandler,
} from "./plugin";

export type { EditFileArgs } from "./edit-file";
export type { GrepArgs } from "./grep";
export type { ReadFileArgs } from "./read-file";
export type { SearchFilesArgs } from "./search-files";
export type { RunShellArgs } from "./run-shell";
export type { WriteFileArgs } from "./write-file";

export type { Middleware, ToolHandler, ToolPlugin, ExtraTool } from "./plugin";
export { composeMiddleware } from "./plugin";
export { TOOL_NAMES } from "./registry";

/**
 * Env contract for the posix sidecar bundle. `toolCwd` is the working
 * tree the posix filesystem tools operate on: read, write, edit, shell,
 * search, and grep resolve relative paths against it.
 *
 * It is independent of the `BaseEnv` `workdir` lock and storage
 * boundary. Two agents may share one `toolCwd` while holding distinct
 * `workdir` values; the posix tools apply no lock to `toolCwd`, so
 * concurrent writes to a shared tree are the caller's corruption risk
 * to own.
 */
export interface PosixToolEnv extends BaseEnv {
  toolCwd: string;
}

export interface PosixToolsOptions {
  cwd: string;
  plugins?: ToolPlugin[];
  /**
   * Optional blob reader used to resolve `tool-output:///{callId}` URIs passed
   * to the read tool. When omitted, attempting to read a `tool-output:` URI
   * throws a clear error; filesystem reads are unaffected.
   */
  blobReader?: BlobReader;
}

export interface PosixTools extends ToolRunner {
  readonly definitions: ToolDefinition[];
  dispose(): Promise<void>;
}

export function createPosixTools(opts: PosixToolsOptions): PosixTools {
  try {
    const stat = statSync(opts.cwd);
    if (!stat.isDirectory()) {
      throw new Error(`cwd is not a directory: ${opts.cwd}`);
    }
  } catch (err) {
    if (err instanceof Error && "code" in err && err.code === "ENOENT") {
      throw new Error(`cwd does not exist: ${opts.cwd}`);
    }
    throw err;
  }

  const handlers = makeHandlerRegistry({
    cwd: opts.cwd,
    ...(opts.blobReader !== undefined ? { blobReader: opts.blobReader } : {}),
  });

  const definitions = [...TOOL_DEFINITIONS];
  const middleware: Middleware[] = [];
  const disposers: (() => Promise<void>)[] = [];

  for (const plugin of opts.plugins ?? []) {
    for (const t of plugin.tools ?? []) {
      if (handlers.has(t.definition.name)) {
        throw new Error(
          `plugin registers tool "${t.definition.name}" which is already registered`,
        );
      }
      definitions.push(t.definition);
      handlers.set(t.definition.name, t.handler);
    }
    if (plugin.middleware !== undefined) middleware.push(plugin.middleware);
    if (plugin.dispose !== undefined) disposers.push(plugin.dispose);
  }

  const base: ToolHandler = async (call, signal) => {
    const handler = handlers.get(call.name);
    if (handler === undefined) {
      return {
        callId: call.id,
        content: `unknown tool: ${call.name}`,
        isError: true,
      };
    }
    return handler(call, signal);
  };

  const composed = composeMiddleware(middleware, base);

  let disposed = false;

  return {
    definitions,
    async run(call, signal) {
      try {
        return await composed(call, signal);
      } catch (err) {
        const message =
          err instanceof Error ? err.message : `unknown error: ${String(err)}`;
        return { callId: call.id, content: message, isError: true };
      }
    },
    async dispose() {
      if (disposed) return;
      disposed = true;
      const errors: unknown[] = [];
      for (const cb of [...disposers].reverse()) {
        try {
          await cb();
        } catch (err) {
          errors.push(err);
        }
      }
      if (errors.length > 0) {
        throw new AggregateError(
          errors,
          "one or more plugin dispose callbacks failed",
        );
      }
    },
  };
}
