import { expect, test } from "bun:test";
import { mkdtemp, rm, writeFile } from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import vm from "node:vm";

const logEntry = path.join(import.meta.dir, "index.ts");

// Bundle the log package for the browser and run it in a context with no
// `process` global, as on workerd without Node compatibility.
async function runWithoutProcess(
  define: Record<string, string> = {},
): Promise<string[]> {
  const dir = await mkdtemp(path.join(os.tmpdir(), "log-processless-"));
  try {
    const entry = path.join(dir, "entry.ts");
    await writeFile(
      entry,
      `import { setup, getLogger } from ${JSON.stringify(logEntry)};
       globalThis.__done = (async () => {
         await setup();
         getLogger(["probe"]).debug("debug line");
       })();`,
    );
    // Without a define of its own, Bun inlines the building process's
    // NODE_ENV, so the bundle would never read `process` at all.
    const built = await Bun.build({
      entrypoints: [entry],
      target: "browser",
      format: "iife",
      define: { "process.env.NODE_ENV": "process.env.NODE_ENV", ...define },
    });
    if (!built.success) throw new AggregateError(built.logs, "build failed");
    const [output] = built.outputs;
    if (output === undefined) throw new Error("the bundle has no output");

    const lines: string[] = [];
    const sink = (...args: unknown[]) => {
      lines.push(args.map(String).join(" "));
    };
    const context = vm.createContext({
      console: {
        debug: sink,
        info: sink,
        log: sink,
        warn: sink,
        error: sink,
        trace: sink,
      },
      TextEncoder,
      TextDecoder,
      setTimeout,
      clearTimeout,
      queueMicrotask,
      AbortController,
      AbortSignal,
      EventTarget,
      Event,
      performance,
    });
    vm.runInContext(await output.text(), context);
    // The bundle's promise belongs to the context's realm, so it is awaited
    // as a thenable rather than checked with `instanceof Promise`.
    const done: unknown = Reflect.get(context, "__done");
    if (typeof done !== "object" || done === null || !("then" in done)) {
      throw new Error("the bundle did not start setup");
    }
    await done;
    return lines;
  } finally {
    await rm(dir, { recursive: true, force: true });
  }
}

test("setup runs on a host with no process global, in development mode", async () => {
  const lines = await runWithoutProcess();

  expect(lines.some((line) => line.includes("debug line"))).toBe(true);
});

test("a bundler-defined production NODE_ENV selects production mode on a host with no process", async () => {
  const lines = await runWithoutProcess({
    "process.env.NODE_ENV": JSON.stringify("production"),
  });

  // Production logs at info, so the debug line is dropped.
  expect(lines.some((line) => line.includes("debug line"))).toBe(false);
});
