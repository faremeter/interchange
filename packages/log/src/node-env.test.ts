import { expect, test } from "bun:test";
import path from "node:path";

test("a bundler that defines NODE_ENV replaces the read", async () => {
  const built = await Bun.build({
    entrypoints: [path.join(import.meta.dir, "node-env.ts")],
    define: { "process.env.NODE_ENV": JSON.stringify("production") },
    target: "browser",
  });
  const [output] = built.outputs;
  if (output === undefined) throw new Error("the bundle has no output");

  // Nothing is left to read at run time, so the define decides.
  expect(await output.text()).not.toContain("process");
});
