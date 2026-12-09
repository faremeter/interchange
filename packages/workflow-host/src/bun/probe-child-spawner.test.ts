import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { createBunProbeChildSpawner } from "./probe-child-spawner";

let tmpRoot: string;

beforeAll(async () => {
  tmpRoot = await fs.mkdtemp(path.join(os.tmpdir(), "intx-probe-spawner-"));
});

afterAll(async () => {
  await fs.rm(tmpRoot, { recursive: true, force: true });
});

async function writeShellChild(name: string, body: string): Promise<string> {
  const file = path.join(tmpRoot, `${name}.sh`);
  await fs.writeFile(file, `#!/bin/sh\n${body}\n`, "utf-8");
  await fs.chmod(file, 0o755);
  return file;
}

describe("createBunProbeChildSpawner", () => {
  test("pipes the child's stdout and gives it exactly the env it is given", async () => {
    const binaryPath = await writeShellChild(
      "print-env",
      'echo "${PROBE_MARKER:-unset} ${HOME:-unset}"',
    );

    const handle = createBunProbeChildSpawner(binaryPath)({
      env: { PROBE_MARKER: "set" },
    });

    expect(await new Response(handle.stdout).text()).toBe("set unset\n");
    expect(await handle.exited).toBe(0);
  });

  // Bun resolves `exited` for a child a signal ended as 128 plus the signal
  // number, so each case shows which signal reached the child.
  test.each([
    ["a signal name", "SIGINT", 130],
    ["a signal number", 9, 137],
    ["no signal, as SIGTERM", undefined, 143],
  ] as const)("sends %s to the child", async (_label, signal, code) => {
    const binaryPath = await writeShellChild("wait", "exec /bin/sleep 60");
    const handle = createBunProbeChildSpawner(binaryPath)({ env: {} });

    handle.kill(signal);

    expect(await handle.exited).toBe(code);
  });

  test("rejects an empty binary path", () => {
    expect(() => createBunProbeChildSpawner("")).toThrow("binaryPath");
  });
});
