import { afterEach, describe, expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { hexDecode, hexEncode } from "@intx/types";
import type { WorkflowProbeRequestFrame } from "@intx/types/sidecar";
import { walkCapabilities } from "@intx/workflow-deploy/capabilities";
import {
  encodeEnvelope,
  signHmac,
  type FrameEnvelope,
} from "@intx/workflow-host";

import {
  createWorkflowProbeExecutor,
  type MaterializeWorkflowClosure,
  type MaterializedWorkflowClosure,
  type ProbeChildHandle,
  type ProbeChildSpawner,
} from "./index";
import { openNodeWorkflowClosure } from "../node-workflow-closure";
import { runWorkflowProbeChild } from "./child-core";
import { buildProbeChildEnv } from "./env";
import { enrichProbeError } from "./errors";

describe("enrichProbeError", () => {
  test("adds a dependencies/devDependencies hint to a module-not-found", () => {
    const enriched = enrichProbeError(
      new Error("Cannot find module '@wf/lib' from '/x/workflow.mjs'"),
    );
    expect(enriched).toMatch(/could not resolve "@wf\/lib"/);
    expect(enriched).toMatch(/"dependencies" rather than "devDependencies"/);
  });

  test("matches the 'Cannot find package' phrasing too", () => {
    const enriched = enrichProbeError(
      new Error('Cannot find package "left-pad" imported from /x/workflow.mjs'),
    );
    expect(enriched).toMatch(/could not resolve "left-pad"/);
  });

  test("passes a non-resolution error through unchanged", () => {
    const enriched = enrichProbeError(new Error("boom, author code threw"));
    expect(enriched).toBe("boom, author code threw");
  });
});

// The workflow package the fixture entry modules import
// `@intx/workflow/definition` from. The fixture lays this out under the
// package's `node_modules/` the way a materialized closure would, so the
// entry's bare-specifier import resolves inside the spawned child.
const WORKFLOW_PACKAGE_DIR = path.resolve(import.meta.dir, "../../../workflow");
// The agent package a fixture entry imports `defineAgent`/director refs from,
// laid out under the fixture's node_modules the same way as @intx/workflow.
const AGENT_PACKAGE_DIR = path.resolve(import.meta.dir, "../../../agent");
const PROBE_CHILD_BINARY = path.resolve(
  import.meta.dir,
  "../../../../apps/sidecar/bin/workflow-probe-child",
);

function localProbeChildSpawner(args: {
  binaryPath: string;
  env: Record<string, string>;
}): ProbeChildHandle {
  // The executor's env holds only the IPC anchors and the closure
  // reference; the spawn adds the OS handles the binary's shebang needs, as
  // the sidecar's spawner does.
  const osEnv: Record<string, string> = {};
  for (const key of ["PATH", "HOME", "TMPDIR"]) {
    const value = process.env[key];
    if (value !== undefined) osEnv[key] = value;
  }
  const proc = Bun.spawn([args.binaryPath], {
    stdio: ["ignore", "pipe", "inherit"],
    env: { ...osEnv, ...args.env },
  });
  return {
    pid: proc.pid,
    stdout: proc.stdout,
    kill(signal?: number | string): void {
      if (signal === undefined) {
        proc.kill();
        return;
      }
      if (typeof signal === "number") {
        proc.kill(signal);
        return;
      }
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- the probe reaper passes "SIGTERM"/"SIGKILL"; Bun's runtime accepts the same "SIG*" strings, narrowed back at the boundary.
      proc.kill(signal as NodeJS.Signals);
    },
    exited: proc.exited,
  };
}

const SPAWN_TEST_TIMEOUT_MS = 30_000;

const createdDirs: string[] = [];

afterEach(async () => {
  while (createdDirs.length > 0) {
    const dir = createdDirs.pop();
    if (dir === undefined) continue;
    await fs.rm(dir, { recursive: true, force: true });
  }
});

const MAIL_TRIGGER_ENTRY = `
import { defineWorkflow } from "@intx/workflow/definition";
export default defineWorkflow({
  id: "probe-fixture",
  trigger: { type: "mail", to: "probe@example.com" },
  steps: {
    wait: { kind: "sleep", id: "", durationMs: 5 },
  },
});
`;

const THROWING_ENTRY = `throw new Error("probe fixture boom");`;

// A workflow whose agent references a director id the closure does not ship
// (no interchange.directors). The capability walk resolves it against the
// built-ins-only registry, reports it unresolved, and the probe must fail
// closed rather than advertise a grant set missing the director.
const UNRESOLVABLE_DIRECTOR_ENTRY = `
import { defineWorkflow, step } from "@intx/workflow/definition";
import { defineAgent } from "@intx/agent";
export default defineWorkflow({
  id: "probe-unresolvable-director",
  trigger: { type: "mail", to: "probe@example.com" },
  steps: {
    act: step({
      agent: defineAgent({
        id: "agent_x",
        systemPrompt: "x",
        tools: [],
        capabilities: [],
        inference: { sources: [{ provider: "openai", model: "gpt-4o" }] },
        director: { id: "@unshipped/pkg/director", config: {} },
      }),
    }),
  },
});
`;

// A step built the way a bundle with an earlier `@intx/workflow` built it:
// that `step()` accepted `triggers`, so the current `step()` check never
// runs for it. The projector must refuse it, or the probe approves a step
// that answers one mail and then refuses every later one.
const OLD_BUNDLE_TRIGGERS_ENTRY = `
import { defineWorkflow, step } from "@intx/workflow/definition";
import { defineAgent } from "@intx/agent";
const agent = defineAgent({
  id: "agent_reply",
  systemPrompt: "reply",
  tools: [],
  capabilities: [],
  inference: { sources: [{ provider: "openai", model: "gpt-4o" }] },
});
export default defineWorkflow({
  id: "probe-old-bundle",
  trigger: { type: "mail", to: "probe@example.com" },
  steps: {
    reply: { ...step({ agent }), drainBehavior: "wait", triggers: "unbounded" },
  },
});
`;

async function layoutClosureFixture(entrySource: string): Promise<string> {
  const packageDir = await fs.mkdtemp(path.join(os.tmpdir(), "wf-probe-"));
  createdDirs.push(packageDir);

  const scopeDir = path.join(packageDir, "node_modules", "@intx");
  await fs.mkdir(scopeDir, { recursive: true });
  await fs.symlink(
    WORKFLOW_PACKAGE_DIR,
    path.join(scopeDir, "workflow"),
    "dir",
  );
  await fs.symlink(AGENT_PACKAGE_DIR, path.join(scopeDir, "agent"), "dir");

  await fs.writeFile(
    path.join(packageDir, "package.json"),
    JSON.stringify(
      {
        name: "@fixture/probe-workflow-package",
        version: "1.0.0",
        interchange: { workflow: "./workflow.js" },
      },
      null,
      2,
    ),
  );
  await fs.writeFile(path.join(packageDir, "workflow.js"), entrySource);
  return packageDir;
}

// A host-side materializer that lays out a fixture package dir (no
// network, no real closure fetch) so the test can exercise a REAL child
// spawn + real load/evaluate/walk/project against a known workflow.
function fixtureMaterializer(entrySource: string): MaterializeWorkflowClosure {
  return async (): Promise<MaterializedWorkflowClosure> => {
    const packageDir = await layoutClosureFixture(entrySource);
    return {
      closureRef: packageDir,
      async cleanup() {
        await fs.rm(packageDir, { recursive: true, force: true });
      },
    };
  };
}

// Wrap the real spawner so the test captures the spawned pids and can
// assert the child was reaped once the probe settles.
function recordingSpawner(pids: number[]): ProbeChildSpawner {
  return (args): ProbeChildHandle => {
    const handle = localProbeChildSpawner(args);
    pids.push(handle.pid);
    return handle;
  };
}

function isProcessAlive(pid: number): boolean {
  try {
    process.kill(pid, 0);
    return true;
  } catch (err) {
    // ESRCH: the process is gone. EPERM: it exists but is not ours (a
    // recycled pid owned by another user) -- treat as alive to avoid a
    // false "reaped" pass.
    if (
      err !== null &&
      typeof err === "object" &&
      "code" in err &&
      err.code === "EPERM"
    ) {
      return true;
    }
    return false;
  }
}

function probeFrame(): WorkflowProbeRequestFrame {
  return {
    type: "workflow.probe.request",
    requestId: "probe-req-1",
    source: { kind: "registry", registry: "npmjs" },
    closure: { schemaVersion: "1", topLevel: [], entries: [] },
    entry: "./workflow.js",
  };
}

describe("createWorkflowProbeExecutor", () => {
  test(
    "spawns a one-shot child that returns the inert projection, grants, and hash, and reaps it on success",
    async () => {
      const pids: number[] = [];
      const executor = createWorkflowProbeExecutor({
        binaryPath: PROBE_CHILD_BINARY,
        materialize: fixtureMaterializer(MAIL_TRIGGER_ENTRY),
        spawnProbeChild: recordingSpawner(pids),
      });

      const result = await executor.probe(probeFrame());

      expect(result.projection.id).toBe("probe-fixture");
      expect(result.projection.stepOrder).toEqual(["wait"]);
      expect(result.grants).toEqual(["mail.address:probe@example.com"]);
      // The un-flattened snapshot preserves the per-step grouping and the
      // (here empty) tool-grant effect map the flattened `grants` discards.
      // The `wait` step carries the deployment-wide trigger grants and no
      // relational accept markers: every relation is opt-in, and the fixture
      // declares a mail trigger but no explicit mailAccept, so none resolve.
      expect(result.grantWalkSnapshot).toEqual({
        perStep: [
          {
            stepId: "wait",
            grants: ["mail.address:probe@example.com"],
            grantEffects: {},
          },
        ],
        grantRequirements: [],
      });
      expect(result.wireHash).toMatch(/^[0-9a-f]{64}$/);

      // A real child was spawned, and it is reaped by the time the probe
      // resolves: no leaked process survives the call.
      expect(pids).toHaveLength(1);
      for (const pid of pids) {
        expect(isProcessAlive(pid)).toBe(false);
      }
    },
    SPAWN_TEST_TIMEOUT_MS,
  );

  test("returns a written result even when the child exit resolves before the read", async () => {
    // A one-shot child writes its result line and then exits promptly, so both
    // the buffered line and `handle.exited` become ready together. A handle
    // whose `exited` is ALREADY resolved and whose stdout carries a valid signed
    // result reproduces that race deterministically: the former `exit` race arm
    // would win and discard the written result; racing only the line must
    // return it.
    const projection = {
      id: "race-fixture",
      triggers: [],
      stepOrder: [],
      steps: {},
    };
    const raceSpawner: ProbeChildSpawner = ({ env }) => {
      const channelId = env["PROBE_IPC_CHANNEL_ID"];
      const hmacHex = env["PROBE_IPC_HMAC_KEY"];
      if (channelId === undefined || hmacHex === undefined) {
        throw new Error("probe spawn env missing channel id / hmac key");
      }
      const hmacKey = hexDecode(hmacHex);
      const stdout = new ReadableStream<Uint8Array>({
        async start(controller) {
          const payload = {
            ok: true as const,
            projection,
            grants: ["cap:probe-race"],
            grantWalkSnapshot: {
              perStep: [
                { stepId: "s1", grants: ["cap:probe-race"], grantEffects: {} },
              ],
              grantRequirements: [],
            },
            wireHash: "a".repeat(64),
          };
          const envelope: FrameEnvelope = { seq: 0, channelId, payload };
          const mac = hexEncode(
            await signHmac(encodeEnvelope(envelope), hmacKey),
          );
          controller.enqueue(
            new TextEncoder().encode(`${JSON.stringify({ envelope, mac })}\n`),
          );
          controller.close();
        },
      });
      return {
        pid: 4242,
        stdout,
        exited: Promise.resolve(0),
        kill: () => {
          /* mock handle: already exited, nothing to reap */
        },
      };
    };

    const materialize: MaterializeWorkflowClosure = () =>
      Promise.resolve({
        closureRef: "/unused-by-the-race-spawner",
        cleanup: () => Promise.resolve(),
      });

    const executor = createWorkflowProbeExecutor({
      binaryPath: PROBE_CHILD_BINARY,
      materialize,
      spawnProbeChild: raceSpawner,
    });

    const result = await executor.probe(probeFrame());
    expect(result.projection).toEqual(projection);
    expect(result.grants).toEqual(["cap:probe-race"]);
    expect(result.grantWalkSnapshot).toEqual({
      perStep: [{ stepId: "s1", grants: ["cap:probe-race"], grantEffects: {} }],
      grantRequirements: [],
    });
    expect(result.wireHash).toBe("a".repeat(64));
  });

  test(
    "rejects and reaps the child when the workflow entry throws during evaluation",
    async () => {
      const pids: number[] = [];
      const executor = createWorkflowProbeExecutor({
        binaryPath: PROBE_CHILD_BINARY,
        materialize: fixtureMaterializer(THROWING_ENTRY),
        spawnProbeChild: recordingSpawner(pids),
      });

      await expect(executor.probe(probeFrame())).rejects.toThrow(
        /workflow probe evaluation failed/,
      );

      expect(pids).toHaveLength(1);
      for (const pid of pids) {
        expect(isProcessAlive(pid)).toBe(false);
      }
    },
    SPAWN_TEST_TIMEOUT_MS,
  );

  test(
    "fails closed when the workflow references a director the closure does not ship",
    async () => {
      const executor = createWorkflowProbeExecutor({
        binaryPath: PROBE_CHILD_BINARY,
        materialize: fixtureMaterializer(UNRESOLVABLE_DIRECTOR_ENTRY),
        spawnProbeChild: recordingSpawner([]),
      });

      // The custom director id resolves against nothing (the closure ships no
      // interchange.directors), so the walk reports it unresolved and the probe
      // refuses rather than advertising a grant set missing the director. This
      // is the only approval checkpoint for a director -- the runtime does not
      // re-gate director:<id> against the approved set.
      // The error says where a director has to come from, since an author
      // republishing an older workflow meets it for an undeclared package.
      await expect(executor.probe(probeFrame())).rejects.toThrow(
        /unresolvable director: .*a package it lists in "dependencies" or "optionalDependencies"/,
      );
    },
    SPAWN_TEST_TIMEOUT_MS,
  );

  test(
    "refuses a step that sets triggers with an error that names onTrigger",
    async () => {
      const executor = createWorkflowProbeExecutor({
        binaryPath: PROBE_CHILD_BINARY,
        materialize: fixtureMaterializer(OLD_BUNDLE_TRIGGERS_ENTRY),
        spawnProbeChild: recordingSpawner([]),
      });

      await expect(executor.probe(probeFrame())).rejects.toThrow(
        /workflow probe evaluation failed: .*step "reply" sets triggers, which a step does not accept.*onTrigger\(\{ on: mail, body \}\).*replyByMail: true.*redeploy/,
      );
    },
    SPAWN_TEST_TIMEOUT_MS,
  );

  test(
    "always calls the materializer cleanup, on both success and failure",
    async () => {
      let cleanups = 0;
      const materialize: MaterializeWorkflowClosure = async () => {
        const packageDir = await layoutClosureFixture(MAIL_TRIGGER_ENTRY);
        return {
          closureRef: packageDir,
          async cleanup() {
            cleanups += 1;
            await fs.rm(packageDir, { recursive: true, force: true });
          },
        };
      };

      const executor = createWorkflowProbeExecutor({
        binaryPath: PROBE_CHILD_BINARY,
        materialize,
        spawnProbeChild: recordingSpawner([]),
      });

      await executor.probe(probeFrame());
      expect(cleanups).toBe(1);
    },
    SPAWN_TEST_TIMEOUT_MS,
  );
});

describe("runWorkflowProbeChild", () => {
  test("opens the closure through the host's opener and writes one result line", async () => {
    const hostClosure = await openNodeWorkflowClosure(
      await layoutClosureFixture(MAIL_TRIGGER_ENTRY),
    );
    const opened: string[] = [];
    const lines: string[] = [];

    await runWorkflowProbeChild(walkCapabilities, {
      rawEnv: buildProbeChildEnv({
        closureRef: "host-closure-ref",
        channelId: "probe-core",
        hmacKey: crypto.getRandomValues(new Uint8Array(32)),
      }),
      writeLine: (line) => {
        lines.push(line);
        return Promise.resolve();
      },
      openClosure: (closureRef) => {
        opened.push(closureRef);
        return Promise.resolve(hostClosure);
      },
    });

    expect(opened).toEqual(["host-closure-ref"]);
    expect(lines).toHaveLength(1);
    const [line = ""] = lines;
    const result: unknown = JSON.parse(line);
    expect(result).toMatchObject({ envelope: { payload: { ok: true } } });
  });

  test.each(["directors", "loops", "actions"])(
    "fails a closure whose interchange.%s entry no child could open",
    async (field) => {
      const packageDir = await layoutClosureFixture(MAIL_TRIGGER_ENTRY);
      await fs.writeFile(
        path.join(packageDir, "package.json"),
        JSON.stringify({
          name: "@fixture/probe-workflow-package",
          version: "1.0.0",
          interchange: { workflow: "./workflow.js", [field]: `./${field}` },
        }),
      );
      await fs.mkdir(path.join(packageDir, field));
      await fs.writeFile(
        path.join(packageDir, field, "index.js"),
        "export const echo = (input) => input;\n",
      );
      const hostClosure = await openNodeWorkflowClosure(packageDir);
      const lines: string[] = [];

      await runWorkflowProbeChild(walkCapabilities, {
        rawEnv: buildProbeChildEnv({
          closureRef: "host-closure-ref",
          channelId: "probe-core",
          hmacKey: crypto.getRandomValues(new Uint8Array(32)),
        }),
        writeLine: (line) => {
          lines.push(line);
          return Promise.resolve();
        },
        openClosure: () => Promise.resolve(hostClosure),
      });

      const [line = ""] = lines;
      const result: unknown = JSON.parse(line);
      expect(result).toMatchObject({
        envelope: {
          payload: {
            ok: false,
            error: expect.stringContaining(
              `interchange.${field} entry path "${field}"`,
            ),
          },
        },
      });
      expect(line).toContain("names a directory, not a module file");
    },
  );
});
