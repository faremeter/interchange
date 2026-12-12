import { afterAll, describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { signalName } from "@intx/types";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type {
  RepoId,
  RepoStore as SubstrateRepoStore,
} from "@intx/hub-sessions/substrate";
import {
  createInMemoryRepoStore,
  resumeFromLog,
  type LoadParkedApproval,
  type RepoStore as RuntimeRepoStore,
  type WorkflowEvent,
} from "@intx/workflow";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";

import {
  collectParkedApprovalCorrelations,
  mailCanWait,
} from "./parked-correlations";

const at = new Date().toISOString();
const repoId: RepoId = { kind: "workflow-run", id: "dep-1" };

const tempDirs: string[] = [];

async function makeTempDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "parked-corr-"));
  tempDirs.push(dir);
  return dir;
}

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

const snapshot: ApprovalSnapshot = {
  name: "charge_card",
  description: "Charge the customer's card",
  inputSchema: { type: "object" },
  arguments: { amount: 100 },
};

/**
 * A durable log that reduces to a single step parked on `signalName`. Mirrors
 * the post-flush crash window a real park leaves behind: RunStarted, the
 * step's StepStarted, then the SignalAwaited that reduces the step to
 * `awaiting-signal`.
 */
function parkedSeed(
  runId: string,
  stepId: string,
  name: string,
): WorkflowEvent[] {
  return parkedSeedSteps(runId, [{ stepId, name }]);
}

/**
 * A durable log that reduces to several concurrently-parked steps in one run:
 * RunStarted, a StepStarted per step, then a SignalAwaited per step.
 */
function parkedSeedSteps(
  runId: string,
  steps: { stepId: string; name: string; parkKind?: "input" }[],
): WorkflowEvent[] {
  const events: WorkflowEvent[] = [
    {
      kind: "RunStarted",
      seq: 1,
      at,
      runId,
      definitionHash: "x",
      trigger: { type: "manual", payload: undefined },
    },
  ];
  let seq = 2;
  for (const step of steps) {
    events.push({
      kind: "StepStarted",
      seq: seq++,
      at,
      stepId: step.stepId,
      attempt: 1,
      input: { ref: "inline:null" },
    });
  }
  for (const step of steps) {
    events.push({
      kind: "SignalAwaited",
      seq: seq++,
      at,
      stepId: step.stepId,
      signalName: step.name,
      ...(step.parkKind === undefined ? {} : { parkKind: step.parkKind }),
    });
  }
  return events;
}

describe("mail for a quiet run", () => {
  test("an unstarted run still needs its first mail", () => {
    expect(mailCanWait(resumeFromLog("run", []))).toBe(false);
  });

  test("mail waits behind approvals and named signals", () => {
    const log = parkedSeedSteps("run", [
      { stepId: "approve", name: signalName("approval") },
      { stepId: "gate", name: "ready" },
    ]);
    expect(mailCanWait(resumeFromLog("run", log))).toBe(true);
  });

  test("an input alongside an approval still needs mail", () => {
    const log = parkedSeedSteps("run", [
      { stepId: "approve", name: signalName("approval") },
      { stepId: "receive", name: signalName("next"), parkKind: "input" },
    ]);
    expect(mailCanWait(resumeFromLog("run", log))).toBe(false);
  });
});

/**
 * A durable log whose container step `stepId` spawned `childRunId` and relays
 * the child's park on `corr-deep`.
 */
function relayingRun(
  runId: string,
  stepId: string,
  childRunId: string,
): WorkflowEvent[] {
  return [
    {
      kind: "RunStarted",
      seq: 1,
      at,
      runId,
      definitionHash: "x",
      trigger: { type: "manual", payload: undefined },
    },
    {
      kind: "StepStarted",
      seq: 2,
      at,
      stepId,
      attempt: 1,
      input: { ref: "inline:null" },
    },
    {
      kind: "ChildSpawned",
      seq: 3,
      at,
      stepId,
      childRunId,
      childDefinitionRef: "body",
    },
    {
      kind: "SignalAwaited",
      seq: 4,
      at,
      stepId,
      signalName: signalName("corr-deep"),
      parkKind: "approval",
    },
  ];
}

/**
 * A substrate stub that resolves `getRepoDir` the way the real substrate does
 * -- `<baseDir>/<kind>/<id>` -- and surfaces any other method as a precise
 * failure. `getRepoDir` is the only method the enumeration exercises.
 */
function createStubSubstrate(baseDir: string): SubstrateRepoStore {
  const stub: Partial<SubstrateRepoStore> = {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(id: RepoId): string {
      return path.join(baseDir, id.kind, id.id);
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; missing methods surface as a precise failure via the proxy
  return new Proxy(stub as SubstrateRepoStore, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (value !== undefined) return value;
      return () => {
        throw new Error(
          `stub substrate: ${String(prop)} not implemented for this test`,
        );
      };
    },
  });
}

/**
 * Build a substrate stub and a runtime repo store seeded with the given parked
 * runs. `discoverInFlightRuns` reads run ids from the substrate repo dir's
 * `runs/` listing and events from the runtime repo store, so both are seeded
 * for the same run ids.
 */
async function setup(
  runs: { runId: string; stepId: string; name: string }[],
): Promise<{
  substrate: SubstrateRepoStore;
  runtimeRepoStore: RuntimeRepoStore;
}> {
  const baseDir = await makeTempDir();
  const runsDir = path.join(baseDir, repoId.kind, repoId.id, "runs");
  const runtimeRepoStore = createInMemoryRepoStore();
  for (const run of runs) {
    await fs.mkdir(path.join(runsDir, run.runId), { recursive: true });
    for (const event of parkedSeed(run.runId, run.stepId, run.name)) {
      await runtimeRepoStore.append(run.runId, event);
    }
  }
  return { substrate: createStubSubstrate(baseDir), runtimeRepoStore };
}

describe("collectParkedApprovalCorrelations", () => {
  test("enumerates a parked control-plane correlation and loads its snapshot", async () => {
    const { substrate, runtimeRepoStore } = await setup([
      { runId: "run-1", stepId: "s", name: signalName("corr-1") },
    ]);
    const calls: unknown[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      calls.push(args);
      return snapshot;
    };

    const result = await collectParkedApprovalCorrelations({
      substrate,
      repoId,
      runtimeRepoStore,
      loadParkedApproval,
    });

    expect(result).toEqual([
      {
        runId: "run-1",
        correlationId: "corr-1",
        parkKind: "approval",
        snapshot,
      },
    ]);
    expect(calls).toEqual([
      {
        runId: "run-1",
        stepId: "s",
        attempt: 1,
        place: { stepPath: ["s"] },
        correlationId: "corr-1",
      },
    ]);
  });

  test("enumerates parked correlations across multiple runs and steps", async () => {
    const baseDir = await makeTempDir();
    const runsDir = path.join(baseDir, repoId.kind, repoId.id, "runs");
    const runtimeRepoStore = createInMemoryRepoStore();
    // run-a parks two steps concurrently; run-b parks one. The enumeration
    // must report every park across both the run loop and the step loop.
    await fs.mkdir(path.join(runsDir, "run-a"), { recursive: true });
    for (const event of parkedSeedSteps("run-a", [
      { stepId: "s1", name: signalName("corr-a1") },
      { stepId: "s2", name: signalName("corr-a2") },
    ])) {
      await runtimeRepoStore.append("run-a", event);
    }
    await fs.mkdir(path.join(runsDir, "run-b"), { recursive: true });
    for (const event of parkedSeedSteps("run-b", [
      { stepId: "s1", name: signalName("corr-b1") },
    ])) {
      await runtimeRepoStore.append("run-b", event);
    }
    const substrate = createStubSubstrate(baseDir);
    const calls: string[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      calls.push(args.correlationId);
      return snapshot;
    };

    const result = await collectParkedApprovalCorrelations({
      substrate,
      repoId,
      runtimeRepoStore,
      loadParkedApproval,
    });

    // Enumeration order follows directory and map iteration, so assert as a
    // set: every parked correlation is reported exactly once, each with its
    // snapshot.
    expect(result.map((r) => r.correlationId).sort()).toEqual([
      "corr-a1",
      "corr-a2",
      "corr-b1",
    ]);
    expect(result.every((r) => r.parkKind === "approval")).toBe(true);
    expect(result.every((r) => r.snapshot === snapshot)).toBe(true);
    expect(calls.sort()).toEqual(["corr-a1", "corr-a2", "corr-b1"]);
  });

  test("skips a step parked on an author-chosen signal name", async () => {
    const { substrate, runtimeRepoStore } = await setup([
      { runId: "run-2", stepId: "g", name: "human-approval" },
    ]);
    let called = false;
    const loadParkedApproval: LoadParkedApproval = async () => {
      called = true;
      return snapshot;
    };

    const result = await collectParkedApprovalCorrelations({
      substrate,
      repoId,
      runtimeRepoStore,
      loadParkedApproval,
    });

    expect(result).toEqual([]);
    expect(called).toBe(false);
  });

  test("skips an input park on a reserved channel without touching the binding", async () => {
    // An `"input"` park (an onTrigger section awaiting its next event) reduces to
    // the same `awaiting-signal` on a reserved channel as an approval, but it
    // carries no snapshot and is never hub-registered. Enumeration must skip it
    // BEFORE the snapshot lookup -- so it does not throw even with NO
    // loadParkedApproval binding wired. Were it not skipped, its mere presence
    // would take the whole deployment's approval re-registration down on every
    // reconnect.
    const baseDir = await makeTempDir();
    const runsDir = path.join(baseDir, repoId.kind, repoId.id, "runs");
    const runtimeRepoStore = createInMemoryRepoStore();
    await fs.mkdir(path.join(runsDir, "run-input"), { recursive: true });
    const seed: WorkflowEvent[] = [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId: "run-input",
        definitionHash: "x",
        trigger: { type: "manual", payload: undefined },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at,
        stepId: "section",
        attempt: 1,
        input: { ref: "inline:null" },
      },
      {
        kind: "SignalAwaited",
        seq: 3,
        at,
        stepId: "section",
        signalName: signalName("corr-input"),
        parkKind: "input",
      },
    ];
    for (const event of seed) await runtimeRepoStore.append("run-input", event);
    const substrate = createStubSubstrate(baseDir);

    // No loadParkedApproval binding: a control-plane APPROVAL park here would
    // throw "no loadParkedApproval binding is wired". An input park is collected
    // without a snapshot and without touching the binding.
    const result = await collectParkedApprovalCorrelations({
      substrate,
      repoId,
      runtimeRepoStore,
    });
    expect(result).toEqual([
      {
        runId: "run-input",
        correlationId: "corr-input",
        parkKind: "input",
      },
    ]);
  });

  test("throws when a control-plane park is found but no binding is wired", async () => {
    const { substrate, runtimeRepoStore } = await setup([
      { runId: "run-3", stepId: "s", name: signalName("corr-3") },
    ]);

    await expect(
      collectParkedApprovalCorrelations({
        substrate,
        repoId,
        runtimeRepoStore,
      }),
    ).rejects.toThrow(/no loadParkedApproval binding is wired/);
  });

  test("a relayed approval loads the snapshot from the child step", async () => {
    const baseDir = await makeTempDir();
    const runsDir = path.join(baseDir, repoId.kind, repoId.id, "runs");
    const runtimeRepoStore = createInMemoryRepoStore();
    await fs.mkdir(path.join(runsDir, "parent-run"), { recursive: true });
    await fs.mkdir(path.join(runsDir, "child-run"), { recursive: true });
    const parent: WorkflowEvent[] = [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId: "parent-run",
        definitionHash: "x",
        trigger: { type: "manual", payload: undefined },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at,
        stepId: "spawn",
        attempt: 1,
        input: { ref: "inline:null" },
      },
      {
        kind: "ChildSpawned",
        seq: 3,
        at,
        stepId: "spawn",
        childRunId: "child-run",
        childDefinitionRef: "child",
      },
      {
        kind: "SignalAwaited",
        seq: 4,
        at,
        stepId: "spawn",
        signalName: signalName("corr-body"),
        parkKind: "approval",
      },
    ];
    const child: WorkflowEvent[] = [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId: "child-run",
        definitionHash: "y",
        trigger: { type: "manual", payload: undefined },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at,
        stepId: "hold",
        attempt: 1,
        input: { ref: "inline:null" },
      },
      {
        kind: "SignalAwaited",
        seq: 3,
        at,
        stepId: "hold",
        signalName: signalName("corr-body"),
        parkKind: "approval",
      },
    ];
    for (const event of parent)
      await runtimeRepoStore.append("parent-run", event);
    for (const event of child)
      await runtimeRepoStore.append("child-run", event);
    const calls: unknown[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      calls.push(args);
      if (args.runId === "child-run" && args.stepId === "hold") return snapshot;
      return undefined;
    };

    const result = await collectParkedApprovalCorrelations({
      substrate: createStubSubstrate(baseDir),
      repoId,
      runtimeRepoStore,
      loadParkedApproval,
    });

    expect(result).toEqual([
      {
        runId: "parent-run",
        correlationId: "corr-body",
        parkKind: "approval",
        snapshot,
      },
    ]);
    expect(calls).toEqual([
      {
        runId: "parent-run",
        stepId: "spawn",
        attempt: 1,
        place: { stepPath: ["spawn"] },
        correlationId: "corr-body",
      },
      {
        runId: "child-run",
        stepId: "hold",
        attempt: 1,
        place: { stepPath: ["spawn", "hold"] },
        correlationId: "corr-body",
      },
    ]);
  });

  test("a park two levels down is loaded at the place its container chain names", async () => {
    // The top-level onTrigger section relays its body's park. The body's
    // childWorkflow step relays its child's park. The child's agent step
    // holds the snapshot.
    const baseDir = await makeTempDir();
    const runsDir = path.join(baseDir, repoId.kind, repoId.id, "runs");
    const runtimeRepoStore = createInMemoryRepoStore();
    const runs = {
      "top-run": relayingRun("top-run", "section", "body-run"),
      "body-run": relayingRun("body-run", "spawn", "child-run"),
      "child-run": parkedSeed("child-run", "ask", signalName("corr-deep")),
    };
    for (const [runId, events] of Object.entries(runs)) {
      await fs.mkdir(path.join(runsDir, runId), { recursive: true });
      for (const event of events) await runtimeRepoStore.append(runId, event);
    }
    const places: unknown[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      places.push([args.runId, args.place]);
      return args.runId === "child-run" ? snapshot : undefined;
    };

    const result = await collectParkedApprovalCorrelations({
      substrate: createStubSubstrate(baseDir),
      repoId,
      runtimeRepoStore,
      loadParkedApproval,
    });

    expect(result).toEqual([
      {
        runId: "top-run",
        correlationId: "corr-deep",
        parkKind: "approval",
        snapshot,
      },
    ]);
    expect(places).toEqual([
      ["top-run", { stepPath: ["section"] }],
      ["body-run", { stepPath: ["section", "spawn"] }],
      ["child-run", { stepPath: ["section", "spawn", "ask"] }],
    ]);
  });

  test("a relayed approval whose body stored the park but has not logged it is found", async () => {
    const baseDir = await makeTempDir();
    const runsDir = path.join(baseDir, repoId.kind, repoId.id, "runs");
    const runtimeRepoStore = createInMemoryRepoStore();
    await fs.mkdir(path.join(runsDir, "parent-run"), { recursive: true });
    await fs.mkdir(path.join(runsDir, "child-run"), { recursive: true });
    const parent: WorkflowEvent[] = [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId: "parent-run",
        definitionHash: "x",
        trigger: { type: "manual", payload: undefined },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at,
        stepId: "spawn",
        attempt: 1,
        input: { ref: "inline:null" },
      },
      {
        kind: "ChildSpawned",
        seq: 3,
        at,
        stepId: "spawn",
        childRunId: "child-run",
        childDefinitionRef: "child",
      },
      {
        kind: "SignalAwaited",
        seq: 4,
        at,
        stepId: "spawn",
        signalName: signalName("corr-body"),
        parkKind: "approval",
      },
    ];
    // The body step stored its park and crashed before logging it.
    const child: WorkflowEvent[] = [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId: "child-run",
        definitionHash: "y",
        trigger: { type: "manual", payload: undefined },
      },
      {
        kind: "StepStarted",
        seq: 2,
        at,
        stepId: "hold",
        attempt: 1,
        input: { ref: "inline:null" },
      },
    ];
    for (const event of parent)
      await runtimeRepoStore.append("parent-run", event);
    for (const event of child)
      await runtimeRepoStore.append("child-run", event);
    const storedInBody = (args: { runId: string; stepId: string }): boolean =>
      args.runId === "child-run" && args.stepId === "hold";

    const result = await collectParkedApprovalCorrelations({
      substrate: createStubSubstrate(baseDir),
      repoId,
      runtimeRepoStore,
      loadParkedApproval: async (args) =>
        storedInBody(args) ? snapshot : undefined,
      readParkedApprovalOps: async (args) =>
        storedInBody(args) ? [{ correlationId: "corr-body" }] : [],
    });

    expect(result).toEqual([
      {
        runId: "parent-run",
        correlationId: "corr-body",
        parkKind: "approval",
        snapshot,
      },
    ]);
  });

  test("throws when the binding has no snapshot for an enumerated park", async () => {
    const { substrate, runtimeRepoStore } = await setup([
      { runId: "run-4", stepId: "s", name: signalName("corr-4") },
    ]);
    const loadParkedApproval: LoadParkedApproval = async () => undefined;

    await expect(
      collectParkedApprovalCorrelations({
        substrate,
        repoId,
        runtimeRepoStore,
        loadParkedApproval,
      }),
    ).rejects.toThrow(/the run log and the step store disagree/);
  });
});
