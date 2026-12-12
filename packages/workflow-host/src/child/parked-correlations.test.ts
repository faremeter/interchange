import { describe, test, expect } from "bun:test";

import { signalName } from "@intx/types";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import {
  createInMemoryRepoStore,
  resumeFromLog,
  type LoadParkedApproval,
  type RepoStore,
  type WorkflowEvent,
} from "@intx/workflow";

import {
  collectParkedApprovalCorrelations,
  mailCanWait,
} from "./parked-correlations";

const at = new Date().toISOString();

const snapshot: ApprovalSnapshot = {
  name: "charge_card",
  description: "Charge the customer's card",
  inputSchema: { type: "object" },
  arguments: { amount: 100 },
};

function startedRun(runId: string, ...stepIds: string[]): WorkflowEvent[] {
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
  for (const stepId of stepIds) {
    events.push({
      kind: "StepStarted",
      seq: events.length + 1,
      at,
      stepId,
      attempt: 1,
      input: { ref: "inline:null" },
    });
  }
  return events;
}

function parkedSeed(
  runId: string,
  stepId: string,
  name: string,
): WorkflowEvent[] {
  return parkedSeedSteps(runId, [{ stepId, name }]);
}

function parkedSeedSteps(
  runId: string,
  steps: { stepId: string; name: string; parkKind?: "input" }[],
): WorkflowEvent[] {
  const events = startedRun(runId, ...steps.map((step) => step.stepId));
  for (const step of steps) {
    events.push({
      kind: "SignalAwaited",
      seq: events.length + 1,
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

function relayingRun(
  runId: string,
  stepId: string,
  childRunId: string,
  correlationId: string,
): WorkflowEvent[] {
  return [
    ...startedRun(runId, stepId),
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
      signalName: signalName(correlationId),
      parkKind: "approval",
    },
  ];
}

async function setup(events: WorkflowEvent[]) {
  const start = events[0];
  if (start?.kind !== "RunStarted") throw new Error("Missing run start");
  const store = createInMemoryRepoStore();
  await store.appendBatch(start.runId, events);
  const reads: string[] = [];
  const runtimeRepoStore: RepoStore = {
    ...store,
    read(runId, afterSeq) {
      reads.push(runId);
      return store.read(runId, afterSeq);
    },
  };
  return { run: { topLevelRunId: start.runId, runtimeRepoStore }, reads };
}

describe("collectParkedApprovalCorrelations", () => {
  test("enumerates a parked control-plane correlation and loads its snapshot", async () => {
    const { run } = await setup(parkedSeed("run-1", "s", signalName("corr-1")));
    const calls: unknown[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      calls.push(args);
      return snapshot;
    };

    const result = await collectParkedApprovalCorrelations({
      ...run,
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

  test("returns all concurrent parks without reading completed bodies", async () => {
    const runId = "parent";
    const stepId = "section";
    const { run, reads } = await setup([
      ...startedRun(runId, "gate", stepId),
      {
        kind: "ChildSpawned",
        seq: 4,
        at,
        stepId,
        childRunId: "done",
        childDefinitionRef: "body",
      },
      {
        kind: "ChildCompleted",
        seq: 5,
        at,
        childRunId: "done",
        terminalStatus: "completed",
      },
      {
        kind: "SignalAwaited",
        seq: 6,
        at,
        stepId: "gate",
        signalName: signalName("approve"),
      },
      {
        kind: "SignalAwaited",
        seq: 7,
        at,
        stepId,
        signalName: signalName("next"),
        parkKind: "input",
      },
    ]);
    const result = await collectParkedApprovalCorrelations({
      ...run,
      loadParkedApproval: async () => snapshot,
    });
    expect(reads).toEqual([runId]);
    expect(result).toHaveLength(2);
    expect(result).toContainEqual({
      runId,
      correlationId: "approve",
      parkKind: "approval",
      snapshot,
    });
    expect(result).toContainEqual({
      runId,
      correlationId: "next",
      parkKind: "input",
    });
  });

  test("reports no parks before the first trigger or after a run fails while parked", async () => {
    const runId = "run";
    const runtimeRepoStore = createInMemoryRepoStore();
    const query = () =>
      collectParkedApprovalCorrelations({
        topLevelRunId: runId,
        runtimeRepoStore,
      });
    expect(await query()).toEqual([]);
    await runtimeRepoStore.appendBatch(runId, [
      ...parkedSeed(runId, "gate", signalName("approval")),
      { kind: "RunFailed", seq: 4, at, error: { message: "failed" } },
    ]);
    expect(await query()).toEqual([]);
  });

  test("skips a step parked on an author-chosen signal name", async () => {
    const { run } = await setup(parkedSeed("run-2", "g", "human-approval"));
    let called = false;
    const loadParkedApproval: LoadParkedApproval = async () => {
      called = true;
      return snapshot;
    };

    const result = await collectParkedApprovalCorrelations({
      ...run,
      loadParkedApproval,
    });

    expect(result).toEqual([]);
    expect(called).toBe(false);
  });

  test("reports an input park without an approval snapshot binding", async () => {
    const { run } = await setup(
      parkedSeedSteps("run-input", [
        {
          stepId: "section",
          name: signalName("corr-input"),
          parkKind: "input",
        },
      ]),
    );
    const result = await collectParkedApprovalCorrelations(run);
    expect(result).toEqual([
      {
        runId: "run-input",
        correlationId: "corr-input",
        parkKind: "input",
      },
    ]);
  });

  test("throws when a control-plane park is found but no binding is wired", async () => {
    const { run } = await setup(parkedSeed("run-3", "s", signalName("corr-3")));

    await expect(collectParkedApprovalCorrelations(run)).rejects.toThrow(
      /no loadParkedApproval binding is wired/,
    );
  });

  test("a relayed approval loads the snapshot from the child step", async () => {
    const { run } = await setup(
      relayingRun("parent-run", "spawn", "child-run", "corr-body"),
    );
    await run.runtimeRepoStore.appendBatch(
      "child-run",
      parkedSeed("child-run", "hold", signalName("corr-body")),
    );
    const calls: unknown[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      calls.push(args);
      if (args.runId === "child-run" && args.stepId === "hold") return snapshot;
      return undefined;
    };

    const result = await collectParkedApprovalCorrelations({
      ...run,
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

  test("a park two levels down reads only the top run and its live relay path once", async () => {
    // The top-level onTrigger section relays its body's park. The body's
    // childWorkflow step relays its child's park. The child's agent step
    // holds the snapshot.
    const { run, reads } = await setup(
      relayingRun("top-run", "section", "body-run", "corr-deep"),
    );
    await run.runtimeRepoStore.appendBatch(
      "body-run",
      relayingRun("body-run", "spawn", "child-run", "corr-deep"),
    );
    await run.runtimeRepoStore.appendBatch(
      "child-run",
      parkedSeed("child-run", "ask", signalName("corr-deep")),
    );
    const places: unknown[] = [];
    const loadParkedApproval: LoadParkedApproval = async (args) => {
      places.push([args.runId, args.place]);
      return args.runId === "child-run" ? snapshot : undefined;
    };

    const result = await collectParkedApprovalCorrelations({
      ...run,
      loadParkedApproval,
    });

    expect(reads).toEqual(["top-run", "body-run", "child-run"]);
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
    const { run } = await setup(
      relayingRun("parent-run", "spawn", "child-run", "corr-body"),
    );
    // The body step stored its park and crashed before logging it.
    await run.runtimeRepoStore.appendBatch(
      "child-run",
      startedRun("child-run", "hold"),
    );
    const storedInBody = (args: { runId: string; stepId: string }): boolean =>
      args.runId === "child-run" && args.stepId === "hold";

    const result = await collectParkedApprovalCorrelations({
      ...run,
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
    const { run } = await setup(parkedSeed("run-4", "s", signalName("corr-4")));
    const loadParkedApproval: LoadParkedApproval = async () => undefined;

    await expect(
      collectParkedApprovalCorrelations({
        ...run,
        loadParkedApproval,
      }),
    ).rejects.toThrow(/the run log and the step store disagree/);
  });
});
