// The resume classifier recovers a step that crashed across the park boundary.
//
// When an agent step's `StepStarted` is durable but its `SignalAwaited` never
// flushed (the crash-mid-park window), the step reduces to `in-flight` and is
// otherwise settled as a terminal crash-mid-invocation failure. When the host
// wires `readParkedApprovalOps` and the reactor left a durable pending approval
// operation, the classifier instead reconstructs the missing `SignalAwaited`,
// re-parks the step on the original correlation channel WITHOUT re-invoking the
// agent, and the run resumes on an approver decision. Absent the binding, or
// with no pending op, the step still settles terminal -- the pre-recovery
// behavior.

import { describe, test, expect } from "bun:test";

import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
import {
  correlationIdFromSignalName,
  signalName,
  type StepPlace,
} from "@intx/types";
import type { ConversationTurn } from "@intx/types/conversation";

import {
  action,
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createNoopDrainController,
  defineWorkflow,
  resumeFromLog,
  runtimeRun,
  step,
  type ActionInvoker,
  type ParkedApprovalOp,
  type ReadParkedApprovalOps,
  type SignalChannel,
  type StepInvoker,
  type WorkflowDefinition,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";
import { waitForEvent } from "@intx/workflow/testing";
import { createTerminalChildHandle } from "./suspendable-child-handle";

const agent = defineAgent({
  id: "a",
  systemPrompt: "s",
  tools: [],
  capabilities: [],
  inference: { sources: [{ provider: "anthropic", model: "m" }] },
});

const replyTurn: ConversationTurn = {
  role: "assistant",
  content: [{ type: "text", text: "done" }],
  timestamp: 0,
};

const at = new Date().toISOString();

function buildEnv(
  def: WorkflowDefinition,
  opts: {
    repoStore: ReturnType<typeof createInMemoryRepoStore>;
    invokeStep: StepInvoker;
    invokeAction?: ActionInvoker;
    signalChannel: SignalChannel;
    readParkedApprovalOps?: WorkflowRuntimeEnv["readParkedApprovalOps"];
    persistRecoveredPark?: WorkflowRuntimeEnv["persistRecoveredPark"];
  },
): WorkflowRuntimeEnv {
  const clock = (): Date => new Date();
  return {
    repoStore: opts.repoStore,
    scheduler: createInMemoryScheduler({ repoStore: opts.repoStore, clock }),
    signalChannel: opts.signalChannel,
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: opts.invokeStep,
    spawnChild: async () => createTerminalChildHandle("completed"),
    clock,
    newId: (prefix) => `${prefix}-${Math.random().toString(36).slice(2, 8)}`,
    drain: createNoopDrainController(def),
    hasUpstreamSignalResolver: true,
    ...(opts.invokeAction !== undefined
      ? { invokeAction: opts.invokeAction }
      : {}),
    ...(opts.readParkedApprovalOps !== undefined
      ? { readParkedApprovalOps: opts.readParkedApprovalOps }
      : {}),
    ...(opts.persistRecoveredPark !== undefined
      ? { persistRecoveredPark: opts.persistRecoveredPark }
      : {}),
  };
}

// Seed the crash-mid-park window: RunStarted + StepStarted are durable, the
// park's SignalAwaited never flushed, so the step reduces to in-flight.
async function seedCrashedPark(
  repoStore: ReturnType<typeof createInMemoryRepoStore>,
  runId: string,
  stepId = "s",
): Promise<void> {
  await repoStore.append(runId, {
    kind: "RunStarted",
    seq: 1,
    at,
    runId,
    definitionHash: "x",
    trigger: { type: "manual", payload: undefined },
  });
  await repoStore.append(runId, {
    kind: "StepStarted",
    seq: 2,
    at,
    stepId,
    attempt: 1,
    input: { ref: "inline:null" },
  });
}

const oneStep = defineWorkflow({
  id: "resume-crashed-park",
  trigger: { type: "manual" },
  steps: { s: step({ agent }) },
});

describe("resume classifier recovers a crash-mid-park approval step", () => {
  test("a durable pending approval op re-parks the step without re-invoking the agent", async () => {
    const runId = "run-crashed-park";
    const corr = "corr-crashed-park";
    const channel = createInMemorySignalChannel();
    const repoStore = createInMemoryRepoStore();
    const readCalls: Parameters<ReadParkedApprovalOps>[0][] = [];
    const persistCalls: {
      runId: string;
      stepId: string;
      attempt: number;
      place: StepPlace;
      correlationId: string;
      awaitedBefore: number;
    }[] = [];
    let invoked = 0;
    const invokeStep: StepInvoker = async (req) => {
      invoked += 1;
      // The agent runs only on the RESUME invoke carrying the decision, never
      // as a fresh re-invocation of the crashed park.
      if (req.resume === undefined) {
        throw new Error("crashed park must not re-invoke the agent fresh");
      }
      return { output: { reply: "done", turn: replyTurn } };
    };
    const env = buildEnv(oneStep, {
      repoStore,
      invokeStep,
      signalChannel: channel,
      readParkedApprovalOps: async (args) => {
        readCalls.push(args);
        return [{ correlationId: corr }];
      },
      persistRecoveredPark: async (args) => {
        const events = await repoStore.read(args.runId);
        persistCalls.push({
          ...args,
          awaitedBefore: events.filter((e) => e.kind === "SignalAwaited")
            .length,
        });
      },
    });

    await seedCrashedPark(repoStore, runId);

    const handle = runtimeRun(oneStep, env, { runId });
    // The seed carries no SignalAwaited (that is the crash window), so the
    // reconstructed one on the original correlation channel is a fresh commit,
    // flushed durably before the step re-parks. The classifier consults
    // `readParkedApprovalOps` to build it, so this also orders after that read.
    await waitForEvent(
      repoStore,
      runId,
      (e) =>
        e.kind === "SignalAwaited" &&
        correlationIdFromSignalName(e.signalName) === corr,
    );

    // The classifier consulted the binding for exactly the crashed step-attempt.
    expect(readCalls).toEqual([
      { runId, stepId: "s", attempt: 1, place: { stepPath: ["s"] } },
    ]);
    // The park's state was made durable once, before its SignalAwaited.
    expect(persistCalls).toEqual([
      {
        runId,
        stepId: "s",
        attempt: 1,
        place: { stepPath: ["s"] },
        correlationId: corr,
        awaitedBefore: 0,
      },
    ]);
    // The agent was not re-invoked as a fresh park.
    expect(invoked).toBe(0);

    // A reconstructed SignalAwaited on the original correlation channel moved
    // the step to durable awaiting-signal.
    const events = await repoStore.read(runId);
    const controlPlaneAwaited = events.filter(
      (e) =>
        e.kind === "SignalAwaited" &&
        correlationIdFromSignalName(e.signalName) === corr,
    );
    expect(controlPlaneAwaited).toHaveLength(1);
    expect(resumeFromLog(runId, events).steps.get("s")?.phase).toBe(
      "awaiting-signal",
    );

    // An approver decision resumes the run to completion, invoking the agent
    // exactly once (the resume invoke).
    await channel.deliver(signalName(corr), { outcome: "approved" }, "sig-1");
    const result = await handle.complete;
    expect(result.terminalStatus).toBe("completed");
    expect(invoked).toBe(1);
  });

  test("no durable pending approval op settles the crashed step terminal", async () => {
    const runId = "run-crashed-park-empty";
    const channel = createInMemorySignalChannel();
    const repoStore = createInMemoryRepoStore();
    let invoked = 0;
    const invokeStep: StepInvoker = async () => {
      invoked += 1;
      return { output: { reply: "done", turn: replyTurn } };
    };
    const env = buildEnv(oneStep, {
      repoStore,
      invokeStep,
      signalChannel: channel,
      // Binding wired but the store holds no pending approval op: the classifier
      // takes the terminal-failure fallback, unchanged from the no-binding path.
      readParkedApprovalOps: async () => [],
      persistRecoveredPark: async () => {
        throw new Error("a crash mid-turn has no park to persist");
      },
    });

    await seedCrashedPark(repoStore, runId);

    const result = await runtimeRun(oneStep, env, { runId }).complete;

    expect(invoked).toBe(0);
    expect(result.terminalStatus).toBe("failed");
    const failures = result.events.filter((e) => e.kind === "StepFailed");
    expect(failures.length).toBeGreaterThan(0);
    for (const f of failures) {
      if (f.kind !== "StepFailed") throw new Error("unreachable");
      expect(f.error.code).toBe("crash-mid-invocation");
    }
  });

  test("a pending approval op whose channel the step already awaited settles the crashed step terminal", async () => {
    // The park flushed and its decision resumed the step, which crashed
    // mid-turn before the store holding the op caught up with its reactor.
    // The op is spent; re-parking on it would wait forever.
    const runId = "run-crashed-park-spent";
    const corr = "corr-crashed-park-spent";
    const channel = createInMemorySignalChannel();
    const repoStore = createInMemoryRepoStore();
    let invoked = 0;
    const invokeStep: StepInvoker = async () => {
      invoked += 1;
      return { output: { reply: "done", turn: replyTurn } };
    };
    const env = buildEnv(oneStep, {
      repoStore,
      invokeStep,
      signalChannel: channel,
      readParkedApprovalOps: async () => [{ correlationId: corr }],
      persistRecoveredPark: async () => {
        throw new Error("a spent approval op has no park to persist");
      },
    });

    await seedCrashedPark(repoStore, runId);
    await repoStore.append(runId, {
      kind: "SignalAwaited",
      seq: 3,
      at,
      stepId: "s",
      signalName: signalName(corr),
      parkKind: "approval",
    });
    await repoStore.append(runId, {
      kind: "SignalReceived",
      seq: 4,
      at,
      signalName: signalName(corr),
      signalId: "sig-spent",
      payload: { outcome: "approved" },
    });

    const result = await runtimeRun(oneStep, env, { runId }).complete;

    expect(invoked).toBe(0);
    expect(result.terminalStatus).toBe("failed");
    const failed = result.events.find((e) => e.kind === "StepFailed");
    if (failed?.kind !== "StepFailed") throw new Error("no StepFailed");
    expect(failed.error.code).toBe("crash-mid-invocation");
    const awaited = result.events.filter(
      (e) =>
        e.kind === "SignalAwaited" &&
        correlationIdFromSignalName(e.signalName) === corr,
    );
    expect(awaited).toHaveLength(1);
  });

  test("a park whose state cannot be made durable is not recorded", async () => {
    const runId = "run-crashed-park-unpersisted";
    const corr = "corr-crashed-park-unpersisted";
    const channel = createInMemorySignalChannel();
    const repoStore = createInMemoryRepoStore();
    const invokeStep: StepInvoker = async () => ({
      output: { reply: "done", turn: replyTurn },
    });
    const env = buildEnv(oneStep, {
      repoStore,
      invokeStep,
      signalChannel: channel,
      readParkedApprovalOps: async () => [{ correlationId: corr }],
      persistRecoveredPark: async () => {
        throw new Error("substrate unavailable");
      },
    });

    await seedCrashedPark(repoStore, runId);

    await expect(runtimeRun(oneStep, env, { runId }).complete).rejects.toThrow(
      /substrate unavailable/,
    );
    const events = await repoStore.read(runId);
    expect(events.filter((e) => e.kind === "SignalAwaited")).toHaveLength(0);
    expect(resumeFromLog(runId, events).steps.get("s")?.phase).toBe(
      "in-flight",
    );
  });

  test("more than one durable pending approval op for a step-attempt fails loud", async () => {
    const runId = "run-crashed-park-dup";
    const channel = createInMemorySignalChannel();
    const repoStore = createInMemoryRepoStore();
    const invokeStep: StepInvoker = async () => ({
      output: { reply: "done", turn: replyTurn },
    });
    const twoOps: ParkedApprovalOp[] = [
      { correlationId: "corr-a" },
      { correlationId: "corr-b" },
    ];
    const env = buildEnv(oneStep, {
      repoStore,
      invokeStep,
      signalChannel: channel,
      readParkedApprovalOps: async () => twoOps,
    });

    await seedCrashedPark(repoStore, runId);

    const result = await runtimeRun(oneStep, env, { runId }).complete;
    expect(result.terminalStatus).toBe("failed");
    const last = result.events.at(-1);
    if (last?.kind !== "RunFailed") throw new Error("expected RunFailed");
    expect(last.error.message).toContain(
      "parks on at most one control-plane suspension",
    );
  });
});

describe("resume classifier settles a crashed action at a long place", () => {
  test("a crashed action under a long step path settles crash-mid-invocation and runs its onFailure handler", async () => {
    // The action's place key is over the size limit of a state directory
    // name. The host refuses to write state at such a key, so its park read
    // at that key returns no ops. This read models that host read.
    const runId = "run-crashed-long-action";
    const withHandler = defineWorkflow({
      id: "resume-crashed-long-action",
      trigger: { type: "manual" },
      steps: {
        act: action({ handler: "act", onFailure: "rescue" }),
        rescue: action({ handler: "rescue", after: ["act"] }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const handlers: string[] = [];
    const readPlaces: StepPlace[] = [];
    const env = buildEnv(withHandler, {
      repoStore,
      invokeStep: async () => {
        throw new Error("the workflow has no agent step");
      },
      invokeAction: async ({ handler }) => {
        handlers.push(handler);
        return { output: null };
      },
      signalChannel: createInMemorySignalChannel(),
      readParkedApprovalOps: async ({ place }) => {
        readPlaces.push(place);
        return [];
      },
    });

    await seedCrashedPark(repoStore, runId, "act");

    const result = await runtimeRun(withHandler, env, {
      runId,
      stepPathPrefix: ["c".repeat(130), "d".repeat(130)],
    }).complete;

    const failed = result.events.find(
      (e) => e.kind === "StepFailed" && e.stepId === "act",
    );
    if (failed?.kind !== "StepFailed") throw new Error("no StepFailed");
    expect(failed.error.code).toBe("crash-mid-invocation");
    expect(readPlaces).toEqual([
      { stepPath: ["c".repeat(130), "d".repeat(130), "act"] },
    ]);
    expect(handlers).toEqual(["rescue"]);
    expect(result.events.some((e) => e.kind === "RunFailed")).toBe(false);
  });
});
