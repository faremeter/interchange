// A step that crashed across the park boundary settles as a crash
// mid-invocation. When an inference step's `StepStarted` is durable but its
// `SignalAwaited` never reached the log, the step reduces to `in-flight`,
// whatever its conversation state holds. Resume fails it as
// `crash-mid-invocation` and does not invoke it again.

import { describe, test, expect } from "bun:test";

import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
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
  type SignalChannel,
  type StepInvoker,
  type WorkflowDefinition,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";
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

describe("resume classifier settles a crash-mid-park step", () => {
  test("a step whose approval park never reached the log fails crash-mid-invocation", async () => {
    const runId = "run-crashed-park";
    const repoStore = createInMemoryRepoStore();
    let invoked = 0;
    const env = buildEnv(oneStep, {
      repoStore,
      invokeStep: async () => {
        invoked += 1;
        return { output: { reply: "done", turn: replyTurn } };
      },
      signalChannel: createInMemorySignalChannel(),
    });

    await seedCrashedPark(repoStore, runId);

    const result = await runtimeRun(oneStep, env, { runId }).complete;

    expect(invoked).toBe(0);
    expect(result.terminalStatus).toBe("failed");
    expect(result.events.some((e) => e.kind === "SignalAwaited")).toBe(false);
    const failed = result.events.find(
      (e) => e.kind === "StepFailed" && e.stepId === "s",
    );
    if (failed?.kind !== "StepFailed") throw new Error("no StepFailed");
    expect(failed.error.code).toBe("crash-mid-invocation");
    expect(resumeFromLog(runId, result.events).steps.get("s")?.phase).toBe(
      "failed",
    );
  });
});

describe("resume classifier settles a crashed action at a long place", () => {
  test("a crashed action under a long step path settles crash-mid-invocation and runs its onFailure handler", async () => {
    // The action's place key is over the size limit of a state directory
    // name, which the host refuses to write state at.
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
    expect(handlers).toEqual(["rescue"]);
    expect(result.events.some((e) => e.kind === "RunFailed")).toBe(false);
  });
});
