// A completion a run buffers must reach the log once the run's scheduler has
// nothing more to start, even while a sibling step stays parked. Nothing else
// commits for that run until the parked step resumes.

import { afterEach, expect, test } from "bun:test";

import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
import { signalName } from "@intx/types";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { ConversationTurn } from "@intx/types/conversation";

import {
  awaitSignal,
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createNoopDrainController,
  defineWorkflow,
  escalation,
  runtimeRun,
  type RepoStore,
  step,
  type StepInvoker,
  type WorkflowEvent,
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

const snapshot: ApprovalSnapshot = {
  name: "charge_card",
  description: "Charge the customer's card",
  inputSchema: { type: "object" },
  arguments: { amount: 100 },
};

const reply: ConversationTurn = {
  role: "assistant",
  content: [{ type: "text", text: "done" }],
  timestamp: 0,
};

// The first call parks for approval; the call after the decision replies.
const parkOnce: StepInvoker = async (req) =>
  req.resume === undefined
    ? {
        suspend: {
          correlationId: "corr-park",
          kind: "approval",
          approvalSnapshot: snapshot,
        },
      }
    : { output: { reply: "done", turn: reply } };

const finishing: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const finish of finishing.splice(0)) await finish();
});

const definition = defineWorkflow({
  id: "scheduler-wait-flush",
  trigger: { type: "manual" },
  steps: {
    parked: step({ agent }),
    wait: awaitSignal({ name: "go" }),
    escalate: escalation({ to: "ops", after: ["wait"] }),
  },
});

function buildEnv(repoStore: RepoStore): WorkflowRuntimeEnv {
  return {
    repoStore,
    scheduler: createInMemoryScheduler({ repoStore, clock: () => new Date() }),
    signalChannel: createInMemorySignalChannel(),
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: parkOnce,
    spawnChild: async () => createTerminalChildHandle("completed"),
    clock: () => new Date(),
    newId: (prefix) => `${prefix}-id`,
    drain: createNoopDrainController(definition),
    hasUpstreamSignalResolver: true,
  };
}

// Park the agent step, then wake the signal beside it.
async function parkThenSignal(
  repoStore: RepoStore,
  env: WorkflowRuntimeEnv,
  runId: string,
): Promise<void> {
  await waitForEvent(
    repoStore,
    runId,
    (e) => e.kind === "SignalAwaited" && e.stepId === "parked",
  );
  await waitForEvent(
    repoStore,
    runId,
    (e) => e.kind === "SignalAwaited" && e.stepId === "wait",
  );
  await env.signalChannel.deliver("go", { ok: true }, "sig-go");
}

const isCompletion = (event: WorkflowEvent): boolean =>
  event.kind === "StepCompleted";

test("buffered completions beside a parked step reach the log without more input", async () => {
  const repoStore = createInMemoryRepoStore();
  const env = buildEnv(repoStore);
  const run = runtimeRun(definition, env, { runId: "run-swf" });
  finishing.push(async () => {
    await env.signalChannel.deliver(
      signalName("corr-park"),
      { outcome: "approved" },
      "sig-park",
    );
    await run.complete;
  });

  await parkThenSignal(repoStore, env, "run-swf");

  await waitForEvent(
    repoStore,
    "run-swf",
    (e) => e.kind === "StepCompleted" && e.stepId === "escalate",
  );
  const completed = (await repoStore.read("run-swf")).flatMap((e) =>
    e.kind === "StepCompleted" ? [e.stepId] : [],
  );
  expect(completed).toEqual(["wait", "escalate"]);
});

test("a failed flush while every runner waits fails the run", async () => {
  const boom = new Error("completion append failed");
  const inner = createInMemoryRepoStore();
  const repoStore: RepoStore = {
    ...inner,
    async append(runId, event) {
      if (isCompletion(event)) throw boom;
      await inner.append(runId, event);
    },
    async appendBatch(runId, events) {
      if (events.some(isCompletion)) throw boom;
      await inner.appendBatch(runId, events);
    },
  };
  const env = buildEnv(repoStore);
  const outcome = runtimeRun(definition, env, {
    runId: "run-swf-fail",
  }).complete.then(
    () => undefined,
    (cause: unknown) => cause,
  );

  await parkThenSignal(inner, env, "run-swf-fail");

  await expect(outcome).resolves.toBe(boom);
  const durable = await inner.read("run-swf-fail");
  expect(durable.some(isCompletion)).toBe(false);
  expect(durable.some((event) => event.kind === "RunFailed")).toBe(false);
});
