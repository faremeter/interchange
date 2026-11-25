// A `tolerate` onTrigger section ends on a parent-abort, it does not re-arm.
//
// `onBodyFailure: "tolerate"` keeps the section listening for the next event
// when a body FAILS ON ITS OWN. It must NOT keep listening when the container
// itself is being torn down (a drain or operator cancel): the parent is
// aborting, so there is nothing to re-arm for. An in-process suspendable body's
// parent-abort teardown surfaces as a `failed` terminal (it runs under the
// workflow-process principal and cannot durably self-cancel to `cancelled`), so
// `runOnTrigger` keys the "always end" decision on the container abort, not on
// the `cancelled` terminal alone. Without that, a torn-down `tolerate` section
// re-arms onto an input park whose signal is already aborted and never resolves,
// wedging the run.
//
// This drives the REAL `runOnTrigger` with a body that settles `failed` once the
// section abort fires -- the terminal a `createSuspendableChildHandle` local
// teardown produces -- while the container is awaiting the body terminal (not
// proxy-parked), the reachable window for the wedge.

import { describe, test, expect } from "bun:test";

import { createDefaultDirectorRegistry } from "@intx/agent";

import {
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createNoopDrainController,
  defineWorkflow,
  resolveDrainBehavior,
  runtimeRun,
  sectionBodyRunId,
  type DrainBehavior,
  type DrainController,
  type Primitive,
  type RepoStore,
  type SignalChannel,
  type SpawnSuspendableChild,
  type StepInvoker,
  type WorkflowDefinition,
  type WorkflowEvent,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";
import { waitForEvent } from "@intx/workflow/testing";
import { createTerminalChildHandle } from "./suspendable-child-handle";
import { batchRecordingStore } from "./on-trigger.test-helpers";
import { noParkReleases } from "./suspendable-child-handle.test-helpers";

const noopInvokeStep: StepInvoker = () => {
  throw new Error("test: invokeStep must not be called");
};

function buildEnv(args: {
  def: WorkflowDefinition;
  repoStore: RepoStore;
  signalChannel: SignalChannel;
  spawnSuspendableChild: SpawnSuspendableChild;
  drain?: DrainController;
}): WorkflowRuntimeEnv {
  const clock = (): Date => new Date();
  return {
    repoStore: args.repoStore,
    scheduler: createInMemoryScheduler({ repoStore: args.repoStore, clock }),
    signalChannel: args.signalChannel,
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: noopInvokeStep,
    spawnChild: async () => createTerminalChildHandle("completed"),
    spawnSuspendableChild: args.spawnSuspendableChild,
    clock,
    newId: (prefix) => `${prefix}-${Math.random().toString(36).slice(2, 8)}`,
    drain: args.drain ?? createNoopDrainController(args.def),
    hasUpstreamSignalResolver: true,
  };
}

function toleratingSection(
  drainBehavior: DrainBehavior = "wait",
): WorkflowDefinition {
  const section: Primitive = {
    kind: "onTrigger",
    id: "",
    on: { type: "mail", to: "run_sec@t.example" },
    body: { ref: "body-ref" },
    drainBehavior,
    onBodyFailure: "tolerate",
  };
  return defineWorkflow({ id: "on-trigger-tolerate", steps: { section } });
}

// The body's next() blocks until the section's abort fires, then settles
// `failed` -- exactly what `createSuspendableChildHandle` does on a
// parent-abort local teardown.
const bodyFailingOnAbort: SpawnSuspendableChild = async ({ signal }) => {
  let done = false;
  return {
    next: async () => {
      if (done) throw new Error("next after terminal");
      done = true;
      if (!signal.aborted) {
        await new Promise<void>((r) =>
          signal.addEventListener("abort", () => r(), { once: true }),
        );
      }
      return { kind: "terminal", terminalStatus: "failed" };
    },
    resume: async () => undefined,
    deliverSignal: async () => undefined,
    ...noParkReleases,
  };
};

describe("tolerate section on a parent-abort local teardown", () => {
  test("a body that settles failed on abort ends the section, it does not re-arm", async () => {
    const runId = "sec-tol-abort";
    const repoStore = createInMemoryRepoStore();
    const channel = createInMemorySignalChannel();

    const def = toleratingSection();
    const run = runtimeRun(
      def,
      buildEnv({
        def,
        repoStore,
        signalChannel: channel,
        spawnSuspendableChild: bodyFailingOnAbort,
      }),
      { runId, triggerPayload: { text: "event-0" } },
    );

    // The body is spawned and its next() is pending (container awaiting the
    // terminal, NOT proxy-parked). Cancel: the section step-local abort fires,
    // the body settles failed, and runOnTrigger reaches the tolerate check.
    await waitForEvent(repoStore, runId, (e) => e.kind === "ChildSpawned");
    await run.cancel("supervisor-operator", "operator teardown");

    // The regression this guards is a re-arm onto an input park whose signal is
    // already aborted: the section would never end, so this await would never
    // resolve. A hang is caught by the lane timeout, which is where
    // CONVENTIONS.md puts that failsafe and which can be raised for a test that
    // is legitimately slow; racing a wall-clock deadline here would instead
    // fail a run that was merely slow.
    const result = await run.complete;
    expect(result.terminalStatus).toBe("cancelled");

    // Ended, not re-armed -- the same pair the crash-resume sibling asserts. A
    // re-arm would spawn a second body for the next event and park the
    // container on an input signal; neither is in the log.
    const log = await repoStore.read(runId);
    expect(log.filter((e) => e.kind === "ChildSpawned").length).toBe(1);
    expect(
      log.some((e) => e.kind === "SignalAwaited" && e.parkKind === "input"),
    ).toBe(false);
    // The teardown is durable on the record a crash resume reads.
    expect(log.filter((e) => e.kind === "ChildCompleted")).toMatchObject([
      { terminalStatus: "failed", abortedTeardown: true },
    ]);
  });

  test("an abort teardown's ChildCompleted is durable before the section's StepFailed", async () => {
    // A crash before the section settles must find the teardown on the log: a
    // resume records a lost ChildCompleted from the body's log, without the
    // `abortedTeardown` that ends a `tolerate` section.
    const runId = "sec-tol-abort-flush";
    const { repoStore, batches } = batchRecordingStore(runId);
    const def = toleratingSection("cancel");
    const drainController = new AbortController();
    const run = runtimeRun(
      def,
      buildEnv({
        def,
        repoStore,
        signalChannel: createInMemorySignalChannel(),
        spawnSuspendableChild: bodyFailingOnAbort,
        drain: {
          signal: drainController.signal,
          behaviorFor: (stepId) => resolveDrainBehavior(def, stepId),
        },
      }),
      { runId, triggerPayload: { text: "event-0" } },
    );

    // A drain tears down the `cancel`-behavior section; it settles StepFailed.
    await waitForEvent(repoStore, runId, (e) => e.kind === "ChildSpawned");
    drainController.abort();
    await run.complete;

    const completedAt = batches.findIndex((kinds) =>
      kinds.includes("ChildCompleted"),
    );
    const settledAt = batches.findIndex((kinds) =>
      kinds.includes("StepFailed"),
    );
    expect(completedAt).toBeGreaterThanOrEqual(0);
    expect(settledAt).toBeGreaterThan(completedAt);
    const log = await repoStore.read(runId);
    expect(log.filter((e) => e.kind === "ChildCompleted")).toMatchObject([
      { terminalStatus: "failed", abortedTeardown: true },
    ]);
  });

  test("crash-resume of an abort-teardown tolerate section stays ended, does not resurrect", async () => {
    const runId = "sec-tol-abort-resume";
    const bodyRunId = sectionBodyRunId(runId, "section", 0);
    // The crash window: the abort-teardown body settled `failed` with
    // `abortedTeardown` durably recorded, but the container had not yet
    // committed its own StepFailed. Absent the durable teardown cause, the
    // resume classifier would see `failed` + `tolerate` and re-arm the section
    // for the next event -- resurrecting a section the drain/cancel tore down.
    const at = new Date(0).toISOString();
    const seed: WorkflowEvent[] = [
      {
        kind: "RunStarted",
        seq: 1,
        at,
        runId,
        definitionHash: "x",
        trigger: { type: "manual", payload: { text: "event-0" } },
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
        kind: "ChildSpawned",
        seq: 3,
        at,
        stepId: "section",
        childRunId: bodyRunId,
        childDefinitionRef: "body-ref",
      },
      {
        kind: "ChildCompleted",
        seq: 4,
        at,
        childRunId: bodyRunId,
        terminalStatus: "failed",
        abortedTeardown: true,
      },
    ];
    const repoStore = createInMemoryRepoStore();
    await repoStore.appendBatch(runId, seed);
    let spawns = 0;
    const spawnSuspendableChild: SpawnSuspendableChild = async () => {
      spawns += 1;
      return {
        next: async () => ({ kind: "terminal", terminalStatus: "completed" }),
        resume: async () => undefined,
        deliverSignal: async () => undefined,
        ...noParkReleases,
      };
    };
    const def = toleratingSection();
    const run = runtimeRun(
      def,
      buildEnv({
        def,
        repoStore,
        signalChannel: createInMemorySignalChannel(),
        spawnSuspendableChild,
      }),
      { runId, resumeFromEvents: seed },
    );

    const result = await run.complete;
    // The abort-teardown section ends (RunFailed); it does NOT resurrect to
    // await the next event under `tolerate`.
    expect(result.terminalStatus).toBe("failed");
    const log = await repoStore.read(runId);
    expect(spawns).toBe(0);
    expect(log.filter((e) => e.kind === "ChildSpawned").length).toBe(1);
    expect(
      log.some((e) => e.kind === "SignalAwaited" && e.parkKind === "input"),
    ).toBe(false);
  });
});
