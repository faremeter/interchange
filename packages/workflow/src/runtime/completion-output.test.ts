import { expect, test } from "bun:test";

import { createDefaultDirectorRegistry } from "@intx/agent";
import {
  action,
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createNoopDrainController,
  defineWorkflow,
  runtimeRun,
  type RepoStore,
} from "@intx/workflow";
import { isTerminalRunEvent } from "@intx/workflow/state-machine";

import {
  isQuiet,
  settleActivity,
  waitIdle,
  whenQuiet,
  type ActivityDecision,
} from "./activity";

test("a completion during the scheduler's read survives a stale snapshot", async () => {
  const definition = defineWorkflow({
    id: "late-snapshot",
    trigger: { type: "manual" },
    steps: {
      sibling: action({ handler: "sibling" }),
      producer: action({ handler: "producer" }),
      consumer: action({
        handler: "consumer",
        after: ["producer"],
        input: { from: "steps.producer.output" },
      }),
    },
  });
  const inner = createInMemoryRepoStore();
  expect(isQuiet()).toBe(true);
  const producerStarted = Promise.withResolvers<undefined>();
  const finishProducer = Promise.withResolvers<undefined>();
  let beforeWake: ActivityDecision | undefined;
  const repoStore: RepoStore = {
    ...inner,
    async read(...args) {
      if (beforeWake === undefined || beforeWake.stillHolds()) {
        return inner.read(...args);
      }
      beforeWake = undefined;
      const snapshot = [...(await inner.read(...args))];
      finishProducer.resolve(undefined);
      // With the scheduler idle on this read, only the producer counts as
      // work. Return the old tip once its runner has actually settled.
      await waitIdle(() => whenQuiet());
      return snapshot;
    },
  };
  const clock = () => new Date();
  const result = await runtimeRun(definition, {
    repoStore,
    scheduler: createInMemoryScheduler({ repoStore, clock }),
    signalChannel: createInMemorySignalChannel(),
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: async () => ({ output: null }),
    invokeAction: async ({ handler, input }) => {
      if (handler === "sibling") {
        await producerStarted.promise;
        // Both actions have started. Only the scheduler can resume next,
        // when this sibling settles and wakes it.
        beforeWake = await settleActivity();
      }
      if (handler === "producer") {
        producerStarted.resolve(undefined);
        await finishProducer.promise;
        return { output: "ready" };
      }
      return { output: input };
    },
    spawnChild: async () => {
      throw new Error("unexpected child workflow");
    },
    clock,
    newId: (prefix) => `${prefix}-${crypto.randomUUID()}`,
    drain: createNoopDrainController(definition),
    hasUpstreamSignalResolver: true,
  }).complete;
  expect(result.terminalStatus).toBe("completed");
  expect(result.outputs.consumer).toBe("ready");
});

test.each([
  {
    scenario: "dependent",
    name: "a sibling's completion cannot start a dependent before its input is published",
  },
  {
    scenario: "terminal",
    name: "a run publishes every output when its last completion acknowledgement is delayed",
  },
  {
    scenario: "cancel",
    name: "cancellation during the last completion acknowledgement still settles the run",
  },
])("$name", async ({ scenario }) => {
  const definition = defineWorkflow({
    id: `completion-output-${scenario}`,
    trigger: { type: "manual" },
    steps: {
      sibling: action({ handler: "sibling" }),
      producer: action({ handler: "producer" }),
      ...(scenario === "dependent"
        ? {
            consumer: action({
              handler: "consumer",
              after: ["producer"],
              input: { from: "steps.producer.output" },
            }),
          }
        : {}),
    },
  });
  const inner = createInMemoryRepoStore();
  const releaseAcknowledgement = Promise.withResolvers<undefined>();
  const cancellation = Promise.withResolvers<undefined>();
  let cancellationRequested = false;
  let acknowledgementHeld = false;
  let readBeforeAcknowledgement = false;
  const repoStore: RepoStore = {
    ...inner,
    async appendBatch(runId, events) {
      await inner.appendBatch(runId, events);
      if (
        events.some(
          (event) =>
            event.kind === "RunCompleted" || event.kind === "RunCancelled",
        )
      ) {
        expect(acknowledgementHeld).toBe(false);
      }
      if (
        events.some(
          (event) =>
            event.kind === "StepCompleted" && event.stepId === "producer",
        )
      ) {
        // The supervisor's commit is visible on disk before the child's
        // write acknowledgement arrives. A sibling wakes the scheduler here.
        acknowledgementHeld = true;
        await releaseAcknowledgement.promise;
        acknowledgementHeld = false;
      }
    },
    async read(runId) {
      const events = await inner.read(runId);
      if (acknowledgementHeld) {
        readBeforeAcknowledgement = true;
        if (scenario === "cancel" && !cancellationRequested) {
          cancellationRequested = true;
          void run
            .cancel("self", "cancel while completion is acknowledged")
            .then(() => cancellation.resolve(undefined), cancellation.reject);
        }
        releaseAcknowledgement.resolve(undefined);
      }
      return events;
    },
  };
  const clock = () => new Date();
  const inputs: unknown[] = [];
  const run = runtimeRun(
    definition,
    {
      repoStore,
      scheduler: createInMemoryScheduler({ repoStore, clock }),
      signalChannel: createInMemorySignalChannel(),
      blobs: createInMemoryBlobSubstrate(),
      directors: createDefaultDirectorRegistry(),
      authorize: async () => ({
        effect: "allow",
        matchingGrants: [],
        resolvedBy: null,
      }),
      invokeStep: async () => ({ output: null }),
      invokeAction: async (request) => {
        if (request.handler === "consumer") inputs.push(request.input);
        return {
          output: request.handler === "producer" ? { value: "ready" } : null,
        };
      },
      spawnChild: async () => {
        throw new Error("unexpected child workflow");
      },
      clock,
      newId: (prefix) => `${prefix}-${crypto.randomUUID()}`,
      drain: createNoopDrainController(definition),
      hasUpstreamSignalResolver: true,
    },
    { runId: `completion-output-${scenario}` },
  );
  const [result] = await Promise.all([
    run.complete,
    scenario === "cancel" ? cancellation.promise : Promise.resolve(),
  ]);

  expect(readBeforeAcknowledgement).toBe(true);
  expect(result.terminalStatus).toBe(
    scenario === "cancel" ? "cancelled" : "completed",
  );
  expect(
    result.events.filter(isTerminalRunEvent).map((event) => event.kind),
  ).toEqual([scenario === "cancel" ? "RunCancelled" : "RunCompleted"]);
  expect(result.events.map((event) => event.seq)).toEqual(
    result.events.map((_, i) => i + 1),
  );
  expect(result.outputs).toEqual({
    sibling: null,
    producer: { value: "ready" },
    ...(scenario === "dependent" ? { consumer: null } : {}),
  });
  expect(inputs).toEqual(scenario === "dependent" ? [{ value: "ready" }] : []);
});

test.each([
  {
    acknowledgement: "succeeds",
    name: "a run settles only after the completion that completed it is acknowledged",
  },
  {
    acknowledgement: "fails",
    name: "a run fails when the completion that completed it fails after it is visible",
  },
])("$name", async ({ acknowledgement }) => {
  const writeFailure = new Error("completion write not durable");
  const definition = defineWorkflow({
    id: `completion-output-completes-run-${acknowledgement}`,
    trigger: { type: "manual" },
    steps: {
      sibling: action({ handler: "sibling" }),
      producer: action({ handler: "producer" }),
    },
  });
  const inner = createInMemoryRepoStore();
  const producerMayFinish = Promise.withResolvers<undefined>();
  const loopReadMayRun = Promise.withResolvers<undefined>();
  const releaseAcknowledgement = Promise.withResolvers<undefined>();
  let holdNextRead = false;
  let acknowledgementHeld = false;
  let producerCompletedRun = false;
  const repoStore: RepoStore = {
    ...inner,
    async appendBatch(runId, events) {
      await inner.appendBatch(runId, events);
      if (
        events.some(
          (event) =>
            event.kind === "StepCompleted" && event.stepId === "sibling",
        )
      ) {
        // The sibling's runner settles and wakes the loop, whose reload is
        // the next read.
        holdNextRead = true;
      }
      if (
        events.some(
          (event) =>
            event.kind === "StepCompleted" && event.stepId === "producer",
        )
      ) {
        producerCompletedRun = events.some(
          (event) => event.kind === "RunCompleted",
        );
        // The supervisor's commit is visible on disk before the child's
        // write acknowledgement arrives, and the loop's reload reads it.
        acknowledgementHeld = true;
        loopReadMayRun.resolve(undefined);
        // The run settles without I/O, so a run that does not wait for this
        // write settles before the next turn of the event loop.
        setImmediate(() => releaseAcknowledgement.resolve(undefined));
        await releaseAcknowledgement.promise;
        acknowledgementHeld = false;
        if (acknowledgement === "fails") throw writeFailure;
      }
    },
    async read(...args) {
      if (holdNextRead) {
        holdNextRead = false;
        producerMayFinish.resolve(undefined);
        await loopReadMayRun.promise;
      }
      return inner.read(...args);
    },
  };
  const clock = () => new Date();
  const run = runtimeRun(
    definition,
    {
      repoStore,
      scheduler: createInMemoryScheduler({ repoStore, clock }),
      signalChannel: createInMemorySignalChannel(),
      blobs: createInMemoryBlobSubstrate(),
      directors: createDefaultDirectorRegistry(),
      authorize: async () => ({
        effect: "allow",
        matchingGrants: [],
        resolvedBy: null,
      }),
      invokeStep: async () => ({ output: null }),
      invokeAction: async (request) => {
        if (request.handler !== "producer") return { output: null };
        await producerMayFinish.promise;
        return { output: { value: "ready" } };
      },
      spawnChild: async () => {
        throw new Error("unexpected child workflow");
      },
      clock,
      newId: (prefix) => `${prefix}-${crypto.randomUUID()}`,
      drain: createNoopDrainController(definition),
      hasUpstreamSignalResolver: true,
    },
    { runId: `completion-output-completes-run-${acknowledgement}` },
  );
  const settled = await run.complete.then(
    (result) => ({ ok: true as const, result }),
    (cause: unknown) => ({ ok: false as const, cause }),
  );
  const settledWhileAcknowledgementHeld = acknowledgementHeld;

  expect(producerCompletedRun).toBe(true);
  expect(settledWhileAcknowledgementHeld).toBe(false);
  if (acknowledgement === "fails") {
    expect(settled).toEqual({ ok: false, cause: writeFailure });
    return;
  }
  if (!settled.ok) throw settled.cause;
  const { result } = settled;
  expect(result.terminalStatus).toBe("completed");
  expect(result.outputs).toEqual({
    sibling: null,
    producer: { value: "ready" },
  });
});
