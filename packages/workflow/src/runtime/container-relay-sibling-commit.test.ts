// A container records its relay await while a sibling step of the same run is
// still running. The container reads the run state before it commits the
// `SignalAwaited`. A sibling commit that lands between that read and that
// commit moves the seq the commit chain gives the `SignalAwaited`. The
// container must then find the signal its await paired with at the seq the
// await landed at, not at the seq its read predicted.
//
// A loop container addresses its relay by name. Its await consumes a signal
// queued before it, and the container binds that signal from the log.
//
// A resumed onTrigger container addresses its relay by correlation id. The
// signal lands after its await, but before the relay race subscribes to the
// channel, so the race can find it only in the log. The race reads the
// correlation id from the await at its seq. At a wrong seq it finds no await,
// does not bind the signal, and waits on a channel that never delivers it.
import { expect, test } from "bun:test";

import { createDefaultDirectorRegistry } from "@intx/agent";
import {
  action,
  awaitSignal,
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createLoopIterationHandle,
  createNoopDrainController,
  defineWorkflow,
  enumerateInlineLoopBodies,
  loop,
  runtimeRun,
  sectionBodyRunId,
  type LoopFn,
  type Primitive,
  type RepoStore,
  type SpawnSuspendableChild,
  type WorkflowDefinition,
  type WorkflowEvent,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";

import { whenQuiet } from "./activity";
import { withRunCommitBarrier } from "./commit-chain";

const RUN_ID = "relay-sibling-commit";

const loopFns = (ref: string): LoopFn => {
  if (ref === "cont") return () => false;
  if (ref === "thread") return () => null;
  throw new Error(`unknown loop fn ${ref}`);
};

const workflow: WorkflowDefinition = defineWorkflow({
  id: "relay-sibling-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: defineWorkflow({
        id: "relay-sibling-body",
        trigger: { type: "manual" },
        steps: { hold: awaitSignal({ name: "go" }) },
      }),
      while: "cont",
      carry: "thread",
      maxIterations: 2,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
    side: action({ handler: "side" }),
  },
});

function calledFrom(fn: string): boolean {
  return (new Error().stack ?? "").includes(fn);
}

test("a sibling commit before the relay await lands does not lose the paired signal", async () => {
  const inner = createInMemoryRepoStore();
  const relayReadHeld = Promise.withResolvers<undefined>();
  const siblingLanded = Promise.withResolvers<undefined>();
  let held = false;

  // A `go` that reaches the run log before the container awaits it. The
  // container's `SignalAwaited` consumes it from the queue.
  async function queueSignal(): Promise<void> {
    await withRunCommitBarrier({ repoStore: inner }, RUN_ID, async () => {
      const log = await inner.read(RUN_ID);
      await inner.append(RUN_ID, {
        kind: "SignalReceived",
        seq: (log.at(-1)?.seq ?? 0) + 1,
        at: new Date().toISOString(),
        signalName: "go",
        signalId: "signal-1",
        payload: { ok: true },
      });
    });
  }

  // Hold the container's first state read on a snapshot of the log until the
  // sibling's `StepCompleted` is durable. The container then builds its
  // `SignalAwaited` from a state that does not hold the sibling's event.
  const store: RepoStore = {
    ...inner,
    read: async (id, afterSeq) => {
      if (id !== RUN_ID || held || !calledFrom("driveContainerSignalRelay")) {
        return inner.read(id, afterSeq);
      }
      held = true;
      await queueSignal();
      const snapshot = [...(await inner.read(id, afterSeq))];
      relayReadHeld.resolve(undefined);
      await siblingLanded.promise;
      return snapshot;
    },
    appendBatch: async (id, events) => {
      await inner.appendBatch(id, events);
      if (
        id === RUN_ID &&
        events.some((e) => e.kind === "StepCompleted" && e.stepId === "side")
      ) {
        siblingLanded.resolve(undefined);
      }
    },
  };

  const clock = (): Date => new Date();
  const env: WorkflowRuntimeEnv = {
    repoStore: store,
    scheduler: createInMemoryScheduler({ repoStore: store, clock }),
    signalChannel: createInMemorySignalChannel(),
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: () => {
      throw new Error("no agents here");
    },
    invokeAction: async () => {
      await relayReadHeld.promise;
      return { output: 1 };
    },
    spawnChild: () => {
      throw new Error("no child workflows here");
    },
    clock,
    newId: (prefix) => `${prefix}-${Math.random().toString(36).slice(2, 8)}`,
    drain: createNoopDrainController(workflow),
    hasUpstreamSignalResolver: true,
    loopFns,
  };
  const bodies = new Map(
    enumerateInlineLoopBodies(workflow).map((b) => [b.ref, b.definition]),
  );
  env.spawnLoopIteration = async (args) => {
    const definition = bodies.get(args.definitionRef);
    if (definition === undefined) throw new Error(args.definitionRef);
    return createLoopIterationHandle(env, {
      definition,
      childRunId: args.childRunId,
      input: args.input,
      depth: args.depth,
      maxChildSpawnDepth: args.maxChildSpawnDepth,
      stepPathPrefix: args.stepPathPrefix,
      signal: args.signal,
      signalChannel: createInMemorySignalChannel(),
    });
  };

  const result = await runtimeRun(workflow, env, { runId: RUN_ID }).complete;

  expect(held).toBe(true);
  const log = await inner.read(RUN_ID);
  const awaited = log.find(
    (e) => e.kind === "SignalAwaited" && e.stepId === "rework",
  );
  const sibling = log.find(
    (e) => e.kind === "StepCompleted" && e.stepId === "side",
  );
  expect(sibling?.seq).toBeLessThan(awaited?.seq ?? 0);
  expect(log.filter((e) => e.kind === "StepFailed")).toEqual([]);
  expect(result.terminalStatus).toBe("completed");
  expect(result.outputs.side).toBe(1);
});

const SECTION_RUN_ID = "relay-sibling-commit-section";
const at = new Date().toISOString();

// A body parked on one author gate. A delivery on that gate releases it, and
// the body then completes.
function parkedOnGo(): {
  spawn: SpawnSuspendableChild;
  delivered: { name: string; payload: unknown; signalId: string }[];
} {
  const delivered: { name: string; payload: unknown; signalId: string }[] = [];
  const released = Promise.withResolvers<undefined>();
  const terminal = {
    kind: "terminal",
    terminalStatus: "completed",
  } as const;
  const spawn: SpawnSuspendableChild = async () => ({
    next: async (onWake) => {
      await released.promise;
      onWake();
      return terminal;
    },
    resume: () => Promise.reject(new Error("this body has no approval")),
    deliverSignal: async (name, payload, signalId) => {
      delivered.push({ name, payload, signalId });
      released.resolve(undefined);
    },
    readParkRelease: async () =>
      delivered.length === 0 ? { kind: "open" } : terminal,
    waitForParkRelease: async (_name, abort) => {
      await Promise.race([
        released.promise,
        new Promise((_resolve, reject) => {
          abort.addEventListener("abort", () => {
            reject(new Error("aborted"));
          });
        }),
      ]);
      return terminal;
    },
  });
  return { spawn, delivered };
}

test("a sibling commit before a resumed section's relay await lands does not lose the correlated signal", async () => {
  const inner = createInMemoryRepoStore();
  const relayReadHeld = Promise.withResolvers<undefined>();
  const siblingLanded = Promise.withResolvers<undefined>();
  const signalLogged = Promise.withResolvers<undefined>();
  const inputParked = Promise.withResolvers<undefined>();
  let held = false;
  let signalCommitted = false;

  // The section was mid-event at the crash: its body is parked on `go`, and
  // the section never recorded a relay await for it.
  const bodyRunId = sectionBodyRunId(SECTION_RUN_ID, "section", 0);
  await inner.appendBatch(bodyRunId, [
    {
      kind: "RunStarted",
      seq: 1,
      at,
      runId: bodyRunId,
      definitionHash: "x",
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
      signalName: "go",
    },
  ]);
  const seed: WorkflowEvent[] = [
    {
      kind: "RunStarted",
      seq: 1,
      at,
      runId: SECTION_RUN_ID,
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
  ];
  await inner.appendBatch(SECTION_RUN_ID, seed);

  // A host commits `go` for the relay's correlation id after the relay await
  // is durable. Its publish went out before the race subscribed to the
  // channel, so the channel does not hand it over and the signal is only in
  // the log when the race reads it.
  async function commitSignal(): Promise<void> {
    await withRunCommitBarrier(
      { repoStore: inner },
      SECTION_RUN_ID,
      async () => {
        const log = await inner.read(SECTION_RUN_ID);
        const relay = log.find(
          (e) =>
            e.kind === "SignalAwaited" &&
            e.stepId === "section" &&
            e.parkKind === "signal-relay",
        );
        if (
          relay?.kind !== "SignalAwaited" ||
          relay.correlationId === undefined
        ) {
          throw new Error("no correlated relay await is durable");
        }
        await inner.append(SECTION_RUN_ID, {
          kind: "SignalReceived",
          seq: (log.at(-1)?.seq ?? 0) + 1,
          at: new Date().toISOString(),
          signalName: "go",
          signalId: "signal-1",
          payload: { ok: true },
          correlationId: relay.correlationId,
        });
      },
    );
    signalLogged.resolve(undefined);
  }

  // Hold the container's first relay state read until the sibling's
  // `StepCompleted` is durable, as above. Commit the signal on the race's
  // log read, after the race has subscribed to the channel.
  const store: RepoStore = {
    ...inner,
    read: async (id, afterSeq) => {
      if (id !== SECTION_RUN_ID) return inner.read(id, afterSeq);
      if (!signalCommitted && calledFrom("raceChildSignalRelease")) {
        signalCommitted = true;
        await commitSignal();
        return inner.read(id, afterSeq);
      }
      if (held || !calledFrom("driveContainerSignalRelay")) {
        return inner.read(id, afterSeq);
      }
      held = true;
      const snapshot = [...(await inner.read(id, afterSeq))];
      relayReadHeld.resolve(undefined);
      await siblingLanded.promise;
      return snapshot;
    },
    appendBatch: async (id, events) => {
      await inner.appendBatch(id, events);
      if (id !== SECTION_RUN_ID) return;
      if (
        events.some((e) => e.kind === "StepCompleted" && e.stepId === "side")
      ) {
        siblingLanded.resolve(undefined);
      }
      if (
        events.some((e) => e.kind === "SignalAwaited" && e.parkKind === "input")
      ) {
        inputParked.resolve(undefined);
      }
    },
  };

  const section: Primitive = {
    kind: "onTrigger",
    id: "",
    on: { type: "mail", to: "run_sec@t.example" },
    body: { ref: "body-ref" },
    drainBehavior: "wait",
  };
  const sectionWorkflow = defineWorkflow({
    id: "relay-sibling-section",
    steps: { section, side: action({ handler: "side" }) },
  });
  const body = parkedOnGo();
  const clock = (): Date => new Date();
  const env: WorkflowRuntimeEnv = {
    repoStore: store,
    scheduler: createInMemoryScheduler({ repoStore: store, clock }),
    signalChannel: createInMemorySignalChannel(),
    blobs: createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep: () => {
      throw new Error("no agents here");
    },
    invokeAction: async () => {
      await relayReadHeld.promise;
      return { output: 1 };
    },
    spawnChild: () => {
      throw new Error("no child workflows here");
    },
    spawnSuspendableChild: body.spawn,
    clock,
    newId: (prefix) => `${prefix}-${Math.random().toString(36).slice(2, 8)}`,
    drain: createNoopDrainController(sectionWorkflow),
    hasUpstreamSignalResolver: true,
  };

  const run = runtimeRun(sectionWorkflow, env, {
    runId: SECTION_RUN_ID,
    resumeFromEvents: seed,
  });
  try {
    // Nothing else delivers the signal. A race that does not bind it from
    // the log waits for the channel, and the process goes quiet with the
    // body still parked.
    await signalLogged.promise;
    await whenQuiet();
    expect(body.delivered).toEqual([
      { name: "go", payload: { ok: true }, signalId: "signal-1" },
    ]);
    // The section never completes. The event's body completed once the
    // section re-arms on the input park for the next event.
    await inputParked.promise;
  } finally {
    await run.cancel("supervisor-operator", "test done");
    await run.complete.catch(() => undefined);
  }

  expect(held).toBe(true);
  const log = await inner.read(SECTION_RUN_ID);
  const awaited = log.find(
    (e) =>
      e.kind === "SignalAwaited" &&
      e.stepId === "section" &&
      e.parkKind === "signal-relay",
  );
  const sibling = log.find(
    (e) => e.kind === "StepCompleted" && e.stepId === "side",
  );
  expect(sibling?.seq).toBeLessThan(awaited?.seq ?? 0);
  expect(log.filter((e) => e.kind === "StepFailed")).toEqual([]);
});
