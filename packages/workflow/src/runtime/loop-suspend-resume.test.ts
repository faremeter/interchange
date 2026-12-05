// Crash-resume durability for a suspended loop iteration body.
//
// A loop iteration runs through the suspendable-child seam, so a body parked on
// an author `awaitSignal` (or an agent `step` on an approval gate) proxies its
// park up onto the loop CONTAINER step as `awaiting-signal`. When the process
// dies while parked, a fresh run re-drives the durable log: `runLoop` re-derives
// its cursor, `planLoopResume` classifies the parked/mid-relay iteration, and
// the drive re-links it -- re-establishing the container's signal-relay race,
// relaying a signal delivered but not relayed before the crash, or re-adopting
// an approval park -- WITHOUT re-running the body's already-completed pre-park
// steps.
//
// Each test runs a body to a real park (a consistent store keeps both the parent
// and child logs), captures that durable state, then resumes against a fresh
// store seeded with it -- the faithful crash model.

import { describe, test, expect } from "bun:test";

import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
import { signalName } from "@intx/types";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { ConversationTurn } from "@intx/types/conversation";

import {
  action,
  awaitSignal,
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createNoopDrainController,
  createSpawnLoopIteration,
  defineWorkflow,
  enumerateInlineLoopBodies,
  loop,
  loopBodyRunId,
  runtimeRun,
  step,
  type ActionInvoker,
  type BlobSubstrate,
  type LoopFn,
  type RepoStore,
  type SignalChannel,
  type LoadParkedApproval,
  type ReadParkedApprovalOps,
  type StepInvoker,
  type WorkflowAuthorizeFn,
  type WorkflowDefinition,
  type WorkflowEvent,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";
import {
  createObservedSignalChannel,
  waitForEvent,
  waitForNthEvent,
} from "@intx/workflow/testing";

import { resolveDrainBehavior, type DrainController } from "./drain";
import { createTerminalChildHandle } from "./suspendable-child-handle";
import { bodyLeavingApprovalUnderRelay } from "./suspendable-child-handle.test-helpers";

const loopFns = (ref: string): LoopFn => {
  // Converge after the first iteration; `carry` is unused but must resolve.
  if (ref === "cont") return () => false;
  // Continue while the threaded carry is still below 1, so a loop seeded at 0
  // runs exactly two iterations (input 0, then the carried 1) before converging.
  if (ref === "twice")
    return (_o, currentInput) =>
      (typeof currentInput === "number" ? currentInput : 0) < 1;
  // Never converge on its own, so the loop runs until it hits maxIterations.
  if (ref === "always") return () => true;
  if (ref === "next")
    return (_o, currentInput) =>
      typeof currentInput === "number" ? currentInput + 1 : 0;
  throw new Error(`unknown loop fn ${ref}`);
};

const noopInvokeStep: StepInvoker = () => {
  throw new Error("loop suspend-resume test: invokeStep must not be called");
};

function buildEnv(args: {
  parentDef: WorkflowDefinition;
  repoStore: RepoStore;
  blobs: BlobSubstrate;
  signalChannel: SignalChannel;
  invokeAction: ActionInvoker;
  invokeStep?: StepInvoker;
  drain?: DrainController;
  loadParkedApproval?: LoadParkedApproval;
  readParkedApprovalOps?: ReadParkedApprovalOps;
}): WorkflowRuntimeEnv {
  const clock = (): Date => new Date();
  const authorize: WorkflowAuthorizeFn = async () => ({
    effect: "allow",
    matchingGrants: [],
    resolvedBy: null,
  });
  const env: WorkflowRuntimeEnv = {
    repoStore: args.repoStore,
    scheduler: createInMemoryScheduler({ repoStore: args.repoStore, clock }),
    signalChannel: args.signalChannel,
    blobs: args.blobs,
    directors: createDefaultDirectorRegistry(),
    authorize,
    invokeStep: args.invokeStep ?? noopInvokeStep,
    invokeAction: args.invokeAction,
    spawnChild: async () => createTerminalChildHandle("completed"),
    clock,
    newId: (prefix) => `${prefix}-${Math.random().toString(36).slice(2, 8)}`,
    drain: args.drain ?? createNoopDrainController(args.parentDef),
    hasUpstreamSignalResolver: true,
    loopFns,
    ...(args.loadParkedApproval !== undefined
      ? { loadParkedApproval: args.loadParkedApproval }
      : {}),
    ...(args.readParkedApprovalOps !== undefined
      ? { readParkedApprovalOps: args.readParkedApprovalOps }
      : {}),
  };
  const loopBodies = new Map(
    enumerateInlineLoopBodies(args.parentDef).map((b) => [b.ref, b.definition]),
  );
  env.spawnLoopIteration = createSpawnLoopIteration(env, loopBodies);
  return env;
}

// Wait for the container step's `count`-th park on the given kind, mirroring
// on-trigger-run.test.ts's waitForPark. Strict equality on the optional
// `parkKind` field: the reducer reads an absent parkKind as "approval", this
// does not, and no caller here relies on the reducer's reading.
async function waitForContainerPark(
  repoStore: RepoStore,
  runId: string,
  parkKind: "approval" | "signal-relay",
  count: number,
): Promise<string> {
  const event = await waitForNthEvent(
    repoStore,
    runId,
    (e) => e.kind === "SignalAwaited" && e.parkKind === parkKind,
    count,
  );
  if (event.kind !== "SignalAwaited") {
    throw new Error(`expected SignalAwaited, got ${event.kind}`);
  }
  return event.signalName;
}

// Copy a captured child log verbatim into the resume store so the re-spawned
// body re-adopts its parked gate (the drive reads runs/<childRunId> for the
// child's resumeFromEvents), the consistent-store crash model.
async function seedChildLog(
  repoStore: RepoStore,
  childRunId: string,
  events: readonly WorkflowEvent[],
): Promise<void> {
  for (const event of events) {
    await repoStore.append(childRunId, event);
  }
}

// Reconstruct a pre-relay-flush crash window: drop a container's signal-relay
// `SignalAwaited` (and everything after) so the container step is left in-flight
// with no relay await, as if the crash landed before that flush.
function truncateBeforeRelay(
  log: readonly WorkflowEvent[],
  containerStepId: string,
): WorkflowEvent[] {
  const idx = log.findIndex(
    (e) =>
      e.kind === "SignalAwaited" &&
      e.parkKind === "signal-relay" &&
      e.stepId === containerStepId,
  );
  if (idx < 0) {
    throw new Error(`no signal-relay await for ${containerStepId} in the log`);
  }
  return log.slice(0, idx);
}

const awaitBody = defineWorkflow({
  id: "await-body",
  trigger: { type: "manual" },
  steps: {
    // A pre-park step whose completion must NOT be re-run on resume.
    pre: action({ handler: "pre", input: { from: "trigger.payload" } }),
    hold: awaitSignal({ name: "go", after: ["pre"] }),
  },
});

const awaitParent = defineWorkflow({
  id: "await-loop-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: awaitBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

function awaitInvokeAction(preRuns: { n: number }): ActionInvoker {
  return async ({ handler }) => {
    if (handler === "pre") {
      preRuns.n += 1;
      return { output: { ran: true } };
    }
    if (handler === "escalate") return { output: "escalated" };
    throw new Error(`unknown handler ${handler}`);
  };
}

// A loop that runs TWO iterations: `while` ("twice") continues while the carried
// input is still below 1, and `carry` ("next") threads 0 -> 1. Convergence at
// iteration 2 is reachable only if the carry survives a park between iterations.
const carryParent = defineWorkflow({
  id: "await-loop-parent-carry",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: awaitBody,
      while: "twice",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

// A loop that can never converge on its own (`while` is "always") and is capped
// at a single iteration, so once that iteration completes the loop exhausts and
// routes to its onExhausted target.
const exhaustParent = defineWorkflow({
  id: "await-loop-parent-exhaust",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: awaitBody,
      while: "always",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 1,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

// Replace a loop step's inline body -- a terse way to assemble a nested fixture.
function withLoopBody(
  wf: WorkflowDefinition,
  loopStepId: string,
  body: WorkflowDefinition,
): WorkflowDefinition {
  const primitive = wf.steps[loopStepId];
  if (primitive?.kind !== "loop") {
    throw new Error(`fixture: ${loopStepId} is not a loop`);
  }
  return {
    ...wf,
    steps: { ...wf.steps, [loopStepId]: { ...primitive, body } },
  };
}

// A loop over the signal-await body, one nesting level down.
const innerAwaitParent = defineWorkflow({
  id: "inner-await-loop",
  trigger: { type: "manual" },
  steps: {
    inner: loop({
      body: awaitBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "iescalate",
    }),
    iescalate: action({ handler: "escalate", after: ["inner"] }),
  },
});

// outer loop -> inner loop -> signal-await body. Both loops converge after one
// iteration, so a single "go" delivery services the whole chain.
const nestedAwaitParent = withLoopBody(
  defineWorkflow({
    id: "nested-await-loop-parent",
    trigger: { type: "manual" },
    steps: {
      outer: loop({
        body: awaitBody,
        while: "cont",
        carry: "next",
        input: { literal: 0 },
        maxIterations: 3,
        onExhausted: "escalate",
      }),
      escalate: action({ handler: "escalate", after: ["outer"] }),
    },
  }),
  "outer",
  innerAwaitParent,
);

// The nested chain over a gate that times out to `late`. The timeout is long,
// so only a `TimerFired` the test writes ends the gate.
const timedAwaitBody = defineWorkflow({
  id: "timed-await-body",
  trigger: { type: "manual" },
  steps: {
    pre: action({ handler: "pre", input: { from: "trigger.payload" } }),
    hold: awaitSignal({
      name: "go",
      timeout: 600_000,
      onTimeout: "late",
      after: ["pre"],
    }),
    late: action({ handler: "late", after: ["hold"] }),
  },
});
const nestedTimedParent = withLoopBody(
  nestedAwaitParent,
  "outer",
  withLoopBody(innerAwaitParent, "inner", timedAwaitBody),
);

// A loop body with TWO parallel author `awaitSignal` gates, so both park at
// once and a resume can find both un-relayed.
const twoSignalBody = defineWorkflow({
  id: "two-signal-body",
  trigger: { type: "manual" },
  steps: {
    a: awaitSignal({ name: "goA" }),
    b: awaitSignal({ name: "goB" }),
  },
});

const twoSignalParent = defineWorkflow({
  id: "two-signal-loop-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: twoSignalBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

// A body that takes two signals in turn, each relayed by its container.
const sequentialSignalBody = defineWorkflow({
  id: "sequential-signal-body",
  trigger: { type: "manual" },
  steps: {
    first: awaitSignal({ name: "first" }),
    second: awaitSignal({ name: "second", after: ["first"] }),
  },
});

const sequentialSignalParent = defineWorkflow({
  id: "sequential-signal-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: sequentialSignalBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

describe("loop iteration suspend crash-resume", () => {
  test("resumes a body parked on two concurrent author signals the container had not relayed", async () => {
    const runId = "two-signal-run";
    const repoStore1 = createInMemoryRepoStore();
    const channel1 = createObservedSignalChannel();
    const env1 = buildEnv({
      parentDef: twoSignalParent,
      repoStore: repoStore1,
      blobs: createInMemoryBlobSubstrate(),
      signalChannel: channel1,
      invokeAction: awaitInvokeAction({ n: 0 }),
    });
    void runtimeRun(twoSignalParent, env1, { runId }).complete;

    // Wait until BOTH body gates are durably parked, then until the container
    // has relayed one (so there is a relay await to truncate before).
    const bodyRunId = loopBodyRunId(runId, "rework", 0);
    // Both gates park independently, so each commits its own SignalAwaited;
    // awaiting them one after the other is order-independent.
    await waitForEvent(
      repoStore1,
      bodyRunId,
      (e) => e.kind === "SignalAwaited" && e.signalName === "goA",
    );
    await waitForEvent(
      repoStore1,
      bodyRunId,
      (e) => e.kind === "SignalAwaited" && e.signalName === "goB",
    );
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    // Run 1 keeps going: it abandons the goA relay once the body surfaces goB
    // and relays goB instead. Run 2 reuses the runId and so shares its commit
    // buffer, so wait until run 1 is idle on that wait.
    await channel1.awaitAwaitedCount("goB", 1);

    const bodyLog = await repoStore1.read(bodyRunId);
    // The crash lands before either gate's relay flushed: strip the container's
    // relay await so the container step is in-flight with two un-relayed gates
    // in the body.
    const parentLog = truncateBeforeRelay(
      await repoStore1.read(runId),
      "rework",
    );

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, bodyRunId, bodyLog);
    const channel2 = createInMemorySignalChannel();
    const env2 = buildEnv({
      parentDef: twoSignalParent,
      repoStore: repoStore2,
      blobs: createInMemoryBlobSubstrate(),
      signalChannel: channel2,
      invokeAction: awaitInvokeAction({ n: 0 }),
    });

    // Both un-relayed gates are relayed, one at a time.
    const run2 = runtimeRun(twoSignalParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    await channel2.deliver("goA", { ok: true }, "sig-goA");
    await channel2.deliver("goB", { ok: true }, "sig-goB");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
  });

  test("re-establishes an awaitSignal park and resumes on a signal delivered after restart", async () => {
    const runId = "await-run";
    const blobs = createInMemoryBlobSubstrate();

    // Run 1: drive to the body's awaitSignal park, then capture the durable
    // parent + child logs at that point (the process "crashes" parked).
    const repoStore1 = createInMemoryRepoStore();
    const preRuns1 = { n: 0 };
    const env1 = buildEnv({
      parentDef: awaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns1),
    });
    void runtimeRun(awaitParent, env1, { runId }).complete;
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    const parentLog = await repoStore1.read(runId);
    const childLog = await repoStore1.read(loopBodyRunId(runId, "rework", 0));
    // The pre-park action ran once, and the body is parked (not complete).
    expect(preRuns1.n).toBe(1);
    expect(childLog.some((e) => e.kind === "ChildCompleted")).toBe(false);

    // Run 2: resume against a fresh store seeded with the captured logs and a
    // fresh signal channel; deliver the awaited signal after the restart.
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, loopBodyRunId(runId, "rework", 0), childLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: awaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const run2 = runtimeRun(awaitParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    // The in-memory channel queues the delivery until the re-established relay
    // subscribes, so ordering against the resume drive does not matter.
    await run2.signal("go", { done: true }, "sig-1");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    // The resumed body re-adopted its parked gate: the pre-park action did NOT
    // re-run on resume (0 executions in run 2, not a shared-ledger dedup).
    expect(preRuns2.n).toBe(0);
    // Converged after one iteration: onExhausted (escalate) is pruned and the
    // loop reports its outcome.
    expect("escalate" in result.outputs).toBe(false);
    expect(result.outputs.rework).toMatchObject({
      outcome: "converged",
      iterations: 1,
    });
  });

  test("a body whose log is gone starts over with its iteration's input", async () => {
    const runId = "await-run-lost-body";
    const blobs = createInMemoryBlobSubstrate();
    const repoStore1 = createInMemoryRepoStore();
    void runtimeRun(
      awaitParent,
      buildEnv({
        parentDef: awaitParent,
        repoStore: repoStore1,
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
      }),
      { runId },
    ).complete.catch(() => undefined);
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    const parentLog = await repoStore1.read(runId);

    // Only the parent log survives the restart.
    const ranPre = Promise.withResolvers<unknown>();
    const run2 = runtimeRun(
      awaitParent,
      buildEnv({
        parentDef: awaitParent,
        repoStore: createInMemoryRepoStore(),
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: async ({ handler, input }) => {
          if (handler === "pre") ranPre.resolve(input);
          return { output: { ran: true } };
        },
      }),
      { runId, resumeFromEvents: parentLog },
    );
    expect(await ranPre.promise).toBe(0);

    await run2.signal("go", { done: true }, "sig-1");
    expect((await run2.complete).terminalStatus).toBe("completed");
  });

  test("a body whose log is gone after it took a relayed signal fails instead of waiting for it again", async () => {
    const runId = "lost-body-after-input";
    const blobs = createInMemoryBlobSubstrate();
    const repoStore1 = createInMemoryRepoStore();
    const channel1 = createInMemorySignalChannel();
    void runtimeRun(
      sequentialSignalParent,
      buildEnv({
        parentDef: sequentialSignalParent,
        repoStore: repoStore1,
        blobs,
        signalChannel: channel1,
        invokeAction: awaitInvokeAction({ n: 0 }),
      }),
      { runId },
    ).complete.catch(() => undefined);
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    await channel1.deliver("first", { ok: true }, "sig-first");
    await waitForContainerPark(repoStore1, runId, "signal-relay", 2);
    const parentLog = [...(await repoStore1.read(runId))];

    // Only the parent log survives the restart.
    const result = await runtimeRun(
      sequentialSignalParent,
      buildEnv({
        parentDef: sequentialSignalParent,
        repoStore: createInMemoryRepoStore(),
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
      }),
      { runId, resumeFromEvents: parentLog },
    ).complete;
    expect(result.terminalStatus).toBe("failed");
    const failed = result.events.find((e) => e.kind === "StepFailed");
    expect(failed?.kind === "StepFailed" ? failed.error.message : "").toContain(
      "lost its log after first was delivered",
    );
  });

  // A body whose log is gone parks afresh on resume. The container already
  // carries that park out, so relaying it again would leave a relay the next
  // iteration's signal goes to.
  async function resumeWithoutBodyLog(
    runId: string,
    beforeCrash: (
      run: ReturnType<typeof runtimeRun>,
      store: RepoStore,
    ) => Promise<number>,
  ) {
    const blobs = createInMemoryBlobSubstrate();
    const repoStore1 = createInMemoryRepoStore();
    const run1 = runtimeRun(
      carryParent,
      buildEnv({
        parentDef: carryParent,
        repoStore: repoStore1,
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
      }),
      { runId },
    );
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    const lastSeq = await beforeCrash(run1, repoStore1);
    const parentLog = (await repoStore1.read(runId)).filter(
      (e) => e.seq <= lastSeq,
    );
    // The commit chain is per run id, so the first run settles before the
    // resumed one writes.
    await run1.cancel("supervisor-operator", "stop");
    await run1.complete.catch(() => undefined);

    // Only the parent log survives the restart.
    const repoStore2 = createInMemoryRepoStore();
    const run2 = runtimeRun(
      carryParent,
      buildEnv({
        parentDef: carryParent,
        repoStore: repoStore2,
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
      }),
      { runId, resumeFromEvents: parentLog },
    );
    return { run2, repoStore2 };
  }

  async function expectNextRelayIsSecondIteration(
    repoStore: RepoStore,
    runId: string,
  ): Promise<void> {
    const next = await waitForNthEvent(
      repoStore,
      runId,
      (e) => e.kind === "SignalAwaited" && e.parkKind === "signal-relay",
      2,
    );
    const log = await repoStore.read(runId);
    const secondSpawn = log.find(
      (e) =>
        e.kind === "ChildSpawned" &&
        e.childRunId === loopBodyRunId(runId, "rework", 1),
    );
    expect(secondSpawn?.seq ?? Infinity).toBeLessThan(next.seq);
    expect(log.some((e) => e.kind === "SignalAwaitAbandoned")).toBe(false);
  }

  test("a body whose log is gone has its park relayed once, so the next signal reaches the next iteration", async () => {
    const runId = "lost-body-relayed-once";
    const { run2, repoStore2 } = await resumeWithoutBodyLog(
      runId,
      async (_run, store) => (await store.read(runId)).length,
    );
    await run2.signal("go", { n: 1 }, "sig-1");
    await expectNextRelayIsSecondIteration(repoStore2, runId);
    await run2.signal("go", { n: 2 }, "sig-2");
    expect((await run2.complete).terminalStatus).toBe("completed");
  });

  test("a body whose log is gone after its container took a signal fails instead of waiting for it again", async () => {
    const runId = "lost-body-took-signal";
    const { run2 } = await resumeWithoutBodyLog(runId, async (run, store) => {
      await run.signal("go", { n: 1 }, "sig-1");
      const received = await waitForEvent(
        store,
        runId,
        (e) => e.kind === "SignalReceived" && e.signalId === "sig-1",
      );
      return received.seq;
    });
    const result = await run2.complete;
    expect(result.terminalStatus).toBe("failed");
    const failed = result.events.find((e) => e.kind === "StepFailed");
    expect(failed?.kind === "StepFailed" ? failed.error.message : "").toContain(
      "lost its log after go was delivered",
    );
  });

  test("resumes when the crash lands before the container relay await flushed", async () => {
    // The crash window between the body's leaf `SignalAwaited` flush (on the
    // body run) and the container's relay `SignalAwaited` flush (on the
    // container run): the container step is in-flight with NO relay await. On a
    // consistent store the body's parked gate is durable, so resume must
    // recover the author name from the body's own state and drive the container
    // relay FRESH. Without that, the re-adopted body re-parks silently and the
    // container blocks forever on `child.next()`.
    const runId = "pre-relay-flush-run";
    const blobs = createInMemoryBlobSubstrate();

    const repoStore1 = createInMemoryRepoStore();
    const preRuns1 = { n: 0 };
    const env1 = buildEnv({
      parentDef: awaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns1),
    });
    void runtimeRun(awaitParent, env1, { runId }).complete;
    // Let the live run reach the container relay await so ChildSpawned and the
    // body's leaf park are durable, then reconstruct the EARLIER window by
    // truncating the parent log to just before the container relay SignalAwaited.
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    const parentLogFull = await repoStore1.read(runId);
    const childLog = await repoStore1.read(loopBodyRunId(runId, "rework", 0));
    expect(
      childLog.some((e) => e.kind === "SignalAwaited" && e.signalName === "go"),
    ).toBe(true);
    expect(childLog.some((e) => e.kind === "ChildCompleted")).toBe(false);

    // Strip the container's signal-relay SignalAwaited (and everything after),
    // leaving the container step in-flight with no relay await.
    const relayIdx = parentLogFull.findIndex(
      (e) => e.kind === "SignalAwaited" && e.parkKind === "signal-relay",
    );
    expect(relayIdx).toBeGreaterThan(-1);
    const parentLog = parentLogFull.slice(0, relayIdx);
    expect(parentLog.some((e) => e.kind === "ChildSpawned")).toBe(true);

    // Resume against a consistent store (the body's parked child log survives).
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, loopBodyRunId(runId, "rework", 0), childLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: awaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const run2 = runtimeRun(awaitParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    await run2.signal("go", { done: true }, "sig-1");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    // The body re-adopted its parked gate without re-running the pre-park action.
    expect(preRuns2.n).toBe(0);
  });

  test("resumes a nested loop whose inner body is parked on a signal at the crash", async () => {
    const runId = "nested-await-run";
    const blobs = createInMemoryBlobSubstrate();

    const repoStore1 = createInMemoryRepoStore();
    const preRuns1 = { n: 0 };
    const env1 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns1),
    });
    void runtimeRun(nestedAwaitParent, env1, { runId }).complete;
    // The outer container's relay await on the root fires only after the inner
    // container AND the inner body have parked, so this waits for the whole
    // nested chain to be durable. Without the container relay composing up via
    // onSignalPark, the outer would never park here and this would time out.
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);

    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const innerBodyRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    const rootLog = await repoStore1.read(runId);
    const outerBodyLog = await repoStore1.read(outerBodyRunId);
    const innerBodyLog = await repoStore1.read(innerBodyRunId);
    expect(preRuns1.n).toBe(1);
    expect(
      innerBodyLog.some(
        (e) => e.kind === "SignalAwaited" && e.signalName === "go",
      ),
    ).toBe(true);

    // Resume against a consistent store: reseed BOTH nested child logs.
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, outerBodyRunId, outerBodyLog);
    await seedChildLog(repoStore2, innerBodyRunId, innerBodyLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const run2 = runtimeRun(nestedAwaitParent, env2, {
      runId,
      resumeFromEvents: rootLog,
    });
    await run2.signal("go", { done: true }, "sig-1");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    // The inner body re-adopted its parked gate: the pre-park action did NOT
    // re-run on resume -- the whole nested chain re-established from durable
    // state and the delivery cascaded down both container relays.
    expect(preRuns2.n).toBe(0);
  });

  test("resumes a nested loop when neither container relay flushed at the crash", async () => {
    // Partial-park window: the crash lands after the inner body's leaf gate
    // flushed but before EITHER container's relay await flushed. Neither
    // container is parked, so the outer planner classifies undefined and
    // forward-drives; re-adopting the outer body re-runs the inner loop, whose
    // planner drives its container relay fresh from the leaf gate and surfaces
    // it up so the outer's forward drive parks. It must still resume, once.
    const runId = "nested-partial-both-run";
    const blobs = createInMemoryBlobSubstrate();

    const repoStore1 = createInMemoryRepoStore();
    const preRuns1 = { n: 0 };
    const env1 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns1),
    });
    void runtimeRun(nestedAwaitParent, env1, { runId }).complete;
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);

    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const innerBodyRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    const rootLog = truncateBeforeRelay(await repoStore1.read(runId), "outer");
    const outerBodyLog = truncateBeforeRelay(
      await repoStore1.read(outerBodyRunId),
      "inner",
    );
    const innerBodyLog = await repoStore1.read(innerBodyRunId);
    expect(
      innerBodyLog.some(
        (e) => e.kind === "SignalAwaited" && e.signalName === "go",
      ),
    ).toBe(true);

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, outerBodyRunId, outerBodyLog);
    await seedChildLog(repoStore2, innerBodyRunId, innerBodyLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const run2 = runtimeRun(nestedAwaitParent, env2, {
      runId,
      resumeFromEvents: rootLog,
    });
    await run2.signal("go", { done: true }, "sig-1");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    expect(preRuns2.n).toBe(0);
  });

  test("resumes a nested loop when only the inner container relay flushed", async () => {
    // Partial-park window: the inner container's relay await IS durable but the
    // outer container's is not. The outer planner's scan of the outer body finds
    // the inner container awaiting an author name and relays it fresh;
    // re-adopting re-establishes the inner relay. It must resume, once.
    const runId = "nested-partial-outer-run";
    const blobs = createInMemoryBlobSubstrate();

    const repoStore1 = createInMemoryRepoStore();
    const preRuns1 = { n: 0 };
    const env1 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns1),
    });
    void runtimeRun(nestedAwaitParent, env1, { runId }).complete;
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);

    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const innerBodyRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    const rootLog = truncateBeforeRelay(await repoStore1.read(runId), "outer");
    const outerBodyLog = await repoStore1.read(outerBodyRunId);
    const innerBodyLog = await repoStore1.read(innerBodyRunId);

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, outerBodyRunId, outerBodyLog);
    await seedChildLog(repoStore2, innerBodyRunId, innerBodyLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const run2 = runtimeRun(nestedAwaitParent, env2, {
      runId,
      resumeFromEvents: rootLog,
    });
    await run2.signal("go", { done: true }, "sig-1");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    expect(preRuns2.n).toBe(0);
  });

  test("relays a signal delivered to the container but not relayed before the crash", async () => {
    const runId = "relay-run";
    const blobs = createInMemoryBlobSubstrate();

    const repoStore1 = createInMemoryRepoStore();
    const preRuns1 = { n: 0 };
    const env1 = buildEnv({
      parentDef: awaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns1),
    });
    void runtimeRun(awaitParent, env1, { runId }).complete;
    const relayName = await waitForContainerPark(
      repoStore1,
      runId,
      "signal-relay",
      1,
    );
    const parkedLog = await repoStore1.read(runId);
    const childLog = await repoStore1.read(loopBodyRunId(runId, "rework", 0));

    // Force the delivered-but-unrelayed window: append the container's
    // SignalReceived (the delivery that consumed the relay await, moving the
    // container to in-flight) but NO relay into the body, exactly where a crash
    // after delivery and before relay leaves the log.
    const lastSeq = parkedLog[parkedLog.length - 1]?.seq ?? 0;
    const delivered: WorkflowEvent = {
      kind: "SignalReceived",
      seq: lastSeq + 1,
      at: new Date().toISOString(),
      signalName: relayName,
      signalId: "sig-pre",
      payload: { done: true },
    };
    const parentLog = [...parkedLog, delivered];

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, loopBodyRunId(runId, "rework", 0), childLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: awaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    // No post-restart delivery: the resume relays the pre-crash signal into the
    // re-adopted body from the log.
    const result = await runtimeRun(awaitParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    }).complete;

    expect(result.terminalStatus).toBe("completed");
    expect(preRuns2.n).toBe(0);
    // Converged after one iteration: onExhausted (escalate) is pruned.
    expect("escalate" in result.outputs).toBe(false);
    expect(result.outputs.rework).toMatchObject({
      outcome: "converged",
      iterations: 1,
    });
  });

  test("relays a signal the outer container took before the crash into a body whose park is a nested relay", async () => {
    const runId = "nested-relay-run";
    const blobs = createInMemoryBlobSubstrate();

    const repoStore1 = createInMemoryRepoStore();
    const env1 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction({ n: 0 }),
    });
    void runtimeRun(nestedAwaitParent, env1, { runId }).complete.catch(
      () => undefined,
    );
    const relayName = await waitForContainerPark(
      repoStore1,
      runId,
      "signal-relay",
      1,
    );
    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const innerBodyRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    const parkedLog = await repoStore1.read(runId);
    const outerBodyLog = await repoStore1.read(outerBodyRunId);
    const innerBodyLog = await repoStore1.read(innerBodyRunId);

    // The outer container took the signal, and the crash landed before it
    // reached the outer body, whose own park is the inner container's relay.
    const lastSeq = parkedLog[parkedLog.length - 1]?.seq ?? 0;
    const delivered: WorkflowEvent = {
      kind: "SignalReceived",
      seq: lastSeq + 1,
      at: new Date().toISOString(),
      signalName: relayName,
      signalId: "sig-pre",
      payload: { done: true },
    };

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, outerBodyRunId, outerBodyLog);
    await seedChildLog(repoStore2, innerBodyRunId, innerBodyLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: nestedAwaitParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const result = await runtimeRun(nestedAwaitParent, env2, {
      runId,
      resumeFromEvents: [...parkedLog, delivered],
    }).complete;

    expect(result.terminalStatus).toBe("completed");
    expect(preRuns2.n).toBe(0);
    const innerReceived = (await repoStore2.read(innerBodyRunId)).filter(
      (e) => e.kind === "SignalReceived",
    );
    expect(innerReceived).toEqual([
      expect.objectContaining({ signalName: "go", signalId: "sig-pre" }),
    ]);
  });

  test("drops a signal the outer container took when the nested gate times out before the relay waits again", async () => {
    const runId = "nested-timed-out-run";
    const blobs = createInMemoryBlobSubstrate();
    const ran: string[] = [];
    const invokeAction: ActionInvoker = async ({ handler }) => {
      ran.push(handler);
      return { output: handler };
    };

    const repoStore1 = createInMemoryRepoStore();
    const env1 = buildEnv({
      parentDef: nestedTimedParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction,
    });
    const crash = new AbortController();
    const first = runtimeRun(nestedTimedParent, env1, {
      runId,
      localAbort: crash.signal,
    });
    const relayName = await waitForContainerPark(
      repoStore1,
      runId,
      "signal-relay",
      1,
    );
    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const innerBodyRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    // Copies, since stopping the first run appends to its logs.
    const parkedLog = [...(await repoStore1.read(runId))];
    const outerBodyLog = [...(await repoStore1.read(outerBodyRunId))];
    const innerBodyLog = [...(await repoStore1.read(innerBodyRunId))];
    // The first run's gate timer would otherwise outlive the test.
    crash.abort();
    await first.complete;

    // The outer container took the signal, and the inner gate's timer fired
    // and was committed, before the crash.
    const timerSet = innerBodyLog.find((e) => e.kind === "TimerSet");
    if (timerSet?.kind !== "TimerSet") throw new Error("the gate set no timer");
    const timerFired: WorkflowEvent = {
      kind: "TimerFired",
      seq: (innerBodyLog[innerBodyLog.length - 1]?.seq ?? 0) + 1,
      at: new Date().toISOString(),
      timerId: timerSet.timerId,
    };
    const delivered: WorkflowEvent = {
      kind: "SignalReceived",
      seq: (parkedLog[parkedLog.length - 1]?.seq ?? 0) + 1,
      at: new Date().toISOString(),
      signalName: relayName,
      signalId: "sig-pre",
      payload: { done: true },
    };

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, outerBodyRunId, outerBodyLog);
    await seedChildLog(repoStore2, innerBodyRunId, [
      ...innerBodyLog,
      timerFired,
    ]);
    ran.length = 0;
    const env2 = buildEnv({
      parentDef: nestedTimedParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction,
    });
    const result = await runtimeRun(nestedTimedParent, env2, {
      runId,
      resumeFromEvents: [...parkedLog, delivered],
    }).complete;

    expect(result.terminalStatus).toBe("completed");
    expect(ran).toEqual(["late"]);
    expect(
      (await repoStore2.read(innerBodyRunId)).some(
        (e) => e.kind === "SignalReceived",
      ),
    ).toBe(false);
  });
});

const replyTurn: ConversationTurn = {
  role: "assistant",
  content: [{ type: "text", text: "done" }],
  timestamp: 0,
};

const approvalAgent = defineAgent({
  id: "gate-agent",
  systemPrompt: "s",
  tools: [],
  capabilities: [],
  inference: { sources: [{ provider: "anthropic", model: "m" }] },
});

const approvalBody = defineWorkflow({
  id: "approval-body",
  trigger: { type: "manual" },
  steps: { s: step({ agent: approvalAgent }) },
});

const approvalParent = defineWorkflow({
  id: "approval-loop-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: approvalBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

// The approval loop, one nesting level down.
const nestedApprovalParent = withLoopBody(
  defineWorkflow({
    id: "nested-approval-loop-parent",
    trigger: { type: "manual" },
    steps: {
      outer: loop({
        body: approvalBody,
        while: "cont",
        carry: "next",
        input: { literal: 0 },
        maxIterations: 3,
        onExhausted: "escalate",
      }),
      escalate: action({ handler: "escalate", after: ["outer"] }),
    },
  }),
  "outer",
  defineWorkflow({
    id: "inner-approval-loop",
    trigger: { type: "manual" },
    steps: {
      inner: loop({
        body: approvalBody,
        while: "cont",
        carry: "next",
        input: { literal: 0 },
        maxIterations: 3,
        onExhausted: "iescalate",
      }),
      iescalate: action({ handler: "escalate", after: ["inner"] }),
    },
  }),
);

// A loop body with two parallel approval steps: the container relays one, and
// the other waits for it in memory.
const twoApprovalBody = defineWorkflow({
  id: "two-approval-body",
  trigger: { type: "manual" },
  steps: {
    a: step({ agent: approvalAgent }),
    b: step({ agent: approvalAgent }),
  },
});

const twoApprovalParent = defineWorkflow({
  id: "two-approval-loop-parent",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: twoApprovalBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

// A loop whose timed approval step retries, so its next attempt parks on a new
// approval once the deadline leaves the first.
const timedApprovalParent = (
  timeout: number,
  maxAttempts = 2,
): WorkflowDefinition =>
  defineWorkflow({
    id: "timed-approval-loop-parent",
    trigger: { type: "manual" },
    steps: {
      rework: loop({
        body: defineWorkflow({
          id: "timed-approval-body",
          trigger: { type: "manual" },
          steps: {
            timed: step({
              agent: approvalAgent,
              timeout,
              retry: { maxAttempts, initialBackoffMs: 1, maxBackoffMs: 1 },
            }),
          },
        }),
        while: "cont",
        carry: "next",
        input: { literal: 0 },
        maxIterations: 3,
        onExhausted: "escalate",
      }),
      escalate: action({ handler: "escalate", after: ["rework"] }),
    },
  });

describe("loop iteration approval crash-resume", () => {
  test("retires an approval the body leaves and relays the one a retry asks for", async () => {
    const runId = "leaves-approval-run";
    const invokeStep: StepInvoker = async (req) => {
      if (req.resume !== undefined) {
        return { output: { reply: "done", turn: replyTurn } };
      }
      return {
        suspend: {
          correlationId: `corr-${String(req.authzContext.attempt)}`,
          kind: "approval",
          approvalSnapshot: {
            name: "gate",
            description: "gate",
            inputSchema: { type: "object" },
            arguments: {},
          },
        },
      };
    };
    // Every attempt has the step's deadline, so an approval can time out
    // before the container relays it. The step retries often enough that the
    // container relays one and, once the body left it, another, whatever the
    // machine's speed. Neither is expected to be a particular attempt's.
    const def = timedApprovalParent(20, 1_000);
    const repoStore = createInMemoryRepoStore();
    const run = runtimeRun(
      def,
      buildEnv({
        parentDef: def,
        repoStore,
        blobs: createInMemoryBlobSubstrate(),
        signalChannel: createInMemorySignalChannel(),
        invokeAction: async ({ handler }) => {
          if (handler === "escalate") return { output: "escalated" };
          throw new Error(`unknown handler ${handler}`);
        },
        invokeStep,
      }),
      { runId },
    );
    const ended = run.complete.then((result) => {
      const failed = result.events.find((e) => e.kind === "StepFailed");
      throw new Error(
        `the run ended ${result.terminalStatus}: ${failed?.kind === "StepFailed" ? failed.error.message : "no step failed"}`,
      );
    });
    void ended.catch(() => undefined);

    const left = await Promise.race([
      waitForContainerPark(repoStore, runId, "approval", 1),
      ended,
    ]);
    const relaysAnother = (e: WorkflowEvent): boolean =>
      e.kind === "SignalAwaited" &&
      e.stepId === "rework" &&
      e.signalName !== left;
    await Promise.race([waitForEvent(repoStore, runId, relaysAnother), ended]);
    const log = await repoStore.read(runId);
    const retired = log.findIndex(
      (e) => e.kind === "SignalAwaitAbandoned" && e.signalName === left,
    );
    expect(retired).not.toBe(-1);
    expect(log.findIndex(relaysAnother)).toBeGreaterThan(retired);

    await run.cancel("supervisor-operator", "test done");
    await run.complete.catch(() => undefined);
  });

  test("a decision taken after the body left its approval is not handed to the body", async () => {
    const runId = "decision-after-leave-run";
    const repoStore = createInMemoryRepoStore();
    const channel = createInMemorySignalChannel();
    const body = bodyLeavingApprovalUnderRelay("corr-left", {
      name: "gate",
      description: "gate",
      inputSchema: { type: "object" },
      arguments: {},
    });
    const env = buildEnv({
      parentDef: approvalParent,
      repoStore,
      blobs: createInMemoryBlobSubstrate(),
      signalChannel: channel,
      invokeAction: async ({ handler }) => {
        throw new Error(`unknown handler ${handler}`);
      },
    });
    env.spawnLoopIteration = body.spawn;
    const run = runtimeRun(approvalParent, env, { runId });

    const approval = await waitForContainerPark(
      repoStore,
      runId,
      "approval",
      1,
    );
    await channel.deliver(approval, { approved: true }, "grant-1");

    // The loop goes on to the body's end.
    const result = await run.complete;
    expect(result.terminalStatus).toBe("completed");
    expect(body.resumed()).toBe(false);
    // The decision closed the wait, so there is none left to retire.
    expect(result.events.some((e) => e.kind === "SignalAwaitAbandoned")).toBe(
      false,
    );
  });

  test("retires an approval the body left before a restart and relays the one it holds", async () => {
    const runId = "left-approval-run";
    const blobs = createInMemoryBlobSubstrate();
    const escalateAction: ActionInvoker = async ({ handler }) => {
      if (handler === "escalate") return { output: "escalated" };
      throw new Error(`unknown handler ${handler}`);
    };
    const stored = new Map<string, ApprovalSnapshot>();
    const key = (args: {
      runId?: string;
      stepId?: string;
      attempt?: number;
      correlationId: string;
    }): string =>
      `${String(args.runId)}/${String(args.stepId)}/${String(args.attempt)}/${args.correlationId}`;
    const invokeStep: StepInvoker = async (req) => {
      if (req.resume !== undefined) {
        return { output: { reply: "done", turn: replyTurn } };
      }
      const correlationId = `corr-${String(req.authzContext.attempt)}`;
      const approvalSnapshot: ApprovalSnapshot = {
        name: "gate",
        description: "gate",
        inputSchema: { type: "object" },
        arguments: { attempt: req.authzContext.attempt },
      };
      stored.set(key({ ...req.authzContext, correlationId }), approvalSnapshot);
      return {
        suspend: { correlationId, kind: "approval", approvalSnapshot },
      };
    };
    const left = signalName("corr-1");
    const held = signalName("corr-2");

    const short = timedApprovalParent(20);
    const repoStore1 = createInMemoryRepoStore();
    const run1 = runtimeRun(
      short,
      buildEnv({
        parentDef: short,
        repoStore: repoStore1,
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: escalateAction,
        invokeStep,
      }),
      { runId },
    );
    const bodyRunId = loopBodyRunId(runId, "rework", 0);
    expect(await waitForContainerPark(repoStore1, runId, "approval", 1)).toBe(
      left,
    );
    await waitForEvent(
      repoStore1,
      bodyRunId,
      (e) => e.kind === "SignalAwaited" && e.signalName === held,
    );
    // A crash before the container saw the body leave the first approval.
    const parentEvents = await repoStore1.read(runId);
    const parentLog = parentEvents.slice(
      0,
      parentEvents.findIndex(
        (e) => e.kind === "SignalAwaited" && e.signalName === left,
      ) + 1,
    );
    const childLog = [...(await repoStore1.read(bodyRunId))];
    await run1.cancel("supervisor-operator", "crash");
    await run1.complete.catch(() => undefined);

    // A later deadline, so the attempt it holds stays parked for the decision.
    const long = timedApprovalParent(60_000);
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, bodyRunId, childLog);
    const channel2 = createInMemorySignalChannel();
    const run2 = runtimeRun(
      long,
      buildEnv({
        parentDef: long,
        repoStore: repoStore2,
        blobs,
        signalChannel: channel2,
        invokeAction: escalateAction,
        invokeStep,
        loadParkedApproval: async (args) => stored.get(key(args)),
      }),
      { runId, resumeFromEvents: parentLog },
    );
    // A run that ends instead of relaying says why.
    const ended = run2.complete.then((result) => {
      const failed = result.events.find((e) => e.kind === "StepFailed");
      throw new Error(
        `the run ended ${result.terminalStatus}: ${failed?.kind === "StepFailed" ? failed.error.message : "no step failed"}`,
      );
    });
    void ended.catch(() => undefined);
    await Promise.race([
      waitForEvent(
        repoStore2,
        runId,
        (e) =>
          e.kind === "SignalAwaited" &&
          e.stepId === "rework" &&
          e.signalName === held,
      ),
      ended,
    ]);
    expect(
      (await repoStore2.read(runId)).some(
        (e) => e.kind === "SignalAwaitAbandoned" && e.signalName === left,
      ),
    ).toBe(true);
    await channel2.deliver(held, { outcome: "approved" }, "g-held");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
  });

  // The authz extension mints a new id for each ask. The runtime does not rely
  // on that: a body that asks under the id it lost is relayed too.
  test.each([
    ["a new id", (asks: number) => `corr-${String(asks)}`],
    ["the same id", () => "corr-1"],
  ])(
    "retires the approval of a body whose log is gone and relays the one it asks for again under %s",
    async (_case, idOf) => {
      const runId = "lost-body-approval-run";
      const blobs = createInMemoryBlobSubstrate();
      const escalateAction: ActionInvoker = async ({ handler }) => {
        if (handler === "escalate") return { output: "escalated" };
        throw new Error(`unknown handler ${handler}`);
      };
      let asks = 0;
      const invokeStep: StepInvoker = async (req) => {
        if (req.resume !== undefined) {
          return { output: { reply: "done", turn: replyTurn } };
        }
        asks += 1;
        return {
          suspend: {
            correlationId: idOf(asks),
            kind: "approval",
            approvalSnapshot: {
              name: "gate",
              description: "gate",
              inputSchema: { type: "object" },
              arguments: {},
            },
          },
        };
      };
      const lost = signalName(idOf(1));
      const askedAgain = signalName(idOf(2));

      const repoStore1 = createInMemoryRepoStore();
      const run1 = runtimeRun(
        approvalParent,
        buildEnv({
          parentDef: approvalParent,
          repoStore: repoStore1,
          blobs,
          signalChannel: createInMemorySignalChannel(),
          invokeAction: escalateAction,
          invokeStep,
        }),
        { runId },
      );
      expect(await waitForContainerPark(repoStore1, runId, "approval", 1)).toBe(
        lost,
      );
      const parentLog = [...(await repoStore1.read(runId))];
      await run1.cancel("supervisor-operator", "crash");
      await run1.complete.catch(() => undefined);

      // Only the parent log survives the restart.
      const repoStore2 = createInMemoryRepoStore();
      const channel2 = createInMemorySignalChannel();
      const run2 = runtimeRun(
        approvalParent,
        buildEnv({
          parentDef: approvalParent,
          repoStore: repoStore2,
          blobs,
          signalChannel: channel2,
          invokeAction: escalateAction,
          invokeStep,
        }),
        { runId, resumeFromEvents: parentLog },
      );
      // A run that ends instead of relaying says why.
      const ended = run2.complete.then((result) => {
        const failed = result.events.find((e) => e.kind === "StepFailed");
        throw new Error(
          `the run ended ${result.terminalStatus}: ${failed?.kind === "StepFailed" ? failed.error.message : "no step failed"}`,
        );
      });
      void ended.catch(() => undefined);
      const retired = await Promise.race([
        waitForEvent(
          repoStore2,
          runId,
          (e) => e.kind === "SignalAwaitAbandoned" && e.signalName === lost,
        ),
        ended,
      ]);
      await Promise.race([
        waitForEvent(
          repoStore2,
          runId,
          (e) =>
            e.kind === "SignalAwaited" &&
            e.stepId === "rework" &&
            e.signalName === askedAgain &&
            e.seq > retired.seq,
        ),
        ended,
      ]);
      await channel2.deliver(askedAgain, { outcome: "approved" }, "g-again");
      const result = await run2.complete;

      expect(result.terminalStatus).toBe("completed");
      expect(result.outputs.rework).toMatchObject({
        outcome: "converged",
        iterations: 1,
      });
    },
  );

  test("relays an approval the container had not reached after a restart", async () => {
    const runId = "two-approval-run";
    const blobs = createInMemoryBlobSubstrate();
    const escalateAction: ActionInvoker = async ({ handler }) => {
      if (handler === "escalate") return { output: "escalated" };
      throw new Error(`unknown handler ${handler}`);
    };
    // What each suspended step durably stored, as the host's step store does.
    const stored = new Map<string, ApprovalSnapshot>();
    const key = (args: {
      runId?: string;
      stepId?: string;
      attempt?: number;
      correlationId: string;
    }): string =>
      `${String(args.runId)}/${String(args.stepId)}/${String(args.attempt)}/${args.correlationId}`;
    const invokeStep: StepInvoker = async (req) => {
      if (req.resume !== undefined) {
        return { output: { reply: "done", turn: replyTurn } };
      }
      const correlationId = `corr-${String(req.authzContext.stepId)}`;
      const approvalSnapshot: ApprovalSnapshot = {
        name: "gate",
        description: "gate",
        inputSchema: { type: "object" },
        arguments: { step: req.authzContext.stepId },
      };
      stored.set(key({ ...req.authzContext, correlationId }), approvalSnapshot);
      return {
        suspend: { correlationId, kind: "approval", approvalSnapshot },
      };
    };

    const repoStore1 = createInMemoryRepoStore();
    const env1 = buildEnv({
      parentDef: twoApprovalParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: escalateAction,
      invokeStep,
    });
    void runtimeRun(twoApprovalParent, env1, { runId }).complete.catch(
      () => undefined,
    );
    const bodyRunId = loopBodyRunId(runId, "rework", 0);
    const shown = await waitForContainerPark(repoStore1, runId, "approval", 1);
    for (const stepId of ["a", "b"]) {
      await waitForEvent(
        repoStore1,
        bodyRunId,
        (e) =>
          e.kind === "SignalAwaited" &&
          e.signalName === signalName(`corr-${stepId}`),
      );
    }
    const parentLog = await repoStore1.read(runId);
    const childLog = await repoStore1.read(bodyRunId);
    const queued =
      shown === signalName("corr-a")
        ? signalName("corr-b")
        : signalName("corr-a");

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, bodyRunId, childLog);
    const channel2 = createInMemorySignalChannel();
    const env2 = buildEnv({
      parentDef: twoApprovalParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: channel2,
      invokeAction: escalateAction,
      invokeStep,
      loadParkedApproval: async (args) => stored.get(key(args)),
    });
    const run2 = runtimeRun(twoApprovalParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    await channel2.deliver(shown, { outcome: "approved" }, "g-shown");
    // A run that ends instead of relaying says why.
    const ended = run2.complete.then((result) => {
      const failed = result.events.find((e) => e.kind === "StepFailed");
      throw new Error(
        `the run ended ${result.terminalStatus}: ${failed?.kind === "StepFailed" ? failed.error.message : "no step failed"}`,
      );
    });
    void ended.catch(() => undefined);
    await Promise.race([
      waitForEvent(
        repoStore2,
        runId,
        (e) =>
          e.kind === "SignalAwaited" &&
          e.stepId === "rework" &&
          e.signalName === queued,
      ),
      ended,
    ]);
    await channel2.deliver(queued, { outcome: "approved" }, "g-queued");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
  });

  test("re-adopts an approval park and re-invokes the step with a grant delivered after restart", async () => {
    const runId = "approval-run";
    const blobs = createInMemoryBlobSubstrate();
    const escalateAction: ActionInvoker = async ({ handler }) => {
      if (handler === "escalate") return { output: "escalated" };
      throw new Error(`unknown handler ${handler}`);
    };
    // Suspends the agent step on first invocation (no resume) and completes it
    // when re-invoked with the delivered decision.
    const makeInvokeStep = (
      invocations: { resume: unknown }[],
    ): StepInvoker => {
      return async (req) => {
        invocations.push({ resume: req.resume });
        if (req.resume === undefined) {
          return {
            suspend: {
              correlationId: "corr-1",
              kind: "approval",
              approvalSnapshot: {
                name: "gate",
                description: "gate",
                inputSchema: { type: "object" },
                arguments: {},
              },
            },
          };
        }
        return { output: { reply: "done", turn: replyTurn } };
      };
    };

    const repoStore1 = createInMemoryRepoStore();
    const invocations1: { resume: unknown }[] = [];
    const env1 = buildEnv({
      parentDef: approvalParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: escalateAction,
      invokeStep: makeInvokeStep(invocations1),
    });
    void runtimeRun(approvalParent, env1, { runId }).complete;
    await waitForContainerPark(repoStore1, runId, "approval", 1);
    const parentLog = await repoStore1.read(runId);
    const childLog = await repoStore1.read(loopBodyRunId(runId, "rework", 0));
    // The step was invoked once (the suspending original send) and is parked.
    expect(invocations1).toHaveLength(1);

    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, loopBodyRunId(runId, "rework", 0), childLog);
    const invocations2: { resume: unknown }[] = [];
    const channel2 = createInMemorySignalChannel();
    const env2 = buildEnv({
      parentDef: approvalParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: channel2,
      invokeAction: escalateAction,
      invokeStep: makeInvokeStep(invocations2),
    });
    const run2 = runtimeRun(approvalParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    await channel2.deliver(
      signalName("corr-1"),
      { outcome: "approved" },
      "g-1",
    );
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    // Exactly one invocation on resume: the re-invocation carrying the grant.
    // The step re-parked without re-sending the original input.
    expect(invocations2).toHaveLength(1);
    expect(invocations2[0]?.resume).toEqual({
      correlationId: "corr-1",
      decision: { outcome: "approved" },
    });
    // Converged after one iteration: onExhausted (escalate) is pruned.
    expect("escalate" in result.outputs).toBe(false);
    expect(result.outputs.rework).toMatchObject({
      outcome: "converged",
      iterations: 1,
    });
  });

  test.each([
    ["before the container relayed it", false],
    ["after the container relayed it", true],
  ])(
    "relays an approval its body stored but never committed, after a crash %s",
    async (_case, relayed) => {
      const runId = "lost-approval-run";
      const bodyRunId = loopBodyRunId(runId, "rework", 0);
      const blobs = createInMemoryBlobSubstrate();
      const escalateAction: ActionInvoker = async ({ handler }) => {
        if (handler === "escalate") return { output: "escalated" };
        throw new Error(`unknown handler ${handler}`);
      };
      const approvalSnapshot = {
        name: "gate",
        description: "gate",
        inputSchema: { type: "object" },
        arguments: {},
      };
      const invocations: { resume: unknown }[] = [];
      const invokeStep: StepInvoker = async (req) => {
        invocations.push({ resume: req.resume });
        if (req.resume === undefined) {
          return {
            suspend: {
              correlationId: "corr-1",
              kind: "approval",
              approvalSnapshot,
            },
          };
        }
        return { output: { reply: "done", turn: replyTurn } };
      };

      const repoStore1 = createInMemoryRepoStore();
      const crash = new AbortController();
      const first = runtimeRun(
        approvalParent,
        buildEnv({
          parentDef: approvalParent,
          repoStore: repoStore1,
          blobs,
          signalChannel: createInMemorySignalChannel(),
          invokeAction: escalateAction,
          invokeStep,
        }),
        { runId, localAbort: crash.signal },
      );
      await waitForContainerPark(repoStore1, runId, "approval", 1);
      // The crash came after the body's step stored its park and before the
      // park reached the body's log, with or without the container's relay.
      const isPark = (e: WorkflowEvent): boolean => e.kind === "SignalAwaited";
      const parentLog = [...(await repoStore1.read(runId))];
      const childLog = [...(await repoStore1.read(bodyRunId))];
      crash.abort();
      await first.complete;
      const repoStore2 = createInMemoryRepoStore();
      await seedChildLog(
        repoStore2,
        bodyRunId,
        childLog.slice(0, childLog.findIndex(isPark)),
      );
      const channel2 = createInMemorySignalChannel();
      invocations.length = 0;
      const run2 = runtimeRun(
        approvalParent,
        buildEnv({
          parentDef: approvalParent,
          repoStore: repoStore2,
          blobs,
          signalChannel: channel2,
          invokeAction: escalateAction,
          invokeStep,
          readParkedApprovalOps: async (args) =>
            args.runId === bodyRunId && args.stepId === "s"
              ? [{ correlationId: "corr-1" }]
              : [],
          loadParkedApproval: async () => approvalSnapshot,
        }),
        {
          runId,
          resumeFromEvents: parentLog.slice(
            0,
            parentLog.findIndex(isPark) + (relayed ? 1 : 0),
          ),
        },
      );
      // A run that ends instead of relaying says why.
      const ended = run2.complete.then((result) => {
        throw new Error(`the run ended ${result.terminalStatus}`);
      });
      void ended.catch(() => undefined);
      await Promise.race([
        waitForEvent(
          repoStore2,
          runId,
          (e) =>
            e.kind === "SignalAwaited" &&
            e.stepId === "rework" &&
            e.signalName === signalName("corr-1"),
        ),
        ended,
      ]);
      await channel2.deliver(
        signalName("corr-1"),
        { outcome: "approved" },
        "g-1",
      );
      const result = await run2.complete;

      expect(result.terminalStatus).toBe("completed");
      // The step re-parked from its stored park, and ran again only with the
      // decision.
      expect(invocations).toEqual([
        {
          resume: {
            correlationId: "corr-1",
            decision: { outcome: "approved" },
          },
        },
      ]);
    },
  );

  test("relays a nested approval its leaf never committed, after a crash that the inner relay outlived", async () => {
    const runId = "nested-lost-approval-run";
    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const leafRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    const blobs = createInMemoryBlobSubstrate();
    const escalateAction: ActionInvoker = async ({ handler }) => {
      if (handler === "escalate") return { output: "escalated" };
      throw new Error(`unknown handler ${handler}`);
    };
    const approvalSnapshot = {
      name: "gate",
      description: "gate",
      inputSchema: { type: "object" },
      arguments: {},
    };
    const invocations: { resume: unknown }[] = [];
    const invokeStep: StepInvoker = async (req) => {
      invocations.push({ resume: req.resume });
      if (req.resume === undefined) {
        return {
          suspend: {
            correlationId: "corr-1",
            kind: "approval",
            approvalSnapshot,
          },
        };
      }
      return { output: { reply: "done", turn: replyTurn } };
    };

    const repoStore1 = createInMemoryRepoStore();
    const crash = new AbortController();
    const first = runtimeRun(
      nestedApprovalParent,
      buildEnv({
        parentDef: nestedApprovalParent,
        repoStore: repoStore1,
        blobs,
        signalChannel: createInMemorySignalChannel(),
        invokeAction: escalateAction,
        invokeStep,
      }),
      { runId, localAbort: crash.signal },
    );
    await waitForContainerPark(repoStore1, runId, "approval", 1);
    // The inner relay committed; the leaf's park and the outer relay did not.
    const isPark = (e: WorkflowEvent): boolean => e.kind === "SignalAwaited";
    const parentLog = [...(await repoStore1.read(runId))];
    const outerBodyLog = [...(await repoStore1.read(outerBodyRunId))];
    const leafLog = [...(await repoStore1.read(leafRunId))];
    crash.abort();
    await first.complete;
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, outerBodyRunId, outerBodyLog);
    await seedChildLog(
      repoStore2,
      leafRunId,
      leafLog.slice(0, leafLog.findIndex(isPark)),
    );
    const channel2 = createInMemorySignalChannel();
    invocations.length = 0;
    const run2 = runtimeRun(
      nestedApprovalParent,
      buildEnv({
        parentDef: nestedApprovalParent,
        repoStore: repoStore2,
        blobs,
        signalChannel: channel2,
        invokeAction: escalateAction,
        invokeStep,
        readParkedApprovalOps: async (args) =>
          args.runId === leafRunId && args.stepId === "s"
            ? [{ correlationId: "corr-1" }]
            : [],
        // Only the leaf step stores its approval.
        loadParkedApproval: async (args) =>
          args.runId === leafRunId && args.stepId === "s"
            ? approvalSnapshot
            : undefined,
      }),
      {
        runId,
        resumeFromEvents: parentLog.slice(0, parentLog.findIndex(isPark)),
      },
    );
    const ended = run2.complete.then((result) => {
      throw new Error(`the run ended ${result.terminalStatus}`);
    });
    void ended.catch(() => undefined);
    await Promise.race([
      waitForEvent(
        repoStore2,
        runId,
        (e) =>
          e.kind === "SignalAwaited" &&
          e.stepId === "outer" &&
          e.signalName === signalName("corr-1"),
      ),
      ended,
    ]);
    await channel2.deliver(
      signalName("corr-1"),
      { outcome: "approved" },
      "g-1",
    );
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    expect(invocations).toHaveLength(1);
  });
});

function createControllableDrain(
  definition: WorkflowDefinition,
): DrainController & { trigger: () => void } {
  const controller = new AbortController();
  return {
    signal: controller.signal,
    behaviorFor: (stepId) => resolveDrainBehavior(definition, stepId),
    trigger: () => controller.abort(),
  };
}

// A loop whose drainBehavior is the explicit `wait` an author sets for a
// human-in-the-loop rework, distinct from the loop's `cancel` default.
const awaitParentWait = defineWorkflow({
  id: "await-loop-parent-wait",
  trigger: { type: "manual" },
  steps: {
    rework: loop({
      body: awaitBody,
      while: "cont",
      carry: "next",
      input: { literal: 0 },
      maxIterations: 3,
      onExhausted: "escalate",
      drainBehavior: "wait",
    }),
    escalate: action({ handler: "escalate", after: ["rework"] }),
  },
});

describe("loop iteration drain", () => {
  test("a parked iteration sheds on drain under the loop's default cancel behavior", async () => {
    const runId = "drain-cancel-run";
    const repoStore = createInMemoryRepoStore();
    const drain = createControllableDrain(awaitParent);
    const run = runtimeRun(
      awaitParent,
      buildEnv({
        parentDef: awaitParent,
        repoStore,
        blobs: createInMemoryBlobSubstrate(),
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
        drain,
      }),
      { runId },
    );
    await waitForContainerPark(repoStore, runId, "signal-relay", 1);

    // A loop container defaults to `drainBehavior: "cancel"`, so the main loop's
    // drain observation aborts the container's step-local controller and the
    // parked iteration sheds. As with any drained cancel-mode step, the runtime
    // body commits StepFailed and the run terminates as failed -- no
    // CancelRequested is issued here (the supervisor's drainTimeout escalation
    // lives outside this layer).
    drain.trigger();
    const result = await run.complete;
    expect(result.terminalStatus).toBe("failed");
  });

  test("a parked iteration sits through drain when the loop declares wait", async () => {
    const runId = "drain-wait-run";
    const repoStore = createInMemoryRepoStore();
    const drain = createControllableDrain(awaitParentWait);
    const run = runtimeRun(
      awaitParentWait,
      buildEnv({
        parentDef: awaitParentWait,
        repoStore,
        blobs: createInMemoryBlobSubstrate(),
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
        drain,
      }),
      { runId },
    );
    await waitForContainerPark(repoStore, runId, "signal-relay", 1);

    // Under an explicit `wait`, the drain observation leaves the container
    // running, so the parked iteration keeps waiting rather than shedding.
    drain.trigger();

    // A signal delivered after the drain still resumes the iteration.
    await run.signal("go", { done: true }, "sig-1");
    const result = await run.complete;
    expect(result.terminalStatus).toBe("completed");
    expect(result.outputs.rework).toMatchObject({
      outcome: "converged",
      iterations: 1,
    });

    // The run was still live when the signal arrived, which is the property
    // that separates `wait` from `cancel` here. It is asserted as an ordering
    // fact in the durable log rather than inferred from elapsed time: the
    // container consumed the relayed signal BEFORE the run reached its
    // terminal event. A drain that settled the run early would leave the
    // terminal first and the SignalReceived after it or absent -- and it would
    // do so while `terminalStatus` was still `completed`, so the assertions
    // above would not catch it on their own.
    const log = await repoStore.read(runId);
    const receivedIdx = log.findIndex((e) => e.kind === "SignalReceived");
    const terminalIdx = log.findIndex(
      (e) =>
        e.kind === "RunCompleted" ||
        e.kind === "RunFailed" ||
        e.kind === "RunCancelled",
    );
    expect(receivedIdx).toBeGreaterThan(-1);
    expect(terminalIdx).toBeGreaterThan(-1);
    expect(receivedIdx).toBeLessThan(terminalIdx);
  });

  test("drain sheds a parked nested loop chain", async () => {
    const runId = "drain-nested-run";
    const repoStore = createInMemoryRepoStore();
    const drain = createControllableDrain(nestedAwaitParent);
    const run = runtimeRun(
      nestedAwaitParent,
      buildEnv({
        parentDef: nestedAwaitParent,
        repoStore,
        blobs: createInMemoryBlobSubstrate(),
        signalChannel: createInMemorySignalChannel(),
        invokeAction: awaitInvokeAction({ n: 0 }),
        drain,
      }),
      { runId },
    );
    // The whole nested chain parks (outer container -> inner container -> body
    // gate). The outer loop defaults to cancel-on-drain, so the drain aborts the
    // outer container and the abort cascades DOWN every nested suspendable-child
    // level (localTeardown), shedding the parked chain -- the run fails.
    await waitForContainerPark(repoStore, runId, "signal-relay", 1);

    drain.trigger();
    const result = await run.complete;
    expect(result.terminalStatus).toBe("failed");

    // The teardown reached the INNERMOST level, not just the top: the inner
    // body run's parked gate failed as the abort cascaded through both
    // container levels. This is what distinguishes cancel PROPAGATION through
    // the nesting from a single-level shed.
    const outerBodyRunId = loopBodyRunId(runId, "outer", 0);
    const innerBodyRunId = loopBodyRunId(outerBodyRunId, "inner", 0);
    const innerBodyLog = await repoStore.read(innerBodyRunId);
    expect(innerBodyLog.some((e) => e.kind === "StepFailed")).toBe(true);
  });
});

describe("loop iteration suspend crash-resume carry", () => {
  test("threads carry across a durable park into a later iteration", async () => {
    const runId = "carry-run";
    const blobs = createInMemoryBlobSubstrate();

    // Run 1: drive to iteration 0's awaitSignal park, then capture the durable
    // parent + child logs (the process "crashes" parked on the first iteration).
    const repoStore1 = createInMemoryRepoStore();
    const env1 = buildEnv({
      parentDef: carryParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction({ n: 0 }),
    });
    void runtimeRun(carryParent, env1, { runId }).complete;
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    const parentLog = await repoStore1.read(runId);
    const childLog = await repoStore1.read(loopBodyRunId(runId, "rework", 0));
    expect(childLog.some((e) => e.kind === "ChildCompleted")).toBe(false);

    // Run 2: resume against a fresh store seeded with iteration 0's parked log.
    // The first delivery resumes iteration 0; iteration 1 -- a fresh iteration
    // whose input is the carry threaded across the park -- parks on its own await
    // and the second delivery resumes it. The in-memory channel queues both
    // until each relay subscribes, so delivering them up front is safe.
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, loopBodyRunId(runId, "rework", 0), childLog);
    const preRuns2 = { n: 0 };
    const env2 = buildEnv({
      parentDef: carryParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction(preRuns2),
    });
    const run2 = runtimeRun(carryParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    await run2.signal("go", { done: true }, "sig-0");
    await run2.signal("go", { done: true }, "sig-1");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    // Iteration 0's pre-park action replayed from the seeded log (0 re-runs);
    // only iteration 1's fresh pre action ran in run 2.
    expect(preRuns2.n).toBe(1);
    // Convergence at iteration 2 is reachable ONLY if the carry threaded 0 -> 1
    // across the park: `while` ("twice") converges once the input reaches 1, so
    // a dropped carry keeps the input at 0, re-parks iteration 2 on a `go` this
    // test never delivers, and the run hangs (the assertions catch it as a
    // timeout) rather than reaching this converged result.
    expect("escalate" in result.outputs).toBe(false);
    expect(result.outputs.rework).toMatchObject({
      outcome: "converged",
      iterations: 2,
    });
  });
});

describe("loop iteration suspend crash-resume exhaustion", () => {
  test("routes to onExhausted after a parked iteration resumes into the cap", async () => {
    const runId = "exhaust-run";
    const blobs = createInMemoryBlobSubstrate();

    // Run 1: drive to iteration 0's park -- the only iteration maxIterations=1
    // allows -- and capture the durable logs.
    const repoStore1 = createInMemoryRepoStore();
    const env1 = buildEnv({
      parentDef: exhaustParent,
      repoStore: repoStore1,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction: awaitInvokeAction({ n: 0 }),
    });
    void runtimeRun(exhaustParent, env1, { runId }).complete;
    await waitForContainerPark(repoStore1, runId, "signal-relay", 1);
    const parentLog = await repoStore1.read(runId);
    const childLog = await repoStore1.read(loopBodyRunId(runId, "rework", 0));

    // Run 2: resume and deliver the signal. Iteration 0 completes, `while`
    // ("always") still wants to continue, but the iteration cap is reached, so
    // the loop exhausts and routes to onExhausted (escalate) -- the branch a
    // converging loop prunes. The exhaustion decision is reached AFTER the park.
    const repoStore2 = createInMemoryRepoStore();
    await seedChildLog(repoStore2, loopBodyRunId(runId, "rework", 0), childLog);
    const escalateRuns = { n: 0 };
    const invokeAction: ActionInvoker = async ({ handler }) => {
      if (handler === "pre") return { output: { ran: true } };
      if (handler === "escalate") {
        escalateRuns.n += 1;
        return { output: "escalated" };
      }
      throw new Error(`unknown handler ${handler}`);
    };
    const env2 = buildEnv({
      parentDef: exhaustParent,
      repoStore: repoStore2,
      blobs,
      signalChannel: createInMemorySignalChannel(),
      invokeAction,
    });
    const run2 = runtimeRun(exhaustParent, env2, {
      runId,
      resumeFromEvents: parentLog,
    });
    await run2.signal("go", { done: true }, "sig-0");
    const result = await run2.complete;

    expect(result.terminalStatus).toBe("completed");
    // onExhausted ran exactly once and its output is present -- a converging
    // loop would prune escalate instead (see the converged tests above).
    expect(escalateRuns.n).toBe(1);
    expect(result.outputs.escalate).toBe("escalated");
    expect(result.outputs.rework).toMatchObject({ outcome: "exhausted" });
  });
});
