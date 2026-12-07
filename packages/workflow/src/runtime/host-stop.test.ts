import { describe, expect, test } from "bun:test";
import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";

import {
  action,
  awaitSignal,
  childWorkflow,
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createLoopIterationHandle,
  createNoopDrainController,
  createSuspendableChildHandle,
  defineWorkflow,
  inlineBodyRef,
  loop,
  onTrigger,
  rewriteInlineChildWorkflowBodies,
  rewriteInlineOnTriggerBodies,
  runtimeRun,
  sleep,
  step,
  WorkflowHostStoppedError,
  type SuspendableChildSettlement,
  type WorkflowDefinition,
  type WorkflowRuntimeEnv,
} from "../index";
import { isQuiet, whenQuiet } from "./activity";

function makeBaseEnv(
  definition: WorkflowDefinition,
  opts: {
    repoStore?: ReturnType<typeof createInMemoryRepoStore>;
    hostStop: AbortSignal;
    hasUpstreamSignalResolver?: boolean;
  },
): WorkflowRuntimeEnv {
  const repoStore = opts.repoStore ?? createInMemoryRepoStore();
  const clock = () => new Date();
  let idSeq = 0;
  return {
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
    invokeStep: () => {
      throw new Error("no step expected");
    },
    spawnChild: () => {
      throw new Error("no child expected");
    },
    hasUpstreamSignalResolver: opts.hasUpstreamSignalResolver ?? true,
    clock,
    newId: (prefix) => {
      idSeq += 1;
      return `${prefix}-${String(idSeq)}`;
    },
    drain: createNoopDrainController(definition),
    hostStop: opts.hostStop,
  };
}

describe("hostStop detachment", () => {
  test("detaches a parked awaitSignal run without writing terminal events and allows resume", async () => {
    const def = defineWorkflow({
      id: "host-stop-signal",
      trigger: { type: "manual" },
      steps: {
        wait: awaitSignal({ name: "go" }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    const run = runtimeRun(def, env, { runId: "run-sig" });

    await whenQuiet();
    expect(isQuiet()).toBe(true);
    expect((await repoStore.read("run-sig")).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "SignalAwaited",
    ]);

    stop.abort();
    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    expect((await repoStore.read("run-sig")).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "SignalAwaited",
    ]);

    // A signal delivered to the detached channel does not advance the stopped run.
    await env.signalChannel.deliver("go", { late: true }, "sig-late");
    expect((await repoStore.read("run-sig")).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "SignalAwaited",
    ]);

    // A fresh runtimeRun resumes cleanly from the durable log and completes.
    const nextStop = new AbortController();
    const nextEnv = makeBaseEnv(def, { repoStore, hostStop: nextStop.signal });
    const resumed = runtimeRun(def, nextEnv, {
      runId: "run-sig",
      resumeFromEvents: await repoStore.read("run-sig"),
    });
    await whenQuiet();
    await nextEnv.signalChannel.deliver("go", { ok: true }, "sig-live");
    const result = await resumed.complete;
    expect(result.terminalStatus).toBe("completed");
    expect(result.outputs.wait).toEqual({ ok: true });
  });

  test("detaches a timed awaitSignal run cleanly without timing out or failing", async () => {
    const def = defineWorkflow({
      id: "host-stop-timed-signal",
      trigger: { type: "manual" },
      steps: {
        wait: awaitSignal({ name: "go", timeout: 60_000 }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    const run = runtimeRun(def, env, { runId: "run-timed-sig" });

    await whenQuiet();
    stop.abort();
    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    expect((await repoStore.read("run-timed-sig")).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "SignalAwaited",
      "TimerSet",
    ]);
  });

  test("detaches a parked sleep run without failing or cancelling", async () => {
    const def = defineWorkflow({
      id: "host-stop-sleep",
      trigger: { type: "manual" },
      steps: {
        nap: sleep({ duration: 60_000 }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    const run = runtimeRun(def, env, { runId: "run-sleep" });

    await whenQuiet();
    stop.abort();
    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    expect((await repoStore.read("run-sleep")).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "TimerSet",
    ]);
  });

  test("detaches a parked childWorkflow and its child cleanly without writing ChildCompleted", async () => {
    const childDef = defineWorkflow({
      id: "child-park",
      trigger: { type: "manual" },
      steps: {
        wait: awaitSignal({ name: "child-go" }),
      },
    });
    const rawParent = defineWorkflow({
      id: "parent-child-park",
      trigger: { type: "manual" },
      steps: {
        sub: childWorkflow({ definition: childDef }),
      },
    });
    const { workflow: parentDef, bodies } =
      rewriteInlineChildWorkflowBodies(rawParent);
    const bodyMap = new Map(bodies.map((b) => [b.ref, b.definition]));

    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const settlements: SuspendableChildSettlement[] = [];
    const env = makeBaseEnv(parentDef, { repoStore, hostStop: stop.signal });
    env.spawnChild = async ({
      definitionRef,
      childRunId,
      input,
      signal,
      depth,
      maxChildSpawnDepth,
      stepPathPrefix,
      resumeFromEvents,
    }) => {
      const def = bodyMap.get(definitionRef);
      if (def === undefined) throw new Error(`missing body ${definitionRef}`);
      const childEnv = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
      return createSuspendableChildHandle(childEnv, {
        definition: def,
        childRunId,
        input,
        depth,
        maxChildSpawnDepth,
        stepPathPrefix,
        ...(resumeFromEvents !== undefined ? { resumeFromEvents } : {}),
        signal,
        cleanup: (settlement) => {
          settlements.push(settlement);
        },
      });
    };

    const run = runtimeRun(parentDef, env, { runId: "run-parent" });
    await whenQuiet();
    stop.abort();
    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    expect(settlements).toEqual([{ kind: "uncommitted" }]);

    const parentEvents = await repoStore.read("run-parent");
    expect(parentEvents.map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "ChildSpawned",
      "SignalAwaited",
    ]);
    const childSpawned = parentEvents.find((e) => e.kind === "ChildSpawned");
    expect(childSpawned).toBeDefined();
    if (childSpawned?.kind === "ChildSpawned") {
      expect(
        (await repoStore.read(childSpawned.childRunId)).map((e) => e.kind),
      ).toEqual(["RunStarted", "StepStarted", "SignalAwaited"]);
    }
  });

  test("detaches a parked loop iteration cleanly without writing ChildCompleted", async () => {
    const bodyDef = defineWorkflow({
      id: "loop-body-park",
      trigger: { type: "manual" },
      steps: {
        wait: awaitSignal({ name: "iter-go" }),
      },
    });
    const def = defineWorkflow({
      id: "loop-host-stop",
      trigger: { type: "manual" },
      steps: {
        repeat: loop({
          body: bodyDef,
          while: "always",
          carry: "keep",
          maxIterations: 3,
          onExhausted: "exhausted",
        }),
        exhausted: action({
          handler: "noop",
          after: ["repeat"],
        }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    env.loopFns = (ref) =>
      ref === "always" ? () => true : (_out, carry) => carry;
    const expectedRef = inlineBodyRef(def.id, "repeat");
    const settlements: SuspendableChildSettlement[] = [];
    env.spawnLoopIteration = async (input) => {
      expect(input.definitionRef).toBe(expectedRef);
      return createLoopIterationHandle(env, {
        definition: bodyDef,
        childRunId: input.childRunId,
        input: input.input,
        depth: input.depth,
        maxChildSpawnDepth: input.maxChildSpawnDepth,
        stepPathPrefix: input.stepPathPrefix,
        ...(input.resumeFromEvents !== undefined
          ? { resumeFromEvents: input.resumeFromEvents }
          : {}),
        signal: input.signal,
        signalChannel: createInMemorySignalChannel(),
        cleanup: (settlement) => {
          settlements.push(settlement);
        },
      });
    };

    const run = runtimeRun(def, env, { runId: "run-loop" });
    await whenQuiet();
    stop.abort();
    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    expect(settlements).toEqual([{ kind: "uncommitted" }]);
    expect((await repoStore.read("run-loop")).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "StepStarted",
      "ChildSpawned",
      "SignalAwaited",
    ]);
  });

  test("detaches an onTrigger section parked between events cleanly", async () => {
    const bodyDef = defineWorkflow({
      id: "section-body",
      trigger: { type: "manual" },
      steps: {
        noop: awaitSignal({ name: "instant" }),
      },
    });
    const rawDef = defineWorkflow({
      id: "section-host-stop",
      trigger: { type: "manual" },
      steps: {
        events: onTrigger({
          on: { type: "mail", to: "inbox@example.com" },
          body: bodyDef,
        }),
      },
    });
    const { workflow: def, bodies } = rewriteInlineOnTriggerBodies(rawDef);
    const bodyMap = new Map(bodies.map((b) => [b.ref, b.definition]));

    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    env.spawnSuspendableChild = async (input) => {
      const target = bodyMap.get(input.definitionRef);
      if (target === undefined) {
        throw new Error(`missing body ${input.definitionRef}`);
      }
      const childEnv = makeBaseEnv(target, {
        repoStore,
        hostStop: stop.signal,
      });
      // Pre-deliver the instant signal so event 0 completes and onTrigger parks
      // on its input channel between events.
      await childEnv.signalChannel.deliver("instant", { done: true }, "sig-0");
      return createSuspendableChildHandle(childEnv, {
        definition: target,
        childRunId: input.childRunId,
        input: input.input,
        depth: input.depth,
        maxChildSpawnDepth: input.maxChildSpawnDepth,
        stepPathPrefix: input.stepPathPrefix,
        ...(input.resumeFromEvents !== undefined
          ? { resumeFromEvents: input.resumeFromEvents }
          : {}),
        signal: input.signal,
      });
    };

    const run = runtimeRun(def, env, { runId: "run-section" });
    await whenQuiet();
    stop.abort();
    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    const events = await repoStore.read("run-section");
    expect(events.at(-1)?.kind).toBe("SignalAwaited");
    expect(
      events.some(
        (e) =>
          e.kind === "StepFailed" ||
          e.kind === "RunFailed" ||
          e.kind === "RunCancelled" ||
          e.kind === "RunCompleted",
      ),
    ).toBe(false);
  });

  test("does not schedule downstream steps after hostStop while a parallel sibling is still running", async () => {
    const worker = defineAgent({
      id: "worker",
      systemPrompt: "worker",
      tools: [],
      capabilities: [],
      inference: { sources: [{ provider: "fake", model: "fake" }] },
    });
    const def = defineWorkflow({
      id: "host-stop-parallel",
      trigger: { type: "manual" },
      steps: {
        a: step({ agent: worker }),
        b: step({ agent: worker }),
        c: step({ agent: worker, after: ["a"] }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    const started: string[] = [];
    const aEntered = Promise.withResolvers<undefined>();
    const bEntered = Promise.withResolvers<undefined>();
    const finishA = Promise.withResolvers<undefined>();
    const finishB = Promise.withResolvers<undefined>();
    env.invokeStep = async (req) => {
      const id = req.authzContext.stepId ?? "unknown";
      started.push(id);
      if (id === "a") {
        aEntered.resolve(undefined);
        await finishA.promise;
        return { output: "a-done" };
      }
      if (id === "b") {
        bEntered.resolve(undefined);
        await finishB.promise;
        return { output: "b-done" };
      }
      throw new Error(`unexpected step invocation after hostStop: ${id}`);
    };

    const run = runtimeRun(def, env, {
      runId: "run-parallel",
      triggerPayload: { ok: true },
    });
    await Promise.all([aEntered.promise, bEntered.promise]);

    stop.abort();
    // Finish A while B is still running; C must not be scheduled.
    finishA.resolve(undefined);
    await Promise.resolve();
    finishB.resolve(undefined);

    await expect(run.complete).rejects.toBeInstanceOf(WorkflowHostStoppedError);
    expect(isQuiet()).toBe(true);
    expect(started.sort()).toEqual(["a", "b"]);
    const events = await repoStore.read("run-parallel");
    // Step `a` returned an output while the store still accepted writes, so its
    // completed work is preserved instead of turning into a crash on resume.
    expect(
      events.some((e) => e.kind === "StepCompleted" && e.stepId === "a"),
    ).toBe(true);
    expect(
      events.some(
        (e) =>
          (e.kind === "StepStarted" && e.stepId === "c") ||
          e.kind === "RunFailed" ||
          e.kind === "RunCancelled" ||
          e.kind === "RunCompleted",
      ),
    ).toBe(false);
  });

  test("aborts an in-flight step and action on hostStop without recording StepFailed or RunFailed", async () => {
    const worker = defineAgent({
      id: "worker",
      systemPrompt: "worker",
      tools: [],
      capabilities: [],
      inference: { sources: [{ provider: "fake", model: "fake" }] },
    });
    const def = defineWorkflow({
      id: "host-stop-inflight-abort",
      trigger: { type: "manual" },
      steps: {
        work: step({
          agent: worker,
          retry: { maxAttempts: 3, initialBackoffMs: 10 },
        }),
        act: action({ handler: "act" }),
      },
    });
    const repoStore = createInMemoryRepoStore();
    const stop = new AbortController();
    const env = makeBaseEnv(def, { repoStore, hostStop: stop.signal });
    const stepEntered = Promise.withResolvers<undefined>();
    const actionEntered = Promise.withResolvers<undefined>();
    let stepSignalAborted = false;
    let actionSignalAborted = false;
    env.invokeStep = async (req) => {
      stepEntered.resolve(undefined);
      await new Promise<void>((_, reject) => {
        req.signal.addEventListener(
          "abort",
          () => {
            stepSignalAborted = true;
            reject(new Error("connection closed during shutdown"));
          },
          { once: true },
        );
      });
      return { output: "unreachable" };
    };
    env.invokeAction = async (req) => {
      actionEntered.resolve(undefined);
      await new Promise<void>((_, reject) => {
        req.signal.addEventListener(
          "abort",
          () => {
            actionSignalAborted = true;
            reject(new Error("action aborted during shutdown"));
          },
          { once: true },
        );
      });
      return { output: "unreachable" };
    };

    const run = runtimeRun(def, env, {
      runId: "run-inflight-abort",
      triggerPayload: { ok: true },
    });
    await Promise.all([stepEntered.promise, actionEntered.promise]);

    stop.abort();
    const err = await run.complete.catch((cause: unknown) => cause);
    expect(err).toBeInstanceOf(WorkflowHostStoppedError);
    if (!(err instanceof WorkflowHostStoppedError)) {
      throw new Error("expected WorkflowHostStoppedError");
    }
    expect(err.cause).toBeInstanceOf(Error);
    expect(stepSignalAborted).toBe(true);
    expect(actionSignalAborted).toBe(true);
    expect(isQuiet()).toBe(true);

    const events = await repoStore.read("run-inflight-abort");
    expect(
      events.some(
        (e) =>
          e.kind === "StepFailed" ||
          e.kind === "TimerSet" ||
          e.kind === "RunFailed" ||
          e.kind === "RunCancelled" ||
          e.kind === "RunCompleted",
      ),
    ).toBe(false);
  });
});
