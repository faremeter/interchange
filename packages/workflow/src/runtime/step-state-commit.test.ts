// A step turn that settled hands the runtime a change to the step's state.
// The runtime commits that change in the same durable commit as the one event
// that records the turn: its StepCompleted, its approval SignalAwaited, its
// StepFailed, or its CancelPropagated. The change never enters the pending
// buffer, and no other commit carries it.

import { describe, expect, test } from "bun:test";

import { createDefaultDirectorRegistry, defineAgent } from "@intx/agent";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import { signalName } from "@intx/types/signals";

import {
  createInMemoryBlobSubstrate,
  createInMemoryRepoStore,
  createInMemoryScheduler,
  createInMemorySignalChannel,
  createNoopDrainController,
  defineWorkflow,
  runtimeRun,
  step,
  StepOutcomeCommitError,
  WorkflowHostStoppedError,
  type RepoStore,
  type StepInvoker,
  type StepStateDelta,
  type WorkflowDefinition,
  type WorkflowEvent,
  type WorkflowPark,
  type WorkflowRuntimeEnv,
} from "../index";
import { bufferedEvents, flushChain, whenRunNextBuffers } from "./commit-chain";

const agent = defineAgent({
  id: "a",
  systemPrompt: "s",
  tools: [],
  capabilities: [],
  inference: { sources: [{ provider: "anthropic", model: "m" }] },
});

const approvalSnapshot: ApprovalSnapshot = {
  name: "gate",
  description: "gate",
  inputSchema: { type: "object" },
  arguments: {},
};

/** A change no store computes; tests compare it by identity. */
function stepState(): StepStateDelta {
  return {
    changedPathPrefixes: ["runs/r/steps/s/state/"],
    compute: async () => ({ puts: {}, deletes: [] }),
  };
}

type StateCommit = {
  events: readonly WorkflowEvent[];
  delta: StepStateDelta;
};

/**
 * An in-memory store that lands the events of each step-state commit and
 * records the change with them. `refuse` makes a commit fail and land
 * nothing. `attempts` counts every step-state commit, refused or not.
 */
function stateStore(refuse?: (events: readonly WorkflowEvent[]) => boolean) {
  const inner = createInMemoryRepoStore();
  const commits: StateCommit[] = [];
  let attempts = 0;
  const store: RepoStore = {
    commitScope: inner.commitScope,
    read: (runId, afterSeq) => inner.read(runId, afterSeq),
    append: (runId, event) => inner.append(runId, event),
    appendBatch: (runId, events) => inner.appendBatch(runId, events),
    appendBatchWithStepState: async (runId, events, delta) => {
      attempts += 1;
      if (refuse?.(events) === true) {
        throw new Error("the store refused the step-state commit");
      }
      await inner.appendBatch(runId, events);
      commits.push({ events: events.slice(), delta });
    },
    subscribe: (runId, opts) => inner.subscribe(runId, opts),
  };
  return { store, commits, attempts: () => attempts };
}

function kinds(events: readonly WorkflowEvent[]): string[] {
  return events.map((event) => event.kind);
}

function buildEnv(
  def: WorkflowDefinition,
  repoStore: RepoStore,
  invokeStep: StepInvoker,
  opts: {
    hostStop?: AbortSignal;
    onPark?: (park: WorkflowPark) => void;
    hasUpstreamSignalResolver?: boolean;
    blobs?: WorkflowRuntimeEnv["blobs"];
  } = {},
): WorkflowRuntimeEnv {
  const clock = (): Date => new Date();
  let idSeq = 0;
  return {
    repoStore,
    scheduler: createInMemoryScheduler({ repoStore, clock }),
    signalChannel: createInMemorySignalChannel(),
    blobs: opts.blobs ?? createInMemoryBlobSubstrate(),
    directors: createDefaultDirectorRegistry(),
    authorize: async () => ({
      effect: "allow",
      matchingGrants: [],
      resolvedBy: null,
    }),
    invokeStep,
    spawnChild: () => Promise.reject(new Error("no child expected")),
    clock,
    newId: (prefix) => {
      idSeq += 1;
      return `${prefix}-${String(idSeq)}`;
    },
    drain: createNoopDrainController(def),
    hasUpstreamSignalResolver: opts.hasUpstreamSignalResolver ?? true,
    ...(opts.hostStop !== undefined ? { hostStop: opts.hostStop } : {}),
    ...(opts.onPark !== undefined ? { onPark: opts.onPark } : {}),
  };
}

function oneStep(id: string, retries = 1): WorkflowDefinition {
  return defineWorkflow({
    id,
    trigger: { type: "manual" },
    steps: {
      s: step({
        agent,
        ...(retries > 1
          ? { retry: { maxAttempts: retries, initialBackoffMs: 0 } }
          : {}),
      }),
    },
  });
}

function failedEvent(
  events: readonly WorkflowEvent[],
): Extract<WorkflowEvent, { kind: "StepFailed" }> {
  const failed = events.find(
    (event): event is Extract<WorkflowEvent, { kind: "StepFailed" }> =>
      event.kind === "StepFailed",
  );
  if (failed === undefined) throw new Error("expected a StepFailed");
  return failed;
}

describe("a step turn's state change", () => {
  test("lands in the commit of the turn's StepCompleted", async () => {
    const def = oneStep("state-completed");
    const { store, commits } = stateStore();
    const delta = stepState();

    const result = await runtimeRun(
      def,
      buildEnv(def, store, async () => ({ output: "done", stepState: delta })),
      { runId: "run-completed" },
    ).complete;

    expect(result.terminalStatus).toBe("completed");
    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    expect(kinds(commits[0]?.events ?? [])).toEqual([
      "StepCompleted",
      "RunCompleted",
    ]);
  });

  test("lands with the approval SignalAwaited before the host learns of the park", async () => {
    const def = oneStep("state-park");
    const { store, commits } = stateStore();
    const parked = stepState();
    const resumed = stepState();
    const parks: { park: WorkflowPark; committed: number }[] = [];
    const notified = Promise.withResolvers<WorkflowPark>();
    const run = runtimeRun(
      def,
      buildEnv(
        def,
        store,
        async (req) =>
          req.resume === undefined
            ? {
                suspend: {
                  correlationId: "corr-1",
                  kind: "approval",
                  approvalSnapshot,
                },
                stepState: parked,
              }
            : { output: "done", stepState: resumed },
        {
          onPark: (park) => {
            parks.push({ park, committed: commits.length });
            notified.resolve(park);
          },
        },
      ),
      { runId: "run-park" },
    );

    const park = await notified.promise;
    await run.signal(
      signalName(park.correlationId),
      { outcome: "approved" },
      "sig-1",
    );
    const result = await run.complete;

    expect(result.terminalStatus).toBe("completed");
    expect(parks.map((entry) => entry.committed)).toEqual([1]);
    expect(commits.map((commit) => commit.delta)).toEqual([parked, resumed]);
    expect(kinds(commits[0]?.events ?? [])).toEqual(["SignalAwaited"]);
    expect(kinds(commits[1]?.events ?? [])).toContain("StepCompleted");
  });

  test("lands with each SignalAwaited when a resumed turn parks on a new gate", async () => {
    const def = oneStep("state-double-park");
    const { store, commits } = stateStore();
    const first = stepState();
    const second = stepState();
    const done = stepState();
    let invoked = 0;
    const notified = [
      Promise.withResolvers<WorkflowPark>(),
      Promise.withResolvers<WorkflowPark>(),
    ];
    let parked = 0;
    const run = runtimeRun(
      def,
      buildEnv(
        def,
        store,
        async () => {
          invoked += 1;
          if (invoked === 1) {
            return {
              suspend: {
                correlationId: "corr-1",
                kind: "approval",
                approvalSnapshot,
              },
              stepState: first,
            };
          }
          if (invoked === 2) {
            return {
              suspend: {
                correlationId: "corr-2",
                kind: "approval",
                approvalSnapshot,
              },
              stepState: second,
            };
          }
          return { output: "done", stepState: done };
        },
        {
          onPark: (park) => {
            notified[parked]?.resolve(park);
            parked += 1;
          },
        },
      ),
      { runId: "run-double-park" },
    );

    for (const [index, entry] of notified.entries()) {
      const park = await entry.promise;
      await run.signal(
        signalName(park.correlationId),
        { outcome: "approved" },
        `sig-${String(index + 1)}`,
      );
    }
    const result = await run.complete;

    expect(result.terminalStatus).toBe("completed");
    expect(invoked).toBe(3);
    expect(commits.map((commit) => commit.delta)).toEqual([
      first,
      second,
      done,
    ]);
    expect(kinds(commits[0]?.events ?? [])).toEqual(["SignalAwaited"]);
    expect(commits[1]?.events).toEqual([
      expect.objectContaining({
        kind: "SignalReceived",
        signalName: signalName("corr-1"),
      }),
      expect.objectContaining({
        kind: "SignalAwaited",
        signalName: signalName("corr-2"),
      }),
    ]);
    expect(kinds(commits[2]?.events ?? [])).toContain("StepCompleted");
  });

  test("lands with the StepFailed of a close that failed after the turn, which does not retry", async () => {
    const def = oneStep("state-close", 2);
    const { store, commits } = stateStore();
    const delta = stepState();
    let invoked = 0;

    const result = await runtimeRun(
      def,
      buildEnv(def, store, async () => {
        invoked += 1;
        throw new StepOutcomeCommitError(
          new Error("disposer boom"),
          "close",
          delta,
        );
      }),
      { runId: "run-close" },
    ).complete;

    expect(result.terminalStatus).toBe("failed");
    expect(invoked).toBe(1);
    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    const failed = failedEvent(commits[0]?.events ?? []);
    expect(failed.retriesExhausted).toBe(true);
    expect(failed.error.message).toContain("disposer boom");
  });

  test("lands with the StepFailed when recording the turn's output fails", async () => {
    const def = oneStep("state-record-output");
    const { store, commits } = stateStore();
    const delta = stepState();
    const inner = createInMemoryBlobSubstrate();
    const blobs: WorkflowRuntimeEnv["blobs"] = {
      ...inner,
      async recordOutput(stepId, attempt, value) {
        if (stepId === "s") throw new Error("blob store blip");
        return inner.recordOutput(stepId, attempt, value);
      },
    };

    const result = await runtimeRun(
      def,
      buildEnv(def, store, async () => ({ output: "done", stepState: delta }), {
        blobs,
      }),
      { runId: "run-record-output" },
    ).complete;

    expect(result.terminalStatus).toBe("failed");
    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    expect(failedEvent(commits[0]?.events ?? []).error.message).toContain(
      "blob store blip",
    );
  });

  test("is sent to the store once: a refused StepCompleted commit fails the run, and the failed write stops every later commit", async () => {
    const def = oneStep("state-refused");
    const { store, commits, attempts } = stateStore((events) =>
      events.some((event) => event.kind === "StepCompleted"),
    );

    await expect(
      runtimeRun(
        def,
        buildEnv(def, store, async () => ({
          output: "done",
          stepState: stepState(),
        })),
        { runId: "run-refused" },
      ).complete,
    ).rejects.toThrow(/refused the step-state commit/);

    expect(attempts()).toBe(1);
    expect(commits).toEqual([]);
    expect(kinds(await store.read("run-refused"))).toEqual([
      "RunStarted",
      "StepStarted",
    ]);
  });

  test("lands with CancelPropagated when the cancel sweep cancelled the step while its turn settled", async () => {
    // The sweep runs once some step settles after the cancel: `other`
    // settles on its abort, and the sweep cancels `s` while its turn is
    // still running. The turn then settles, and its StepCompleted fails.
    const def = defineWorkflow({
      id: "state-cancel-race",
      trigger: { type: "manual" },
      steps: { s: step({ agent }), other: step({ agent }) },
    });
    const { store, commits } = stateStore();
    const delta = stepState();
    const started = {
      s: Promise.withResolvers<undefined>(),
      other: Promise.withResolvers<undefined>(),
    };
    const runId = "run-cancel-race";
    const sweptS = (): boolean =>
      bufferedEvents({ repoStore: store }, runId).some(
        (event) => event.kind === "CancelPropagated" && event.stepId === "s",
      );
    const run = runtimeRun(
      def,
      buildEnv(def, store, async (req) => {
        if (req.authzContext.stepId === "other") {
          started.other.resolve(undefined);
          await new Promise<void>((resolve) => {
            req.signal.addEventListener("abort", () => resolve(), {
              once: true,
            });
          });
          throw new Error("aborted");
        }
        started.s.resolve(undefined);
        while (!sweptS()) await whenRunNextBuffers({ repoStore: store }, runId);
        return { output: "done", stepState: delta };
      }),
      { runId },
    );

    await Promise.all([started.s.promise, started.other.promise]);
    await run.cancel("supervisor-operator", "stop");
    const result = await run.complete;

    expect(result.terminalStatus).toBe("cancelled");
    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    const carried = commits[0]?.events ?? [];
    expect(carried.at(-1)).toMatchObject({
      kind: "CancelPropagated",
      stepId: "s",
    });
    const log = await store.read(runId);
    expect(kinds(log)).not.toContain("StepCompleted");
    expect(kinds(log).at(-1)).toBe("RunCancelled");
  });

  test("lands with CancelPropagated when the cancel sweep lands between the failure's read of the run and its StepFailed", async () => {
    // The failure path reads the run as running. The sweep then cancels `s`
    // and another writer flushes it, so the StepFailed built for a running
    // step meets a cancelled one.
    const def = defineWorkflow({
      id: "state-cancel-failed-race",
      trigger: { type: "manual" },
      steps: { s: step({ agent }), other: step({ agent }) },
    });
    const { store: inner, commits } = stateStore();
    const delta = stepState();
    const runId = "run-cancel-failed-race";
    let holdNextRead = false;
    const readHeld = Promise.withResolvers<undefined>();
    const releaseRead = Promise.withResolvers<undefined>();
    const store: RepoStore = {
      ...inner,
      read: async (id, afterSeq) => {
        const events = await inner.read(id, afterSeq);
        if (holdNextRead) {
          holdNextRead = false;
          readHeld.resolve(undefined);
          await releaseRead.promise;
        }
        return events;
      },
    };
    const started = {
      s: Promise.withResolvers<undefined>(),
      other: Promise.withResolvers<undefined>(),
    };
    const settle = Promise.withResolvers<undefined>();
    const sweptS = (): boolean =>
      bufferedEvents({ repoStore: store }, runId).some(
        (event) => event.kind === "CancelPropagated" && event.stepId === "s",
      );
    const run = runtimeRun(
      def,
      buildEnv(def, store, async (req) => {
        if (req.authzContext.stepId === "other") {
          started.other.resolve(undefined);
          await new Promise<void>((resolve) => {
            req.signal.addEventListener("abort", () => resolve(), {
              once: true,
            });
          });
          throw new Error("aborted");
        }
        started.s.resolve(undefined);
        await settle.promise;
        holdNextRead = true;
        throw new StepOutcomeCommitError(
          new Error("disposer boom"),
          "close",
          delta,
        );
      }),
      { runId },
    );

    await Promise.all([started.s.promise, started.other.promise]);
    settle.resolve(undefined);
    await readHeld.promise;
    await run.cancel("supervisor-operator", "stop");
    while (!sweptS()) await whenRunNextBuffers({ repoStore: store }, runId);
    await flushChain({ repoStore: store }, runId);
    releaseRead.resolve(undefined);
    const result = await run.complete;

    expect(result.terminalStatus).toBe("cancelled");
    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    expect(kinds(commits[0]?.events ?? [])).toEqual(["CancelPropagated"]);
    expect(kinds(await store.read(runId))).not.toContain("StepFailed");
  });

  test("lands with the park's SignalAwaited when the host stops between the suspend and the park", async () => {
    const def = oneStep("state-stop-park");
    const { store, commits } = stateStore();
    const delta = stepState();
    const stop = new AbortController();

    await expect(
      runtimeRun(
        def,
        buildEnv(
          def,
          store,
          async () => {
            stop.abort();
            return {
              suspend: {
                correlationId: "corr-stop",
                kind: "approval",
                approvalSnapshot,
              },
              stepState: delta,
            };
          },
          { hostStop: stop.signal },
        ),
        { runId: "run-stop-park" },
      ).complete,
    ).rejects.toBeInstanceOf(WorkflowHostStoppedError);

    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    expect(kinds(await store.read("run-stop-park"))).toEqual([
      "RunStarted",
      "StepStarted",
      "SignalAwaited",
    ]);
  });

  test("lands with the StepFailed of a failed close when the host stops", async () => {
    const def = oneStep("state-stop-close");
    const { store, commits } = stateStore();
    const delta = stepState();
    const stop = new AbortController();

    await expect(
      runtimeRun(
        def,
        buildEnv(
          def,
          store,
          async () => {
            stop.abort();
            throw new StepOutcomeCommitError(
              new Error("disposer boom"),
              "close",
              delta,
            );
          },
          { hostStop: stop.signal },
        ),
        { runId: "run-stop-close" },
      ).complete,
    ).rejects.toBeInstanceOf(WorkflowHostStoppedError);

    expect(commits).toHaveLength(1);
    expect(commits[0]?.delta).toBe(delta);
    expect(failedEvent(commits[0]?.events ?? []).retriesExhausted).toBe(true);
  });

  test("is dropped with a park nothing can answer, which commits nothing", async () => {
    const def = oneStep("state-unanswerable");
    const { store, attempts } = stateStore();

    const result = await runtimeRun(
      def,
      buildEnv(
        def,
        store,
        async () => ({
          suspend: {
            correlationId: "corr-none",
            kind: "approval",
            approvalSnapshot,
          },
          stepState: stepState(),
        }),
        { hasUpstreamSignalResolver: false },
      ),
      { runId: "run-unanswerable" },
    ).complete;

    expect(result.terminalStatus).toBe("failed");
    expect(attempts()).toBe(0);
    const log = await store.read("run-unanswerable");
    expect(kinds(log)).not.toContain("SignalAwaited");
    const message = failedEvent(log).error.message;
    expect(message).toContain("no upstream resolver");
    expect(message).not.toContain("state change of a settled turn");
  });

  test("fails the run, with no retry, when a read of the run fails between the suspend and the park", async () => {
    // The turn that parked ran, but no event can record its state change. A
    // retry would run the step again over state that lacks that turn.
    const def = oneStep("state-read-fails", 2);
    const { store: inner, attempts } = stateStore();
    let failNextRead = false;
    const store: RepoStore = {
      ...inner,
      read: async (runId, afterSeq) => {
        if (failNextRead) {
          failNextRead = false;
          throw new Error("store read blip");
        }
        return inner.read(runId, afterSeq);
      },
    };
    let invoked = 0;

    const result = await runtimeRun(
      def,
      buildEnv(def, store, async () => {
        invoked += 1;
        failNextRead = true;
        return {
          suspend: {
            correlationId: "corr-read",
            kind: "approval",
            approvalSnapshot,
          },
          stepState: stepState(),
        };
      }),
      { runId: "run-read-fails" },
    ).complete;

    expect(result.terminalStatus).toBe("failed");
    expect(invoked).toBe(1);
    expect(attempts()).toBe(0);
    expect(kinds(result.events)).not.toContain("SignalAwaited");
    const failed = failedEvent(result.events);
    expect(failed.retriesExhausted).toBe(true);
    expect(failed.error.message).toContain(
      "state change of a settled turn uncommitted",
    );
    expect(failed.error.message).toContain("store read blip");
  });
});
