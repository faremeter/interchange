import { expect, test } from "bun:test";

import type { EventDraft } from "@intx/workflow/runtime";

import { createInMemoryRepoStore } from "../runlocal/repo-store";
import {
  emptyState,
  resumeFromLog,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RepoStore, StepStateDelta } from "./env";
import {
  bufferedEvents,
  commit,
  commitBuffered,
  commitBufferedFrom,
  commitFromWithStepState,
  dropChain,
  flushChain,
  reloadState,
  whenRunNextBuffers,
  withRunCommitBarrier,
} from "./commit-chain";

test("external cancellation flushes buffered progress and excludes later runtime commits", async () => {
  const runId = "run_cancellation_barrier";
  const env = { repoStore: createInMemoryRepoStore() };
  const at = "2026-01-01T00:00:00.000Z";
  await commit(env, runId, {
    kind: "RunStarted",
    at,
    runId,
    definitionHash: "definition",
    trigger: { type: "manual", payload: null },
  });
  await commit(env, runId, {
    kind: "StepStarted",
    at,
    stepId: "work",
    attempt: 1,
    input: { ref: "inline:null" },
  });
  await commitBuffered(env, runId, {
    kind: "StepCompleted",
    at,
    stepId: "work",
    attempt: 1,
    output: { ref: "inline:null" },
  });

  const prepared = Promise.withResolvers<undefined>();
  const finishCancellation = Promise.withResolvers<undefined>();
  const cancellation = withRunCommitBarrier(env, runId, async () => {
    const events = await env.repoStore.read(runId);
    expect(events.at(-1)?.kind).toBe("StepCompleted");
    prepared.resolve(undefined);
    await finishCancellation.promise;
    await env.repoStore.append(runId, {
      kind: "CancelRequested",
      seq: (events.at(-1)?.seq ?? 0) + 1,
      at,
      origin: "supervisor-operator",
      reason: "Operator requested cancellation",
    });
  });
  await Promise.race([prepared.promise, cancellation]);
  const terminal = commit(env, runId, { kind: "RunCancelled", at });
  finishCancellation.resolve(undefined);
  try {
    await cancellation;
    await terminal;
    expect(
      (await env.repoStore.read(runId)).map(({ kind, seq }) => ({ kind, seq })),
    ).toEqual([
      { kind: "RunStarted", seq: 1 },
      { kind: "StepStarted", seq: 2 },
      { kind: "StepCompleted", seq: 3 },
      { kind: "CancelRequested", seq: 4 },
      { kind: "RunCancelled", seq: 5 },
    ]);
    expect((await reloadState(env, runId)).phase).toBe("cancelled");
  } finally {
    dropChain(env, runId);
  }
});

test("teardown discards buffered events even for a read already in flight", async () => {
  const runId = "drop-during-read";
  const repoStore = createInMemoryRepoStore();
  const env = { repoStore };
  await commitBuffered(env, runId, runStarted(runId));

  const snapshot = Promise.withResolvers<readonly WorkflowEvent[]>();
  const reading = reloadState(
    { repoStore: { ...repoStore, read: () => snapshot.promise } },
    runId,
  );
  dropChain(env, runId);
  snapshot.resolve([]);

  expect(await reading).toEqual(emptyState(runId));
});

test("a read overtaken by a flush still sees the buffered completion", async () => {
  const runId = "flush-during-read";
  const repoStore = createInMemoryRepoStore();
  const env = { repoStore };
  try {
    const expected = await commitBufferedFrom(env, runId, () =>
      cachedStateEvents(runId),
    );
    // Hold only this read at the empty log. The writer uses the real store.
    const snapshot = Promise.withResolvers<readonly WorkflowEvent[]>();
    const reading = reloadState(
      { repoStore: { ...repoStore, read: () => snapshot.promise } },
      runId,
    );
    const flushing = flushChain(env, runId).finally(() => snapshot.resolve([]));
    const [observed] = await Promise.all([reading, flushing]);

    expect((await repoStore.read(runId)).at(-1)?.kind).toBe("StepCompleted");
    expect(observed).toEqual(expected);
  } finally {
    dropChain(env, runId);
  }
});

test("a flush exposes its buffered prefix exactly once across the append", async () => {
  const runId = "visible-buffer";
  const inner = createInMemoryRepoStore();
  const seen: number[] = [];
  const repoStore: RepoStore = {
    ...inner,
    async appendBatch(id, events) {
      seen.push((await reloadState({ repoStore }, id)).lastSeq);
      await inner.appendBatch(id, events);
      seen.push((await reloadState({ repoStore }, id)).lastSeq);
    },
  };
  const env = { repoStore };
  try {
    await commitBuffered(env, runId, runStarted(runId));
    await commit(env, runId, {
      kind: "RunCompleted",
      at: new Date(0).toISOString(),
    });
    expect(seen).toEqual([1, 2]);
    expect((await reloadState(env, runId)).phase).toBe("completed");
  } finally {
    dropChain(env, runId);
  }
});

test("a failed barrier flush rejects the run's next flush with the same error", async () => {
  const runId = "run_barrier_flush_failure";
  const inner = createInMemoryRepoStore();
  const boom = new Error("append failed");
  let fail = false;
  let appendBatches = 0;
  const env = {
    repoStore: {
      ...inner,
      async appendBatch(
        id: string,
        events: Parameters<typeof inner.appendBatch>[1],
      ) {
        appendBatches += 1;
        if (fail) throw boom;
        await inner.appendBatch(id, events);
      },
    },
  };
  const at = "2026-01-01T00:00:00.000Z";
  try {
    await commitBuffered(env, runId, {
      kind: "RunStarted",
      at,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    });
    fail = true;
    let wrote = false;
    // Readers holding the buffer must discard the failed batch too.
    const snapshot = Promise.withResolvers<readonly WorkflowEvent[]>();
    const reading = reloadState(
      { repoStore: { ...inner, read: () => snapshot.promise } },
      runId,
    );
    try {
      await expect(
        withRunCommitBarrier(env, runId, async () => {
          wrote = true;
        }),
      ).rejects.toBe(boom);
    } finally {
      snapshot.resolve([]);
      expect((await reading).phase).toBe("pending");
    }
    expect(wrote).toBe(false);
    expect(bufferedEvents(env, runId)).toEqual([]);
    const afterBarrier = appendBatches;
    await expect(flushChain(env, runId)).rejects.toBe(boom);
    await expect(
      commit(env, runId, {
        kind: "RunCompleted",
        at,
      }),
    ).rejects.toBe(boom);
    expect(appendBatches).toBe(afterBarrier);
    expect(await env.repoStore.read(runId)).toEqual([]);
  } finally {
    dropChain(env, runId);
  }
});

test("a step-state commit lands the buffer, its events and the change in one call, and its failure is sticky", async () => {
  const runId = "run_step_state_commit";
  const inner = createInMemoryRepoStore();
  const boom = new Error("step-state commit failed");
  const delta: StepStateDelta = {
    changedPathPrefixes: [`runs/${runId}/steps/work/state/`],
    compute: () => Promise.resolve({ puts: {}, deletes: [] }),
  };
  const calls: { events: string[]; delta: StepStateDelta | null }[] = [];
  let fail = false;
  const env = {
    repoStore: {
      ...inner,
      async appendBatch(id: string, events: readonly WorkflowEvent[]) {
        calls.push({ events: events.map((e) => e.kind), delta: null });
        await inner.appendBatch(id, events);
      },
      async appendBatchWithStepState(
        id: string,
        events: readonly WorkflowEvent[],
        change: StepStateDelta,
      ) {
        calls.push({ events: events.map((e) => e.kind), delta: change });
        if (fail) throw boom;
        await inner.appendBatch(id, events);
      },
    },
  };
  const at = "2026-01-01T00:00:00.000Z";
  const stepCompleted: EventDraft = {
    kind: "StepCompleted",
    at,
    stepId: "work",
    attempt: 1,
    output: { ref: "inline:null" },
  };
  try {
    await commitBuffered(env, runId, {
      kind: "RunStarted",
      at,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    });
    await commitBuffered(env, runId, {
      kind: "StepStarted",
      at,
      stepId: "work",
      attempt: 1,
      input: { ref: "inline:null" },
    });
    await commitFromWithStepState(env, runId, () => [stepCompleted], delta);
    expect(calls).toEqual([
      { events: ["RunStarted", "StepStarted", "StepCompleted"], delta },
    ]);

    await commitBuffered(env, runId, {
      kind: "StepStarted",
      at,
      stepId: "other",
      attempt: 1,
      input: { ref: "inline:null" },
    });
    fail = true;
    await expect(
      commitFromWithStepState(
        env,
        runId,
        () => [{ ...stepCompleted, stepId: "other" }],
        delta,
      ),
    ).rejects.toBe(boom);
    const afterFailure = calls.length;
    await expect(flushChain(env, runId)).rejects.toBe(boom);
    await expect(commit(env, runId, { kind: "RunCompleted", at })).rejects.toBe(
      boom,
    );
    expect(calls).toHaveLength(afterFailure);
    expect((await env.repoStore.read(runId)).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "StepCompleted",
    ]);
  } finally {
    dropChain(env, runId);
  }
});

test("a step-state commit whose build returns no event throws before any write, and is not sticky", async () => {
  const runId = "run_step_state_empty_build";
  const inner = createInMemoryRepoStore();
  const delta: StepStateDelta = {
    changedPathPrefixes: [`runs/${runId}/steps/work/state/`],
    compute: () => Promise.resolve({ puts: {}, deletes: [] }),
  };
  const calls: string[][] = [];
  const env = {
    repoStore: {
      ...inner,
      async appendBatch(id: string, events: readonly WorkflowEvent[]) {
        calls.push(events.map((e) => e.kind));
        await inner.appendBatch(id, events);
      },
      async appendBatchWithStepState(
        id: string,
        events: readonly WorkflowEvent[],
      ) {
        calls.push(events.map((e) => e.kind));
        await inner.appendBatch(id, events);
      },
    },
  };
  const at = "2026-01-01T00:00:00.000Z";
  try {
    await commitBuffered(env, runId, {
      kind: "RunStarted",
      at,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    });
    await expect(
      commitFromWithStepState(env, runId, () => [], delta),
    ).rejects.toThrow(/built no event/);
    expect(calls).toEqual([]);

    await flushChain(env, runId);
    expect(calls).toEqual([["RunStarted"]]);
    expect((await env.repoStore.read(runId)).map((e) => e.kind)).toEqual([
      "RunStarted",
    ]);
  } finally {
    dropChain(env, runId);
  }
});

test("a rejected transition does not poison the next flush", async () => {
  const runId = "run_transition_rejection";
  const env = { repoStore: createInMemoryRepoStore() };
  const at = "2026-01-01T00:00:00.000Z";
  try {
    await expect(
      commitBuffered(env, runId, {
        kind: "StepStarted",
        at,
        stepId: "work",
        attempt: 1,
        input: { ref: "inline:null" },
      }),
    ).rejects.toThrow(/expected phase running/);
    await flushChain(env, runId);
    expect(await env.repoStore.read(runId)).toEqual([]);
  } finally {
    dropChain(env, runId);
  }
});

const atSignal = "2026-01-01T00:00:00.000Z";

function signalReceived(signalId: string, payload: unknown) {
  return {
    kind: "SignalReceived" as const,
    at: atSignal,
    signalName: "go",
    signalId,
    payload,
  };
}

test("a repeated signal id is not appended again", async () => {
  const runId = "run_signal_once_buffered";
  const env = { repoStore: createInMemoryRepoStore() };
  const firstPayload = { n: 1 };
  try {
    const first = await commitBuffered(
      env,
      runId,
      signalReceived("sig-1", firstPayload),
    );
    expect(first.lastSeq).toBe(1);
    expect(first.observedSignalIds.has("sig-1")).toBe(true);

    const second = await commitBuffered(
      env,
      runId,
      signalReceived("sig-1", { n: 2 }),
    );
    expect(second.lastSeq).toBe(first.lastSeq);
    expect(second.unconsumedSignals.get("go")).toEqual([
      { id: "sig-1", payload: firstPayload },
    ]);

    await flushChain(env, runId);
    const once = await env.repoStore.read(runId);
    expect(once.map(({ kind, seq }) => ({ kind, seq }))).toEqual([
      { kind: "SignalReceived", seq: 1 },
    ]);
    expect(once[0]).toMatchObject({ signalId: "sig-1", payload: firstPayload });

    const third = await commitBuffered(
      env,
      runId,
      signalReceived("sig-2", { n: 3 }),
    );
    expect(third.lastSeq).toBe(2);
    await flushChain(env, runId);
    expect(
      (await env.repoStore.read(runId)).map(({ kind, seq }) => ({ kind, seq })),
    ).toEqual([
      { kind: "SignalReceived", seq: 1 },
      { kind: "SignalReceived", seq: 2 },
    ]);
  } finally {
    dropChain(env, runId);
  }
});

test("an immediate commit does not append a signal id the log already has", async () => {
  const runId = "run_signal_once_immediate";
  const env = { repoStore: createInMemoryRepoStore() };
  const firstPayload = { n: 1 };
  try {
    const first = await commit(
      env,
      runId,
      signalReceived("sig-1", firstPayload),
    );
    expect(first.lastSeq).toBe(1);

    const second = await commit(env, runId, signalReceived("sig-1", { n: 2 }));
    expect(second.lastSeq).toBe(first.lastSeq);
    expect(second.unconsumedSignals.get("go")).toEqual([
      { id: "sig-1", payload: firstPayload },
    ]);
    expect(
      (await env.repoStore.read(runId)).map(({ kind, seq }) => ({ kind, seq })),
    ).toEqual([{ kind: "SignalReceived", seq: 1 }]);

    const third = await commit(env, runId, signalReceived("sig-2", { n: 3 }));
    expect(third.lastSeq).toBe(2);
    expect(
      (await env.repoStore.read(runId)).map(({ kind, seq }) => ({ kind, seq })),
    ).toEqual([
      { kind: "SignalReceived", seq: 1 },
      { kind: "SignalReceived", seq: 2 },
    ]);
  } finally {
    dropChain(env, runId);
  }
});

test("a repeated signal id on a finished run still rejects", async () => {
  const runId = "run_signal_terminal";
  const env = { repoStore: createInMemoryRepoStore() };
  try {
    await commit(env, runId, {
      kind: "RunStarted",
      at: atSignal,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    });
    await commit(env, runId, signalReceived("sig-1", { n: 1 }));
    await commit(env, runId, { kind: "RunCompleted", at: atSignal });
    const before = await env.repoStore.read(runId);
    await expect(
      commit(env, runId, signalReceived("sig-1", { n: 2 })),
    ).rejects.toThrow(/terminal phase/);
    await expect(
      commitBuffered(env, runId, signalReceived("sig-1", { n: 2 })),
    ).rejects.toThrow(/terminal phase/);
    expect(await env.repoStore.read(runId)).toEqual(before);
  } finally {
    dropChain(env, runId);
  }
});

test("an immediate duplicate signal still flushes events already buffered", async () => {
  const runId = "run_signal_duplicate_flushes";
  const env = { repoStore: createInMemoryRepoStore() };
  const firstPayload = { n: 1 };
  try {
    await commit(env, runId, {
      kind: "RunStarted",
      at: atSignal,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    });
    await commit(env, runId, signalReceived("sig-1", firstPayload));
    await commitBuffered(env, runId, {
      kind: "StepStarted",
      at: atSignal,
      stepId: "work",
      attempt: 1,
      input: { ref: "inline:null" },
    });
    const returned = await commit(
      env,
      runId,
      signalReceived("sig-1", { n: 2 }),
    );
    expect(returned.lastSeq).toBe(3);
    expect(returned.unconsumedSignals.get("go")).toEqual([
      { id: "sig-1", payload: firstPayload },
    ]);
    const log = await env.repoStore.read(runId);
    expect(log.map(({ kind, seq }) => ({ kind, seq }))).toEqual([
      { kind: "RunStarted", seq: 1 },
      { kind: "SignalReceived", seq: 2 },
      { kind: "StepStarted", seq: 3 },
    ]);
    expect(log.filter((event) => event.kind === "SignalReceived")).toEqual([
      expect.objectContaining({ signalId: "sig-1", payload: firstPayload }),
    ]);
  } finally {
    dropChain(env, runId);
  }
});

// A store over `inner` that records the `afterSeq` hint and the number of
// events each read returns. With `ignoreHint` it returns the whole log, as
// a store that does not use the hint does.
function recordingStore(
  inner: RepoStore,
  opts: { ignoreHint: boolean },
): {
  repoStore: RepoStore;
  reads: { afterSeq: number | undefined; returned: number }[];
} {
  const reads: { afterSeq: number | undefined; returned: number }[] = [];
  return {
    reads,
    repoStore: {
      ...inner,
      async read(runId, afterSeq) {
        const events = await inner.read(
          runId,
          opts.ignoreHint ? undefined : afterSeq,
        );
        reads.push({ afterSeq, returned: events.length });
        return events;
      },
    },
  };
}

function cachedStateEvents(runId: string): EventDraft[] {
  const at = "2026-01-01T00:00:00.000Z";
  return [
    {
      kind: "RunStarted",
      at,
      runId,
      definitionHash: "definition",
      trigger: { type: "manual", payload: null },
    },
    {
      kind: "StepStarted",
      at,
      stepId: "work",
      attempt: 1,
      input: { ref: "inline:null" },
    },
    {
      kind: "SignalAwaited",
      at,
      stepId: "work",
      signalName: "go",
    },
    signalReceived("sig-1", { n: 1 }),
    {
      kind: "StepCompleted",
      at,
      stepId: "work",
      attempt: 1,
      output: { ref: "inline:null" },
    },
  ];
}

for (const ignoreHint of [false, true]) {
  test(`the folded state equals a full reduce after each commit (store ${ignoreHint ? "ignores" : "uses"} the hint)`, async () => {
    const runId = `run_folded_state_${String(ignoreHint)}`;
    const inner = createInMemoryRepoStore();
    const { repoStore, reads } = recordingStore(inner, { ignoreHint });
    const env = { repoStore };
    try {
      for (const event of cachedStateEvents(runId)) {
        const state = await commit(env, runId, event);
        const fullReduce = resumeFromLog(runId, await inner.read(runId));
        expect(state).toEqual(fullReduce);
        expect(await reloadState(env, runId)).toEqual(fullReduce);
      }
      // A writer outside the chain appends; the next read folds it on.
      const tip = (await inner.read(runId)).length;
      await inner.append(runId, {
        kind: "CancelRequested",
        seq: tip + 1,
        at: "2026-01-01T00:00:00.000Z",
        origin: "supervisor-operator",
        reason: "Operator requested cancellation",
      });
      expect(await reloadState(env, runId)).toEqual(
        resumeFromLog(runId, await inner.read(runId)),
      );
      // Each read after the first asks only for the events after the seq
      // the cache holds.
      expect(reads[0]?.afterSeq).toBeUndefined();
      expect(reads.at(-1)?.afterSeq).toBe(tip);
      if (!ignoreHint) expect(reads.at(-1)?.returned).toBe(1);
    } finally {
      dropChain(env, runId);
    }
  });
}

test("changing adapters or dropping the chain forces a full read of the same history", async () => {
  const runId = "run_folded_state_fresh";
  const inner = createInMemoryRepoStore();
  const first = recordingStore(inner, { ignoreHint: false });
  try {
    for (const event of cachedStateEvents(runId)) {
      await commit({ repoStore: first.repoStore }, runId, event);
    }
    const before = await reloadState({ repoStore: first.repoStore }, runId);

    // These adapters share a commit scope, but read hints belong to the
    // adapter that produced the cached state.
    const fresh = recordingStore(inner, { ignoreHint: false });
    const dropped = recordingStore(inner, { ignoreHint: false });
    await reloadState({ repoStore: dropped.repoStore }, runId);
    dropChain(dropped, runId);
    dropped.reads.length = 0;
    for (const { repoStore, reads } of [dropped, fresh]) {
      const state = await reloadState({ repoStore }, runId);
      expect(reads).toEqual([
        { afterSeq: undefined, returned: before.lastSeq },
      ]);
      expect(state).toEqual(before);
      expect(state).toEqual(resumeFromLog(runId, await inner.read(runId)));
    }
  } finally {
    dropChain(first, runId);
  }
});

function runStarted(runId: string): EventDraft {
  return {
    kind: "RunStarted",
    at: "2026-01-01T00:00:00.000Z",
    runId,
    definitionHash: "definition",
    trigger: { type: "manual", payload: null },
  };
}

test("a rejected batch leaves the next sequence and pending events untouched", async () => {
  const runId = "batch-sequence";
  const env = { repoStore: createInMemoryRepoStore() };
  const started = runStarted(runId);
  try {
    await commitBuffered(env, runId, started);
    const step = {
      kind: "StepStarted" as const,
      at: started.at,
      stepId: "work",
      attempt: 1,
      input: { ref: "inline:null" },
    };
    await expect(
      commitBufferedFrom(env, runId, () => [step, step]),
    ).rejects.toThrow(/already has state/);
    expect(bufferedEvents(env, runId)).toEqual([{ ...started, seq: 1 }]);
    await commit(env, runId, step);
    expect(await env.repoStore.read(runId)).toEqual([
      { ...started, seq: 1 },
      { ...step, seq: 2 },
    ]);
  } finally {
    dropChain(env, runId);
  }
});

test("a failed flush and teardown leave another history with the same id alone", async () => {
  const runId = "independent";
  const owner = {};
  const failure = new Error("write failed");
  const first = {
    repoStore: {
      ...createInMemoryRepoStore(),
      commitScope: { owner, key: "first" },
      async appendBatch() {
        throw failure;
      },
    },
  };
  const second = {
    repoStore: {
      ...createInMemoryRepoStore(),
      commitScope: { owner, key: "second" },
    },
  };
  try {
    await commitBuffered(first, runId, runStarted(runId));
    await commitBuffered(second, runId, runStarted(runId));
    await expect(flushChain(first, runId)).rejects.toBe(failure);
    dropChain(first, runId);
    expect(bufferedEvents(second, runId)).toEqual([
      { ...runStarted(runId), seq: 1 },
    ]);
    await flushChain(second, runId);
    expect(await second.repoStore.read(runId)).toEqual([
      { ...runStarted(runId), seq: 1 },
    ]);
  } finally {
    dropChain(first, runId);
    dropChain(second, runId);
  }
});

test("a cached terminal run cannot capture another store's buffer waiter", async () => {
  const runId = "cached-terminal";
  const finished = { repoStore: createInMemoryRepoStore() };
  const live = { repoStore: createInMemoryRepoStore() };
  const started = runStarted(runId);
  try {
    await finished.repoStore.appendBatch(runId, [
      { ...started, seq: 1 },
      { kind: "RunCompleted", at: started.at, seq: 2 },
    ]);
    expect((await reloadState(finished, runId)).phase).toBe("completed");

    const buffered = whenRunNextBuffers(live, runId);
    await commitBuffered(live, runId, started);
    await buffered;
    expect(bufferedEvents(finished, runId)).toEqual([]);
    dropChain(finished, runId);
    expect(bufferedEvents(live, runId)).toEqual([{ ...started, seq: 1 }]);
  } finally {
    dropChain(finished, runId);
    dropChain(live, runId);
  }
});

test("the folded states keep the 64 most recently read runs", async () => {
  const inner = createInMemoryRepoStore();
  const { repoStore, reads } = recordingStore(inner, { ignoreHint: false });
  const env = { repoStore };
  const runIds = Array.from({ length: 65 }, (_, i) => `run_lru_${String(i)}`);
  try {
    for (const runId of runIds) {
      await commit(env, runId, runStarted(runId));
      await reloadState(env, runId);
    }
    const [oldest] = runIds;
    const newest = runIds.at(-1);
    if (oldest === undefined || newest === undefined) {
      throw new Error("no runs");
    }
    reads.length = 0;
    await reloadState(env, newest);
    await reloadState(env, oldest);
    expect(reads.map((read) => read.afterSeq)).toEqual([1, undefined]);
  } finally {
    for (const runId of runIds) dropChain(env, runId);
  }
});

test("a read that finishes late does not move the folded state back", async () => {
  const inner = createInMemoryRepoStore();
  const runId = "run_late_read";
  const slowReadDone = Promise.withResolvers<undefined>();
  const releaseSlowRead = Promise.withResolvers<undefined>();
  let slow = true;
  const hints: (number | undefined)[] = [];
  const repoStore: RepoStore = {
    ...inner,
    async read(id, afterSeq) {
      hints.push(afterSeq);
      const events = [...(await inner.read(id, afterSeq))];
      if (slow) {
        slow = false;
        slowReadDone.resolve(undefined);
        await releaseSlowRead.promise;
      }
      return events;
    },
  };
  const env = { repoStore };
  try {
    await inner.append(runId, { ...runStarted(runId), seq: 1 });
    const slowRead = reloadState(env, runId);
    await slowReadDone.promise;
    await inner.append(runId, {
      kind: "StepStarted",
      seq: 2,
      at: "2026-01-01T00:00:00.000Z",
      stepId: "a",
      attempt: 1,
      input: { ref: "inline:null" },
    });
    expect((await reloadState(env, runId)).lastSeq).toBe(2);
    releaseSlowRead.resolve(undefined);
    expect((await slowRead).lastSeq).toBe(1);

    hints.length = 0;
    const after = await reloadState(env, runId);
    expect(hints).toEqual([2]);
    expect(after).toEqual(resumeFromLog(runId, await inner.read(runId)));
  } finally {
    dropChain(env, runId);
  }
});
