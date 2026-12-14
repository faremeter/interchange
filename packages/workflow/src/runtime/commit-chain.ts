// commitBuffered defers writes until flushChain or a durable commit.
// Persist StepStarted before invoking an agent or action, wait markers
// before parking, and terminal events before reporting the result.
// withRunCommitBarrier flushes and holds the chain for external writers.
// reloadState includes pending events. Never mutate its shared state.

import {
  applyEvent,
  emptyState,
  isTerminalRunPhase,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RepoStore, StepStateDelta } from "./env";

export type CommitEnv = {
  repoStore: RepoStore;
};

type EventBuffer = {
  events: WorkflowEvent[];
  writer: RepoStore;
  // Readers can outlive the flush. A submitted batch stays valid for
  // older snapshots even after the run releases its reference.
  stage: "pending" | "submitted" | "discarded";
};

type RunCommits = {
  runId: string;
  readonly scope: RepoStore["commitScope"];
  tail?: Promise<unknown>;
  buffer?: EventBuffer;
  bufferWaiters: (() => void)[];
  failure?: unknown;
  onFlushFailure?: () => void;
  durableSeq: number;
  durableWaiters: { seq: number; resolve: () => void }[];
  cached?: { repoStore: RepoStore; state: RunState };
};

// A local run can reuse an id in a different history. The runtime, timer,
// signal and cancellation writers for one history must share a chain.
const runs = new Map<string, Set<RunCommits>>();
const MAX_DURABLE_STATES = 64;
const recent = new Set<RunCommits>();

function findRun(env: CommitEnv, runId: string): RunCommits | undefined {
  const group = runs.get(runId);
  if (group === undefined) return undefined;
  const { owner, key } = env.repoStore.commitScope;
  for (const run of group) {
    if (run.scope.owner === owner && run.scope.key === key) return run;
  }
  return undefined;
}

function runCommits(env: CommitEnv, runId: string): RunCommits {
  const existing = findRun(env, runId);
  if (existing !== undefined) return existing;
  const run: RunCommits = {
    runId,
    scope: env.repoStore.commitScope,
    bufferWaiters: [],
    durableSeq: 0,
    durableWaiters: [],
  };
  const group = runs.get(runId) ?? new Set<RunCommits>();
  group.add(run);
  runs.set(runId, group);
  return run;
}

function forget(run: RunCommits): void {
  recent.delete(run);
  const group = runs.get(run.runId);
  group?.delete(run);
  if (group?.size === 0) runs.delete(run.runId);
}

// Reads and external barriers can run without a runtime to call dropChain.
function releaseIdle(run: RunCommits): void {
  if (
    run.tail === undefined &&
    run.cached === undefined &&
    run.buffer === undefined &&
    run.bufferWaiters.length === 0 &&
    run.onFlushFailure === undefined &&
    run.failure === undefined &&
    run.durableWaiters.length === 0 &&
    run.durableSeq === 0
  )
    forget(run);
}

/** Discard unfinished batches so recovery starts from the durable log. */
export function dropChain(env: CommitEnv, runId: string): void {
  const run = findRun(env, runId);
  if (run === undefined) return;
  discardBuffer(run);
  forget(run);
}

/** Resolves on the next buffered write, before the flush. */
export function whenRunNextBuffers(
  env: CommitEnv,
  runId: string,
): Promise<void> {
  const run = runCommits(env, runId);
  return new Promise((resolve) => {
    run.bufferWaiters.push(resolve);
  });
}

/**
 * A shallow copy of this run's buffer. Until the store acknowledges a
 * flush, the log and the buffer can both contain the same events.
 */
export function bufferedEvents(
  env: CommitEnv,
  runId: string,
): readonly WorkflowEvent[] {
  return findRun(env, runId)?.buffer?.events.slice() ?? [];
}

async function readDurableState(
  env: CommitEnv,
  run: RunCommits,
): Promise<RunState> {
  const { runId, cached } = run;
  const base = cached?.repoStore === env.repoStore ? cached.state : undefined;
  const durable = await env.repoStore.read(runId, base?.lastSeq);
  let state = base ?? emptyState(runId);
  for (const event of durable) {
    // Stores may ignore afterSeq and return the entire log.
    if (base === undefined || event.seq > base.lastSeq)
      state = applyEvent(state, event);
  }

  // An overlapping read may already have folded a later tip or the run
  // may have ended. Cache eviction must never discard active writers.
  if (
    state.lastSeq > 0 &&
    runs.get(runId)?.has(run) &&
    (run.cached?.repoStore !== env.repoStore ||
      run.cached.state.lastSeq <= state.lastSeq)
  ) {
    run.cached = { repoStore: env.repoStore, state };
    recent.delete(run);
    recent.add(run);
    if (recent.size > MAX_DURABLE_STATES) {
      const oldest = recent.values().next().value;
      if (oldest !== undefined) {
        recent.delete(oldest);
        delete oldest.cached;
        releaseIdle(oldest);
      }
    }
  }
  return state;
}

async function readStateWithPending(
  env: CommitEnv,
  run: RunCommits,
): Promise<RunState> {
  // A flush can replace the buffer while a read holds the old log tip.
  const buffer = run.buffer;
  let state = await readDurableState(env, run);
  if (buffer === undefined || buffer.stage === "discarded") return state;
  for (const event of buffer.events) {
    // The store can expose our append before acknowledging it. A collision
    // with an unsubmitted event still has to reach the reducer.
    if (buffer.stage === "submitted" && event.seq <= state.lastSeq) continue;
    state = applyEvent(state, event);
  }
  return state;
}

const repoWriteFailure = Symbol("repoWriteFailure");

// An append can fail before or after the store publishes it. Recovery
// must read the durable log before deciding how the run ended.
export function markRepoWriteFailure(cause: unknown): void {
  if (typeof cause === "object" && cause !== null) {
    Object.defineProperty(cause, repoWriteFailure, { value: true });
  }
}

export function isRepoWriteFailure(cause: unknown): boolean {
  return (
    typeof cause === "object" && cause !== null && repoWriteFailure in cause
  );
}

// A nested run's error can carry the same marker. Only a failure of this
// run's own flush stops all its later writes.
export function isRunFlushFailure(
  env: CommitEnv,
  runId: string,
  cause: unknown,
): boolean {
  return cause !== undefined && flushFailureCause(env, runId) === cause;
}

export function flushFailureCause(env: CommitEnv, runId: string): unknown {
  return findRun(env, runId)?.failure;
}

// A parked runner may never settle, so a failed external flush must
// wake the run loop directly.
export function onRunFlushFailure(
  env: CommitEnv,
  runId: string,
  wake: () => void,
): void {
  const run = runCommits(env, runId);
  run.onFlushFailure = wake;
  if (run.failure !== undefined) wake();
}

/** Resolves when the store acknowledges a flush through this sequence. */
export function whenRunDurable(
  env: CommitEnv,
  runId: string,
  seq: number,
): Promise<void> {
  const run = runCommits(env, runId);
  if (run.durableSeq >= seq) return Promise.resolve();
  return new Promise((resolve) => {
    run.durableWaiters.push({ seq, resolve });
  });
}

function followChain<T>(run: RunCommits, body: () => Promise<T>): Promise<T> {
  const prev = run.tail ?? Promise.resolve();
  const next = (async () => {
    await prev.catch(() => undefined);
    if (run.failure !== undefined) throw run.failure;
    return body();
  })();
  run.tail = next;
  return next;
}

function discardBuffer(run: RunCommits): void {
  if (run.buffer === undefined) return;
  run.buffer.stage = "discarded";
  delete run.buffer;
}

async function flushBuffer(
  env: CommitEnv,
  run: RunCommits,
  durable: WorkflowEvent[],
  stepState: StepStateDelta | null,
): Promise<void> {
  const buffer = run.buffer;
  // Appending to buffer.events here would expose the durable suffix to
  // readers before the store publishes it.
  let events = durable;
  if (buffer !== undefined) {
    buffer.stage = "submitted";
    events =
      durable.length === 0 ? buffer.events : buffer.events.concat(durable);
  }
  const last = events.at(-1);
  if (last === undefined) return;
  try {
    if (stepState === null) {
      await env.repoStore.appendBatch(run.runId, events);
    } else {
      await env.repoStore.appendBatchWithStepState(
        run.runId,
        events,
        stepState,
      );
    }
  } catch (cause) {
    discardBuffer(run);
    markRepoWriteFailure(cause);
    run.failure = cause;
    run.onFlushFailure?.();
    throw cause;
  }
  delete run.buffer;
  run.durableSeq = last.seq;
  run.durableWaiters = run.durableWaiters.filter((waiter) => {
    if (waiter.seq > last.seq) return true;
    waiter.resolve();
    return false;
  });
}

/** The commit chain assigns the sequence under the run's write lock. */
export type EventDraft<E extends WorkflowEvent = WorkflowEvent> =
  E extends WorkflowEvent ? Omit<E, "seq"> & { seq?: never } : never;

type BuildEvents = (fresh: RunState) => readonly EventDraft[];
export type FinishBatch = (after: RunState) => EventDraft | undefined;

// Every event in the batch must be valid before any of them enter the
// buffer. A terminal event can depend on the result of the preceding ones.
export function prepareBatch(
  fresh: RunState,
  drafts: readonly EventDraft[],
  finish?: FinishBatch,
) {
  let next = fresh;
  const events: WorkflowEvent[] = [];
  function append(draft: EventDraft): void {
    const event = { ...draft, seq: next.lastSeq + 1 };
    next = applyEvent(next, event);
    events.push(event);
  }
  for (const draft of drafts) append(draft);
  const terminal = finish?.(next);
  if (terminal !== undefined) append(terminal);
  return { events, next };
}

function singleEvent(event: EventDraft): BuildEvents {
  return (fresh) => {
    // Host delivery can have recorded the signal before the runtime saw it.
    // Still let the reducer reject a delivery after a terminal event.
    if (
      event.kind === "SignalReceived" &&
      !isTerminalRunPhase(fresh.phase) &&
      fresh.observedSignalIds.has(event.signalId)
    )
      return [];
    return [event];
  };
}

/** Validate now and defer the durable write until the next flush. */
export function commitBuffered(
  env: CommitEnv,
  runId: string,
  event: EventDraft,
): Promise<RunState> {
  return commitBufferedFrom(env, runId, singleEvent(event));
}

/**
 * Build against the latest state under the lock. Validate the entire
 * batch before buffering any event. An empty batch leaves the buffer alone.
 */
export function commitBufferedFrom(
  env: CommitEnv,
  runId: string,
  build: BuildEvents,
): Promise<RunState> {
  const run = runCommits(env, runId);
  return followChain(run, async () => {
    const fresh = await readStateWithPending(env, run);
    const { next, events } = prepareBatch(fresh, build(fresh));
    if (events.length > 0) {
      if (run.buffer === undefined) {
        run.buffer = { events, writer: env.repoStore, stage: "pending" };
      } else {
        run.buffer.events.push(...events);
        run.buffer.writer = env.repoStore;
      }
      for (const wake of run.bufferWaiters.splice(0)) wake();
    }
    return next;
  });
}

/** Wait for the store to persist the batch. Duplicates still flush it. */
export function commit(
  env: CommitEnv,
  runId: string,
  event: EventDraft,
): Promise<RunState> {
  return commitFrom(env, runId, singleEvent(event));
}

/**
 * Validate the batch as a whole and append it with the pending events
 * in one write. An empty batch still flushes any pending events.
 */
export function commitFrom(
  env: CommitEnv,
  runId: string,
  build: BuildEvents,
  finish?: FinishBatch,
): Promise<RunState> {
  return commitDurablyFrom(env, runId, build, null, finish);
}

/** The turn's state must land in the same write as its own event. */
export function commitFromWithStepState(
  env: CommitEnv,
  runId: string,
  build: BuildEvents,
  stepState: StepStateDelta,
  finish?: FinishBatch,
): Promise<RunState> {
  return commitDurablyFrom(env, runId, build, stepState, finish);
}

function commitDurablyFrom(
  env: CommitEnv,
  runId: string,
  build: BuildEvents,
  stepState: StepStateDelta | null,
  finish: FinishBatch | undefined,
): Promise<RunState> {
  const run = runCommits(env, runId);
  return followChain(run, async () => {
    const fresh = await readStateWithPending(env, run);
    const drafts = build(fresh);
    // Neither buffered events nor RunCompleted can settle this turn.
    if (stepState !== null && drafts.length === 0) {
      throw new Error(
        `step-state commit for run ${runId} built no event to record it`,
      );
    }
    const { next, events } = prepareBatch(fresh, drafts, finish);
    await flushBuffer(env, run, events, stepState);
    return next;
  });
}

export async function flushChain(env: CommitEnv, runId: string): Promise<void> {
  const run = runCommits(env, runId);
  await followChain(run, () => flushBuffer(env, run, [], null));
}

// A thrown body settles against the durable prefix. A nested commit
// inside this link would wait on itself.
export function runAfterDiscardingBuffer<T>(
  env: CommitEnv,
  runId: string,
  body: () => Promise<T>,
): Promise<T> {
  const run = runCommits(env, runId);
  return followChain(run, async () => {
    discardBuffer(run);
    return body();
  });
}

/** Flush and exclude runtime commits while an external writer advances the log. */
export function withRunCommitBarrier<T>(
  env: CommitEnv,
  runId: string,
  write: () => Promise<T>,
): Promise<T> {
  const run = runCommits(env, runId);
  const next = followChain(run, async () => {
    await flushBuffer(env, run, [], null);
    return write();
  });
  return next.finally(() => {
    if (run.tail !== next) return;
    delete run.tail;
    releaseIdle(run);
  });
}

/** Includes buffered events. The cache can share this state across reads. */
export async function reloadState(
  env: CommitEnv,
  runId: string,
): Promise<RunState> {
  const run = runCommits(env, runId);
  try {
    return await readStateWithPending(env, run);
  } finally {
    releaseIdle(run);
  }
}

export async function flushAllBuffers(): Promise<void> {
  const writes: Promise<void>[] = [];
  for (const group of runs.values()) {
    for (const run of group) {
      if (run.buffer?.stage === "pending") {
        writes.push(flushChain({ repoStore: run.buffer.writer }, run.runId));
      }
    }
  }
  await Promise.all(writes);
}
