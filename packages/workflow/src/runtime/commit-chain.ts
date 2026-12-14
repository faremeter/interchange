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

type RunCommits = {
  runId: string;
  readonly scope: RepoStore["commitScope"];
  tail?: Promise<unknown>;
  pending: WorkflowEvent[];
  writer?: RepoStore;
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
    pending: [],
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
    run.pending.length === 0 &&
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
  if (run !== undefined) forget(run);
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

/** A shallow copy of the run's current buffer in this history. */
export function bufferedEvents(
  env: CommitEnv,
  runId: string,
): readonly WorkflowEvent[] {
  return findRun(env, runId)?.pending.slice() ?? [];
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
  let state = await readDurableState(env, run);
  for (const event of run.pending) state = applyEvent(state, event);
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

async function flushBuffer(
  env: CommitEnv,
  run: RunCommits,
  stepState: StepStateDelta | null,
): Promise<void> {
  const events = run.pending;
  const last = events.at(-1);
  if (last === undefined) return;
  run.pending = [];
  delete run.writer;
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
    markRepoWriteFailure(cause);
    run.failure = cause;
    run.onFlushFailure?.();
    throw cause;
  }
  run.durableSeq = last.seq;
  run.durableWaiters = run.durableWaiters.filter((waiter) => {
    if (waiter.seq > last.seq) return true;
    waiter.resolve();
    return false;
  });
}

/**
 * A `SignalReceived` whose id is already on this run. Host `deliver`
 * appends that blob, and the runtime commits the same id again; the
 * in-memory channel does not append, so the first commit still records
 * it. A finished run is not this case: `applyEvent` must still reject
 * the event before anything is buffered.
 */
function signalAlreadyRecorded(state: RunState, event: WorkflowEvent): boolean {
  return (
    event.kind === "SignalReceived" &&
    !isTerminalRunPhase(state.phase) &&
    state.observedSignalIds.has(event.signalId)
  );
}

/**
 * Serialize an event commit per `runId` and assign its seq under the
 * lock, then DEFER the durable write into the pending buffer. Callers
 * may build the event from their locally-observed state (which may
 * carry a stale `lastSeq` if another commit landed concurrently); the
 * chain reads the canonical state (durable + pending) inside the lock
 * and reassigns the event's seq to `fresh.lastSeq + 1` before
 * buffering. The transition is validated before buffering so a
 * state-machine rejection leaves the buffer clean.
 *
 * The durable write happens at the next `flushChain` / `commit`
 * (segment boundary). Use this for the run body's intra-segment
 * events; use `commit` for events that must persist immediately
 * (the segment-boundary suspension/terminal events flushed via the
 * run body's explicit `flushChain`, the run-local scheduler's
 * `TimerFired`, and the control-plane `cancel`).
 */
export async function commitBuffered(
  env: CommitEnv,
  runId: string,
  event: WorkflowEvent,
): Promise<RunState> {
  return commitBufferedFrom(env, runId, (fresh) => {
    if (signalAlreadyRecorded(fresh, event)) return [];
    return [event];
  });
}

// Validate the events `build` returns for `fresh` in order, each at the next
// seq. A rejection throws before the caller buffers any of them.
function applyBuilt(
  fresh: RunState,
  build: (fresh: RunState) => readonly WorkflowEvent[],
): { state: RunState; events: WorkflowEvent[] } {
  let state = fresh;
  const events: WorkflowEvent[] = [];
  for (const event of build(fresh)) {
    const adjusted: WorkflowEvent = { ...event, seq: state.lastSeq + 1 };
    state = applyEvent(state, adjusted);
    events.push(adjusted);
  }
  return { state, events };
}

/**
 * Like `commitBuffered`, but the caller builds the events from the
 * canonical state inside the lock, so it can base a write on state no
 * other commit changes in between. The events land together or not at
 * all: each is validated in order and none is buffered unless all
 * apply. An empty list commits nothing.
 */
export async function commitBufferedFrom(
  env: CommitEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
): Promise<RunState> {
  const run = runCommits(env, runId);
  return followChain(run, async () => {
    const fresh = await readStateWithPending(env, run);
    const { state, events } = applyBuilt(fresh, build);
    if (events.length === 0) return state;
    run.pending.push(...events);
    run.writer = env.repoStore;
    for (const wake of run.bufferWaiters.splice(0)) wake();
    return state;
  });
}

/**
 * Like `commitBufferedFrom`, but immediate like `commit`: the pending
 * buffer and the built events land in ONE durable `appendBatch` in the
 * same chain turn. None of the events is ever buffered on its own, so no
 * other writer's flush can carry part of them to disk.
 */
export async function commitFrom(
  env: CommitEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
): Promise<RunState> {
  return commitDurablyFrom(env, runId, build, null);
}

/**
 * Like `commitFrom`, but `stepState` lands in the same durable commit as
 * the pending buffer and the built events, through
 * `appendBatchWithStepState`. `build` must return at least one event,
 * since a step-state change lands with the event that records it. An
 * empty build throws before anything is buffered or flushed, and does
 * not mark the run's flush failed.
 */
export async function commitFromWithStepState(
  env: CommitEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
  stepState: StepStateDelta,
): Promise<RunState> {
  return commitDurablyFrom(env, runId, build, stepState);
}

function commitDurablyFrom(
  env: CommitEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
  stepState: StepStateDelta | null,
): Promise<RunState> {
  const run = runCommits(env, runId);
  return followChain(run, async () => {
    const fresh = await readStateWithPending(env, run);
    const { state, events } = applyBuilt(fresh, build);
    // The change must land with an event of its own. The store sees only
    // the flushed batch, so it cannot tell that event from unrelated
    // buffered events that the change would otherwise ride on.
    if (stepState !== null && events.length === 0) {
      throw new Error(
        `step-state commit for run ${runId} built no event to record it`,
      );
    }
    run.pending.push(...events);
    await flushBuffer(env, run, stepState);
    return state;
  });
}

/**
 * Serialize an event commit per `runId` and assign its seq under the
 * lock, flushing any pending buffer and this event together in ONE
 * durable `appendBatch`. This is the immediate-durability path: the
 * event is on disk when the returned promise resolves.
 *
 * Flushing the pending buffer first keeps the durable tip contiguous
 * even when a buffering run body and an immediate external writer
 * interleave on the same runId: the chain serializes them, and the
 * immediate writer drains whatever the run body buffered before
 * landing its own event.
 */
export async function commit(
  env: CommitEnv,
  runId: string,
  event: WorkflowEvent,
): Promise<RunState> {
  const run = runCommits(env, runId);
  return followChain(run, async () => {
    const fresh = await readStateWithPending(env, run);
    if (signalAlreadyRecorded(fresh, event)) {
      // This event is not appended. Events already buffered still have
      // to land: immediate commit drains the buffer either way.
      await flushBuffer(env, run, null);
      return fresh;
    }
    const adjustedEvent: WorkflowEvent = { ...event, seq: fresh.lastSeq + 1 };
    // Validate the transition before appending so a state-machine
    // rejection leaves the log clean. A subsequent commit on the same
    // chain reads back a coherent log instead of a stray event the
    // transition function refuses to replay.
    const nextState = applyEvent(fresh, adjustedEvent);
    run.pending.push(adjustedEvent);
    await flushBuffer(env, run, null);
    return nextState;
  });
}

export async function flushChain(env: CommitEnv, runId: string): Promise<void> {
  const run = runCommits(env, runId);
  await followChain(run, () => flushBuffer(env, run, null));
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
    run.pending = [];
    delete run.writer;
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
    await flushBuffer(env, run, null);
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
      if (run.writer !== undefined)
        writes.push(flushChain({ repoStore: run.writer }, run.runId));
    }
  }
  await Promise.all(writes);
}
