// Per-runId commit serialization and segment-buffered durable writes.
//
// Every event commit against a `RepoStore` goes through the chain
// here so the state machine's strictly-monotonic seq invariant
// survives concurrent writers. The runtime body's primitives (which
// own most commits) and the in-memory scheduler (which is the
// single-writer of `TimerFired` in the runLocal env) share the same
// per-runId chain so a TimerFired commit cannot collide on seq with
// a parallel-step commit from the runtime body.
//
// The map is module-scoped because all callers against the same runId
// share the same lock. The chain holds promise references, not
// resources; entries are dropped via `dropChain` when a run settles
// so long-lived processes do not accumulate dead promise chains.
//
// Segment buffering. The run body emits the per-execution run-event
// bracket (RunStarted, StepStarted, StepCompleted, terminal) as a
// sequence of back-to-back commits with nothing durably needed
// between them for a synchronous segment. `commitBuffered` keeps the
// per-event in-memory state-machine validation (the seq assignment
// and transition check are UNCHANGED) but defers the durable write,
// accumulating events in a per-runId pending buffer. The buffer is
// flushed in ONE `appendBatch` at a segment boundary -- a suspension
// (the run parks on a durable wait the outside world drives) or
// completion (the terminal event). This is a persistence-TIMING
// change only: the state machine sees the identical transition
// sequence; only the durable WRITE is coalesced.
//
// Because the seq the chain assigns and every `reloadState` caller's
// next-seq computation must account for buffered-but-unflushed
// events, `reloadState` folds the durable log together with the
// pending buffer. The buffer holds events this process validated
// since the last flush. A sibling primitive can buffer another event
// after a park flush, so the buffer is not empty just because one
// step has parked. Signal delivery, the host scheduler, and a
// control-plane cancel take `withRunCommitBarrier`, which flushes
// that buffer before their own write. The host scheduler still tails
// the durable `TimerSet`. `commit` (immediate)
// flushes any pending buffer before its own event so a buffered run
// body and an immediate writer never compute a colliding seq.

import {
  applyEvent,
  emptyState,
  isTerminalRunPhase,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";

import type { RepoStore, StepStateDelta } from "./env";

const commitChains = new Map<string, Promise<unknown>>();

/**
 * Per-runId pending durable-write buffer. Holds events whose in-memory
 * state-machine transition has been validated but whose durable write
 * has been deferred to the next segment-boundary flush. Module-scoped
 * for the same reason as `commitChains`: all callers against a runId
 * share one buffer, serialized through that runId's chain.
 */
const pendingBuffers = new Map<string, WorkflowEvent[]>();
// The env each run last buffered through, so a host that stops the process
// can make every run's buffer durable first.
const bufferEnvs = new Map<string, CommitEnv>();

export type CommitEnv = {
  repoStore: RepoStore;
};

function getBuffer(runId: string): WorkflowEvent[] {
  let buf = pendingBuffers.get(runId);
  if (buf === undefined) {
    buf = [];
    pendingBuffers.set(runId, buf);
  }
  return buf;
}

const bufferWaiters = new Map<string, (() => void)[]>();

function wake(waiters: Map<string, (() => void)[]>, runId: string): void {
  const list = waiters.get(runId);
  if (list === undefined) return;
  waiters.delete(runId);
  for (const resolve of list) resolve();
}

/** Resolves when the next event is pushed into this run's buffer. */
export function whenRunNextBuffers(runId: string): Promise<void> {
  return new Promise((resolve) => {
    const list = bufferWaiters.get(runId) ?? [];
    list.push(resolve);
    bufferWaiters.set(runId, list);
  });
}

/**
 * Events buffered for this run and not yet flushed. A copy: the caller
 * must not be able to push into the buffer `flush` clears.
 */
export function bufferedEvents(runId: string): readonly WorkflowEvent[] {
  const buf = pendingBuffers.get(runId);
  if (buf === undefined) return [];
  return buf.slice();
}

// Each run's state folded from its durable log, with the store it was
// read from. A read asks the store only for the events after the cached
// seq and folds them on, so a run whose log grows by a few events per
// turn does not read and fold its whole log for each commit. The durable
// log is append-only: an event at or below the cached seq never changes.
// `dropChain` forgets a run, and the least recently read runs beyond
// MAX_DURABLE_STATES are dropped; a dropped run reads its whole log again.
// A read still in flight when `dropChain` runs can keep the run again. Its
// state is still a prefix of the append-only log, and the bound holds.
// Every reader gets the same cached `RunState` object, so a caller must
// not change the state it gets; `applyEvent` copies before it changes one.
const MAX_DURABLE_STATES = 64;
const durableStates = new Map<
  string,
  { repoStore: RepoStore; state: RunState }
>();

async function readDurableState(
  env: CommitEnv,
  runId: string,
): Promise<RunState> {
  const cached = durableStates.get(runId);
  const base =
    cached !== undefined && cached.repoStore === env.repoStore
      ? cached.state
      : null;
  const durable = await env.repoStore.read(runId, base?.lastSeq);
  let state = base ?? emptyState(runId);
  // The seq is a hint the store may ignore, so skip what is folded.
  for (const event of durable) {
    if (base === null || event.seq > base.lastSeq) {
      state = applyEvent(state, event);
    }
  }
  // Keep only a state that holds an event, so a cached seq always names
  // one. A concurrent read can have folded further while this one waited.
  const latest = durableStates.get(runId);
  if (
    state.lastSeq > 0 &&
    (latest === undefined ||
      latest.repoStore !== env.repoStore ||
      latest.state.lastSeq <= state.lastSeq)
  ) {
    durableStates.delete(runId);
    durableStates.set(runId, { repoStore: env.repoStore, state });
    for (const key of durableStates.keys()) {
      if (durableStates.size <= MAX_DURABLE_STATES) break;
      durableStates.delete(key);
    }
  }
  return state;
}

/**
 * Reconstruct the run's current state from the durable log folded
 * with any pending (buffered-but-unflushed) events. Used inside the
 * chain for seq assignment and by every `reloadState` caller in the
 * run body so a next-seq computation accounts for events this segment
 * has emitted but not yet flushed.
 */
async function readStateWithPending(
  env: CommitEnv,
  runId: string,
): Promise<RunState> {
  let state = await readDurableState(env, runId);
  const buf = pendingBuffers.get(runId);
  if (buf !== undefined) {
    for (const event of buf) {
      state = applyEvent(state, event);
    }
  }
  return state;
}

const repoWriteFailure = Symbol("repoWriteFailure");

/**
 * The durable append threw, so this batch is not on disk. Settlement
 * must rethrow it: a substitute terminal event would replace the
 * prefix a re-fire adopts after a crash mid-flush.
 */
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

// A flush that threw dropped its batch: the events are neither durable
// nor still buffered. The writer that flushed them rejects on its own
// promise, and a barrier's finally drops the chain, so a later link
// would otherwise see an empty buffer and succeed. Later links rethrow
// the first cause. `dropChain` forgets it when the run settles.
const failedFlushes = new Map<string, unknown>();
const flushWaiters = new Map<string, (() => void)[]>();

/**
 * The cause is the failed flush recorded for this run. The marker on
 * the error is not enough: a nested run stamps the same marker, and
 * that error rejects into the parent with the marker still set.
 */
export function isRunFlushFailure(runId: string, cause: unknown): boolean {
  const recorded = failedFlushes.get(runId);
  return recorded !== undefined && recorded === cause;
}

/** The failed flush recorded for this run, if this process has seen one. */
export function flushFailureCause(runId: string): unknown {
  return failedFlushes.get(runId);
}

/**
 * Resolves when this run's buffer flush throws. Already resolved when
 * the failure was recorded before the caller started waiting. A parked
 * step never rejects, so the drive loop races this with its step
 * promises. `onFail` runs as the failure is recorded, before the flush
 * that threw rejects to its writer.
 */
export function whenRunFlushFails(
  runId: string,
  onFail: () => void,
): Promise<void> {
  if (failedFlushes.has(runId)) {
    onFail();
    return Promise.resolve();
  }
  return new Promise((resolve) => {
    const list = flushWaiters.get(runId) ?? [];
    list.push(() => {
      onFail();
      resolve();
    });
    flushWaiters.set(runId, list);
  });
}

// The highest seq this process has written durably for a run, and who waits
// for one, behind `whenRunDurable`.
const durableSeqs = new Map<string, number>();
const durableWaiters = new Map<
  string,
  { seq: number; resolve: () => void }[]
>();

/** Resolves once this run's events up to `seq` are durable. */
export function whenRunDurable(runId: string, seq: number): Promise<void> {
  if ((durableSeqs.get(runId) ?? -1) >= seq) return Promise.resolve();
  return new Promise((resolve) => {
    const list = durableWaiters.get(runId) ?? [];
    list.push({ seq, resolve });
    durableWaiters.set(runId, list);
  });
}

function noteDurable(runId: string, seq: number): void {
  durableSeqs.set(runId, Math.max(durableSeqs.get(runId) ?? -1, seq));
  const list = durableWaiters.get(runId);
  if (list === undefined) return;
  const waiting = list.filter((waiter) => {
    if (waiter.seq > seq) return true;
    waiter.resolve();
    return false;
  });
  if (waiting.length === 0) durableWaiters.delete(runId);
  else durableWaiters.set(runId, waiting);
}

function throwIfFlushFailed(runId: string): void {
  const cause = failedFlushes.get(runId);
  if (cause !== undefined) throw cause;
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

function followChain<T>(runId: string, body: () => Promise<T>): Promise<T> {
  const prev = commitChains.get(runId) ?? Promise.resolve();
  const next = (async () => {
    await prev.catch(() => undefined);
    throwIfFlushFailed(runId);
    return body();
  })();
  commitChains.set(runId, next);
  return next;
}

/**
 * Flush the pending buffer in ONE durable store write: `appendBatch`,
 * or `appendBatchWithStepState` when `stepState` is set, so the change
 * lands in the same commit as the buffered events. Called under the
 * per-runId chain lock so the flushed seqs are contiguous on the
 * durable tip. No-op when the buffer is empty and there is no
 * step-state change. A throw from the store records a sticky flush
 * failure for the run.
 */
async function flushBuffer(
  env: CommitEnv,
  runId: string,
  stepState: StepStateDelta | null,
): Promise<void> {
  const buf = pendingBuffers.get(runId);
  const events = buf === undefined ? [] : buf.slice();
  if (events.length === 0 && stepState === null) return;
  if (buf !== undefined) buf.length = 0;
  try {
    if (stepState === null) {
      await env.repoStore.appendBatch(runId, events);
    } else {
      await env.repoStore.appendBatchWithStepState(runId, events, stepState);
    }
  } catch (cause) {
    markRepoWriteFailure(cause);
    if (!failedFlushes.has(runId)) {
      failedFlushes.set(runId, cause);
      wake(flushWaiters, runId);
    }
    throw cause;
  }
  const last = events.at(-1);
  if (last !== undefined) noteDurable(runId, last.seq);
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
  return followChain(runId, async () => {
    const fresh = await readStateWithPending(env, runId);
    const { state, events } = applyBuilt(fresh, build);
    if (events.length === 0) return state;
    getBuffer(runId).push(...events);
    bufferEnvs.set(runId, env);
    wake(bufferWaiters, runId);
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
  return followChain(runId, async () => {
    const fresh = await readStateWithPending(env, runId);
    const { state, events } = applyBuilt(fresh, build);
    // The change must land with an event of its own. The store sees only
    // the flushed batch, so it cannot tell that event from unrelated
    // buffered events that the change would otherwise ride on.
    if (stepState !== null && events.length === 0) {
      throw new Error(
        `step-state commit for run ${runId} built no event to record it`,
      );
    }
    getBuffer(runId).push(...events);
    await flushBuffer(env, runId, stepState);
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
  return followChain(runId, async () => {
    const fresh = await readStateWithPending(env, runId);
    if (signalAlreadyRecorded(fresh, event)) {
      // This event is not appended. Events already buffered still have
      // to land: immediate commit drains the buffer either way.
      await flushBuffer(env, runId, null);
      return fresh;
    }
    const adjustedEvent: WorkflowEvent = { ...event, seq: fresh.lastSeq + 1 };
    // Validate the transition before appending so a state-machine
    // rejection leaves the log clean. A subsequent commit on the same
    // chain reads back a coherent log instead of a stray event the
    // transition function refuses to replay.
    const nextState = applyEvent(fresh, adjustedEvent);
    getBuffer(runId).push(adjustedEvent);
    await flushBuffer(env, runId, null);
    return nextState;
  });
}

/**
 * Flush the per-runId pending buffer to durable storage in ONE
 * `appendBatch`, serialized through the chain. Called by the run body
 * at a segment boundary AFTER it has buffered the boundary event
 * (the suspension marker or terminal) so that event is the LAST in
 * the flushed batch and is durable before the run parks or settles.
 * No-op when the buffer is empty.
 */
export async function flushChain(env: CommitEnv, runId: string): Promise<void> {
  await followChain(runId, async () => {
    await flushBuffer(env, runId, null);
  });
}

/**
 * Queue `body` behind this run's commit chain, then discard the pending
 * buffer before `body` runs. Links already on the chain finish first,
 * including a barrier `write()` that has started. `body` appends through
 * the repo store. `commit`, `commitBuffered`, `flushChain`, and
 * `withRunCommitBarrier` queue another link that waits on this one.
 */
export function runAfterDiscardingBuffer<T>(
  runId: string,
  body: () => Promise<T>,
): Promise<T> {
  return followChain(runId, async () => {
    pendingBuffers.delete(runId);
    return body();
  });
}

/** Flush and exclude runtime commits while an external writer advances the log. */
export function withRunCommitBarrier<T>(
  env: CommitEnv,
  runId: string,
  write: () => Promise<T>,
): Promise<T> {
  const next = followChain(runId, async () => {
    await flushBuffer(env, runId, null);
    return write();
  });
  return next.finally(() => {
    if (commitChains.get(runId) !== next) return;
    commitChains.delete(runId);
    if (pendingBuffers.get(runId)?.length === 0) pendingBuffers.delete(runId);
  });
}

export async function reloadState(
  env: CommitEnv,
  runId: string,
): Promise<RunState> {
  return readStateWithPending(env, runId);
}

/**
 * Drop the per-runId commit chain entry and pending buffer. Called by
 * the runtime body when a run settles (success, failure, or thrown
 * body) so long-running processes accumulating many workflows do not
 * hold dead promise chains or buffers for runs that crashed during
 * resume seeding or a stall guard. A non-empty buffer at drop time is
 * the crash-mid-segment case: those events were never durable, so
 * discarding them leaves no `runs/<runId>/` partial state -- the
 * recovery substrate (the inbox claim-check) re-drives the message.
 */
export function dropChain(runId: string): void {
  commitChains.delete(runId);
  pendingBuffers.delete(runId);
  bufferEnvs.delete(runId);
  failedFlushes.delete(runId);
  flushWaiters.delete(runId);
  bufferWaiters.delete(runId);
  durableSeqs.delete(runId);
  durableWaiters.delete(runId);
  durableStates.delete(runId);
}

/** Make every run's buffered events durable. */
export async function flushAllBuffers(): Promise<void> {
  await Promise.all(
    [...pendingBuffers].flatMap(([runId, buffer]) => {
      const env = bufferEnvs.get(runId);
      return buffer.length === 0 || env === undefined
        ? []
        : [flushChain(env, runId)];
    }),
  );
}
