// Replays of a run's durable log that recover which signal an await
// consumed and how a signal gate ended.

import {
  applyEvent,
  emptyState,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";

/**
 * Bind the signal a container `signal-relay` await consumed, by REPLAYING the
 * reducer's FIFO signal pairing over the container's durable log. The reducer
 * owns the queue -- `handleSignalReceived` queues a signal with no awaiter and
 * `handleSignalAwaited` consumes the queue head -- so recovering WHICH signal
 * paired with the await at `awaitSeq` means replaying that exact pairing, not
 * re-heuristicking it. A newest-observed heuristic will not do here: it returns the
 * NEWEST observed `SignalReceived` for the name, whereas the reducer consumes
 * the OLDEST queued one, so under multiple queued signals for a name it binds
 * the wrong payload.
 *
 * Two reducer behaviors the pairing depends on, both replayed here:
 *   - dedup by `signalId`: the reducer skips an id already in
 *     `observedSignalIds`. Replay does the same. A second blob is not
 *     required; a log that already has one still skips that id.
 *   - retire an abandoned awaiter: `SignalAwaitAbandoned` drops the awaiter, so
 *     a later signal queues rather than pairing with the retired await; the
 *     replay pops the container's active waiter on abandon to match. The
 *     container awaits a given name single-file, so at most one unpaired waiter
 *     exists at any point.
 *
 * PRECONDITION: `log` is the COMPLETE parent-run log from seq 1. The replay
 * reconstructs the reducer's queue/waiters from `emptyState`, so a windowed
 * suffix would start mid-stream and mis-pair; a non-full log fails loud below.
 *
 * ASSUMPTION for a name-addressed await: a UNIQUE container awaiter per name
 * in the parent run. The name replay filters `SignalAwaited` /
 * `SignalAwaitAbandoned` to `containerStepId` and ignores events that carry
 * `correlationId`, which matches the reducer only while this container is the
 * sole name-addressed step awaiting the name. A correlated park is not on
 * that queue. An await that itself carries `correlationId` binds by that id
 * instead, and a name mismatch against the park holding the id dedups without
 * queueing, matching `handleSignalReceived`.
 */
// Exported for direct unit tests: the reducer-FIFO-replay binding is the
// correctness crux of the signal-relay pass, and its correction cases (dedup,
// FIFO-oldest, abandon-retire) are only reachable on the pre-consume/race-landed
// log-read paths, so they are proven against constructed logs rather than only
// through the runtime driver.
export function boundSignalForContainerAwait(
  log: readonly WorkflowEvent[],
  name: string,
  containerStepId: string,
  awaitSeq: number,
): { payload: unknown; signalId: string } | undefined {
  if (log.length > 0 && log[0]?.seq !== 1) {
    throw new Error(
      `boundSignalForContainerAwait requires the full run log from seq 1; got ` +
        `a log starting at seq ${String(log[0]?.seq)} (a windowed suffix would ` +
        `mis-pair the reducer's FIFO)`,
    );
  }
  const correlationId = correlationIdAt(log, awaitSeq);
  if (correlationId !== undefined) {
    return bindCorrelatedContainerAwait(
      log,
      name,
      containerStepId,
      awaitSeq,
      correlationId,
    );
  }
  const queue: { payload: unknown; signalId: string }[] = [];
  const waiters: number[] = [];
  const pairing = new Map<number, { payload: unknown; signalId: string }>();
  const observed = new Set<string>();
  for (const event of log) {
    if (event.kind === "SignalReceived") {
      if (observed.has(event.signalId)) continue;
      observed.add(event.signalId);
      if (event.correlationId !== undefined || event.signalName !== name) {
        continue;
      }
      const waiter = waiters.shift();
      if (waiter !== undefined) {
        pairing.set(waiter, {
          payload: event.payload,
          signalId: event.signalId,
        });
      } else {
        queue.push({ payload: event.payload, signalId: event.signalId });
      }
    } else if (
      event.kind === "SignalAwaited" &&
      event.correlationId === undefined &&
      event.signalName === name &&
      event.stepId === containerStepId
    ) {
      const head = queue.shift();
      if (head !== undefined) {
        pairing.set(event.seq, head);
      } else {
        waiters.push(event.seq);
      }
    } else if (
      event.kind === "SignalAwaitAbandoned" &&
      event.correlationId === undefined &&
      event.signalName === name &&
      event.stepId === containerStepId
    ) {
      waiters.pop();
    }
  }
  return pairing.get(awaitSeq);
}

export function correlationIdAt(
  log: readonly WorkflowEvent[],
  awaitSeq: number,
): string | undefined {
  for (const event of log) {
    if (event.kind === "SignalAwaited" && event.seq === awaitSeq) {
      return event.correlationId;
    }
  }
  return undefined;
}

/**
 * Bind a container await that carries `correlationId`. Dedup is still
 * run-wide. A delivery for this id pairs only when `signalName` matches;
 * a delivery for this id against a park held under a different name is
 * deduped and not queued. Events for other ids do not enter this queue.
 */
function bindCorrelatedContainerAwait(
  log: readonly WorkflowEvent[],
  name: string,
  containerStepId: string,
  awaitSeq: number,
  correlationId: string,
): { payload: unknown; signalId: string } | undefined {
  const queue: { payload: unknown; signalId: string; signalName: string }[] =
    [];
  const waiters: { seq: number; signalName: string; stepId: string }[] = [];
  const pairing = new Map<number, { payload: unknown; signalId: string }>();
  const observed = new Set<string>();
  for (const event of log) {
    if (event.kind === "SignalReceived") {
      if (observed.has(event.signalId)) continue;
      observed.add(event.signalId);
      if (event.correlationId !== correlationId) continue;
      const waiterIndex = waiters.findIndex(
        (waiter) => waiter.signalName === event.signalName,
      );
      const waiter = waiterIndex >= 0 ? waiters[waiterIndex] : undefined;
      if (waiter !== undefined) {
        waiters.splice(waiterIndex, 1);
        pairing.set(waiter.seq, {
          payload: event.payload,
          signalId: event.signalId,
        });
      } else if (waiters.length === 0) {
        queue.push({
          payload: event.payload,
          signalId: event.signalId,
          signalName: event.signalName,
        });
      }
    } else if (
      event.kind === "SignalAwaited" &&
      event.correlationId === correlationId
    ) {
      const headIndex = queue.findIndex(
        (item) => item.signalName === event.signalName,
      );
      const head = headIndex >= 0 ? queue[headIndex] : undefined;
      if (head !== undefined) {
        queue.splice(headIndex, 1);
        if (event.stepId === containerStepId && event.signalName === name) {
          pairing.set(event.seq, {
            payload: head.payload,
            signalId: head.signalId,
          });
        }
      } else {
        waiters.push({
          seq: event.seq,
          signalName: event.signalName,
          stepId: event.stepId,
        });
      }
    } else if (
      event.kind === "SignalAwaitAbandoned" &&
      (event.correlationId === undefined ||
        event.correlationId === correlationId)
    ) {
      const waiterIndex = waiters.findIndex(
        (waiter) =>
          waiter.stepId === event.stepId &&
          waiter.signalName === event.signalName,
      );
      if (waiterIndex >= 0) waiters.splice(waiterIndex, 1);
    }
  }
  return pairing.get(awaitSeq);
}

type GateOutcome =
  | { timedOut: false; payload: unknown; signalId: string }
  | { timedOut: true };

/**
 * Reconstruct how a single admitted `awaitSignal` gate left `awaiting-signal`,
 * by replaying the reducer's signal FIFO over the full run log and folding the
 * gate's own `TimerFired` as a competing mover. Returns whether a delivered
 * signal moved the gate (with the bound payload and its `signalId`) or the
 * gate's timer fired first, or `undefined` when the log shows nothing moved it
 * (a corrupt in-flight residual the caller surfaces loudly).
 *
 * The caller guarantees, via {@link hasForeignSameNameAwaiter}, that
 * `selfStepId` is the SOLE awaiter of `signalName`, so the reducer's global
 * "first awaiting step for this name" scan can only ever resolve to this gate;
 * a per-gate replay therefore reproduces the reduction faithfully. It mirrors
 * the two reducer rules that decide the binding: a delivery arriving with no
 * awaiter present queues, and the gate's `SignalAwaited` drains the queue HEAD
 * (oldest-first), while a redelivered `signalId` is a dedup no-op. When
 * `selfTimerId` is given, a `TimerFired` for it moves the gate off
 * `awaiting-signal` exactly as `handleTimerFired` does, so whichever of the
 * delivered signal or the fired timer moves the gate first wins the race.
 *
 * Deliberately NOT merged with {@link boundSignalForContainerAwait}: that
 * binder is byte-frozen (the container-relay correctness crux), pairs a
 * container awaiting single-file by `SignalAwaited` seq, honors
 * `SignalAwaitAbandoned`, and returns a bound `signalId`; this one folds a
 * timer mover and returns a timeout-vs-payload discriminant for a plain gate.
 * Unifying them would require editing the frozen binder.
 */
export function reconstructGateOutcome(
  log: readonly WorkflowEvent[],
  signalName: string,
  selfStepId: string,
  selfTimerId?: string,
): GateOutcome | undefined {
  const queue: { payload: unknown; signalId: string }[] = [];
  const observed = new Set<string>();
  let awaiting = false;
  for (const event of log) {
    if (event.kind === "SignalReceived") {
      if (observed.has(event.signalId)) continue;
      observed.add(event.signalId);
      if (
        event.correlationId !== undefined ||
        event.signalName !== signalName
      ) {
        continue;
      }
      if (awaiting) {
        return {
          timedOut: false,
          payload: event.payload,
          signalId: event.signalId,
        };
      }
      queue.push({ payload: event.payload, signalId: event.signalId });
    } else if (
      event.kind === "SignalAwaited" &&
      event.correlationId === undefined &&
      event.signalName === signalName &&
      event.stepId === selfStepId
    ) {
      const head = queue.shift();
      if (head !== undefined) {
        return {
          timedOut: false,
          payload: head.payload,
          signalId: head.signalId,
        };
      }
      awaiting = true;
    } else if (
      selfTimerId !== undefined &&
      event.kind === "TimerFired" &&
      event.timerId === selfTimerId &&
      awaiting
    ) {
      return { timedOut: true };
    }
  }
  return undefined;
}

/**
 * The timer id a timed `awaitSignal` gate armed, read from its durable
 * `TimerSet`. `reconstructGateOutcome` folds a `TimerFired` for this id as the
 * mover that competes with a delivered signal; a no-timeout gate has no
 * `TimerSet`, so this returns `undefined`.
 */
export function gateTimerId(
  log: readonly WorkflowEvent[],
  stepId: string,
): string | undefined {
  for (const event of log) {
    if (event.kind === "TimerSet" && event.stepId === stepId) {
      return event.timerId;
    }
  }
  return undefined;
}

/**
 * Whether any name-addressed `awaitSignal` gate OTHER than `selfStepId`
 * awaited `signalName` anywhere in the run. A `SignalAwaited` that carries
 * `correlationId` is not on the name queue, so it is not a foreign awaiter.
 * `reconstructGateOutcome` replays the reducer name FIFO scoped to a SINGLE
 * name-addressed awaiter of the name, so a second same-name awaiter -- even
 * one that already COMPLETED -- breaks that assumption: the log can no longer
 * say which gate consumed which delivery. The in-flight short-circuit refuses
 * a signal in that topology rather than risk binding a payload to the wrong
 * gate; only a run where `selfStepId` is the sole name-addressed awaiter of the
 * name is provably unambiguous. A completed same-name sibling is the case a
 * phase-scoped in-flight count would miss, so the predicate keys on the
 * durable `SignalAwaited` marker, which outlives the sibling's completion.
 */
export function hasForeignSameNameAwaiter(
  log: readonly WorkflowEvent[],
  signalName: string,
  selfStepId: string,
): boolean {
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.correlationId === undefined &&
      event.signalName === signalName &&
      event.stepId !== selfStepId
    ) {
      return true;
    }
  }
  return false;
}

/**
 * Whether the gate's timer took it off `awaiting-signal`, read from the reducer
 * itself, so same-name gates earlier in the log cannot confuse it. A gate that
 * drained a queued signal never waited, so no timer moved it.
 */
export function timerMovedGate(
  log: readonly WorkflowEvent[],
  runId: string,
  stepId: string,
): boolean {
  let state = emptyState(runId);
  for (const event of log) {
    const waited = state.steps.get(stepId)?.phase === "awaiting-signal";
    state = applyEvent(state, event);
    if (waited && state.steps.get(stepId)?.phase === "in-flight") {
      return event.kind === "TimerFired";
    }
  }
  return false;
}

/**
 * Recover the signal name a step is parked on from the reduced state. A
 * step in `awaiting-signal` carries its channel in `awaitingSignal.name`,
 * reduced from the step's durable `SignalAwaited`. On a crash-resume the
 * agent `step`-suspend arm re-enters `runStep` with only the definition's
 * `StepPrimitive`, which does NOT carry the runtime-minted
 * `signalName(correlationId)` channel (that name lives only on the log);
 * this recovers it so the resume can re-park on the same channel. Mirrors
 * `findUnfiredTimerForStep`: a per-step lookup from reduced state.
 */
export function findAwaitedSignalNameForStep(
  state: RunState,
  stepId: string,
): string | undefined {
  const step = state.steps.get(stepId);
  if (step?.phase !== "awaiting-signal") return undefined;
  return step.awaitingSignal?.name;
}

/**
 * The signal the reducer gave `stepId`'s latest await on `signalName`, or
 * `undefined` while that await is unanswered. Folds the log through the reducer
 * itself, so the binding cannot drift from the run's own state.
 */
export function signalBoundToAwait(
  runId: string,
  log: readonly WorkflowEvent[],
  stepId: string,
  signalName: string,
): { payload: unknown; signalId: string } | undefined {
  let state = emptyState(runId);
  let bound: { payload: unknown; signalId: string } | undefined;
  for (const event of log) {
    const queued = state.unconsumedSignals.get(signalName)?.[0];
    const wasAwaiting =
      findAwaitedSignalNameForStep(state, stepId) === signalName;
    state = applyEvent(state, event);
    const awaiting = findAwaitedSignalNameForStep(state, stepId) === signalName;
    if (
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      event.signalName === signalName
    ) {
      bound =
        awaiting || queued === undefined
          ? undefined
          : { payload: queued.payload, signalId: queued.id };
    } else if (event.kind === "SignalReceived" && wasAwaiting && !awaiting) {
      bound = { payload: event.payload, signalId: event.signalId };
    }
  }
  return bound;
}
