// Replays of a run's durable log that recover which signal an await
// consumed and how a signal gate ended.

import {
  applyEvent,
  emptyState,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";

/**
 * The signal a container's `signal-relay` await at `awaitSeq` consumed, found
 * by replaying the reducer's FIFO pairing: `handleSignalReceived` queues a
 * signal no one awaits and `handleSignalAwaited` takes the oldest queued one.
 * The replay also skips a `signalId` already observed, and drops the
 * container's waiter on `SignalAwaitAbandoned`, as the reducer does.
 *
 * `log` must be the full run log from seq 1, or the replay would start
 * mid-queue and mis-pair. A name-addressed await assumes the container is the
 * only name-addressed awaiter of the name. An await that carries a
 * `correlationId` binds by that id instead.
 */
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
 * run-wide. A delivery for the id pairs only with a park of the same name; one
 * that meets a park under another name is deduped and not queued, matching
 * `handleSignalReceived`.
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
 * How an `awaitSignal` gate left `awaiting-signal`: the delivered signal that
 * moved it, or its own timer, whichever came first. `undefined` when the log
 * shows nothing moved it.
 *
 * Replays the reducer's name FIFO for this gate alone, which is faithful only
 * because the caller checked {@link hasForeignSameNameAwaiter}. A `TimerFired`
 * for `selfTimerId` moves the gate as `handleTimerFired` does.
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

/** The timer id a timed gate armed, read from its `TimerSet`. */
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
 * Whether a step other than `selfStepId` ever awaited `signalName` by name.
 * Any such awaiter, even a completed one, leaves the log unable to say which
 * gate consumed which delivery, so the check reads `SignalAwaited` events
 * rather than current step phases.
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
 * The signal name a step is parked on. A resumed agent step needs it to
 * re-park: the name is minted at runtime and lives only in the log.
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
