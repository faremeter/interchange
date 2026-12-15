// Parking a step on a signal: its SignalAwaited, the wait for a delivery and
// the optional timeout.

import { correlationIdFromSignalName } from "@intx/types/signals";
import type {
  ApprovalSnapshot,
  ControlParkKind,
} from "@intx/types/tool-execution";

import {
  commitBuffered,
  type EventDraft,
  flushChain as flush,
  reloadState,
} from "./commit-chain";
import type { WorkflowPark } from "./env";
import { shouldAbortForDrain } from "./drain";
import { bridgeAbort, bridgeAborts } from "./abort-bridge";
import { createIdleWait, type IdleWait } from "./activity";
import { rethrowIfHostStopped, throwIfHostStopped } from "./errors";
import type { resumeFromLog } from "../state-machine/index";
import type { RunContext } from "./run-context";
import {
  findAwaitedSignalNameForStep,
  signalBoundToAwait,
} from "./signal-binding";
import { commitWithStepState, type PendingStepState } from "./step-commit";
import { findUnfiredTimerForStep } from "./timer";

/**
 * The signal in the log that answered `stepId`'s await on `signalName`, or
 * undefined while the step still awaits it.
 */
export async function findBoundSignalForAwait(
  run: RunContext,
  stepId: string,
  signalName: string,
): Promise<{ payload: unknown; signalId: string } | undefined> {
  const { env, runId } = run;
  const state = await reloadState(env, runId);
  throwIfHostStopped(env);
  if (findAwaitedSignalNameForStep(state, stepId) === signalName) {
    return undefined;
  }
  const log = await env.repoStore.read(runId);
  throwIfHostStopped(env);
  return signalBoundToAwait(runId, log, stepId, signalName);
}

/**
 * Wait for the signal that answers `stepId`'s await. The channel sees only
 * signals delivered after `awaitNext`, so one delivered since the caller read
 * the step as awaiting is taken from the log. `onWaiting` runs only when the
 * log has none, after the subscriber exists and before the wait blocks.
 * `race.waker` ends this wait too.
 */
export async function awaitSignalFor(
  run: RunContext,
  stepId: string,
  signalName: string,
  abort: AbortSignal,
  opts?: {
    correlationId?: string;
    onWaiting?: () => void;
    race?: { idle: IdleWait; waker: () => void };
  },
): Promise<{ payload: unknown; signalId: string; correlationId?: string }> {
  const { env } = run;
  throwIfHostStopped(env);
  const correlationId = opts?.correlationId;
  const idle = opts?.race?.idle ?? createIdleWait();
  const onSignal = idle.waker();
  const wakers =
    opts?.race === undefined ? [onSignal] : [onSignal, opts.race.waker];
  const wait = new AbortController();
  const detach = bridgeAborts([abort, env.hostStop], () => {
    wait.abort();
  });
  const waiting =
    correlationId === undefined
      ? env.signalChannel.awaitNext(signalName, onSignal, wait.signal)
      : env.signalChannel.awaitNext(
          signalName,
          onSignal,
          wait.signal,
          correlationId,
        );
  const waitSettled = waiting.then(
    () => undefined,
    () => undefined,
  );
  try {
    const bound = await findBoundSignalForAwait(run, stepId, signalName);
    if (bound !== undefined) {
      return correlationId === undefined ? bound : { ...bound, correlationId };
    }
    opts?.onWaiting?.();
    return await idle.wait(waiting, wakers);
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detach();
    wait.abort();
    await waitSettled;
  }
}

/**
 * How a park ended. Only a park with a `timeout` can end `timedOut`, and only
 * its caller knows whether that routes onward or fails the step.
 */
export type ParkResult =
  | { timedOut: false; payload: unknown }
  | { timedOut: true };

/** The error for an untimed park in a run nothing upstream can answer. */
export function unanswerableParkMessage(stepId: string, name: string): string {
  return (
    `step ${stepId} waits on ${name} with no timeout, but ` +
    `nothing outside this run can deliver it. This run has no upstream ` +
    `resolver, so an untimed wait cannot be answered. Give the gate a ` +
    `timeout, or run it where a parent relays the park`
  );
}

/**
 * The payload of a park that cannot time out. Control-plane parks (approval,
 * input, signal-relay) carry no `timeout`, so a timeout here is a wiring bug.
 */
function requireSignalPayload(result: ParkResult): unknown {
  if (result.timedOut) {
    throw new Error(
      "parkOnSignal: a control-plane park reported a timeout, but only a " +
        "timed awaitSignal gate sets a timeout",
    );
  }
  return result.payload;
}

/**
 * Park a started step on `opts.signalName` and return how the park ended.
 * The caller owns the step's `StepStarted`, its completion, and the resume of
 * a step that already received its signal. `state` is the reduced state the
 * caller decided to park on.
 */
export async function parkOnSignalResult(
  run: RunContext,
  opts: {
    stepId: string;
    signalName: string;
    timeout?: number;
    approvalSnapshot?: ApprovalSnapshot;
    /**
     * The control-plane park kind of a reserved-channel suspend. `"approval"`
     * requires a snapshot; `"input"` has none, and the run's owner, not the
     * hub, delivers its next input. Absent for an author `awaitSignal` gate
     * and on a re-park, which keeps the durable `SignalAwaited`.
     */
    parkKind?: ControlParkKind;
    /** An input the caller races with this park; its waker ends the wait too. */
    race?: { idle: IdleWait; waker: () => void };
    /**
     * The state change of the step turn that parked. The park's
     * `SignalAwaited` commits it in one durable commit, so it is only for a
     * fresh park with no timeout.
     */
    stepState?: PendingStepState;
  },
  state: ReturnType<typeof resumeFromLog>,
  abort: AbortSignal,
): Promise<ParkResult> {
  const { env, runId } = run;
  // An untimed park can only be answered from upstream. The flag alone
  // decides: a run that sets it false refuses even with a parent. Refuse
  // before anything durable is written, so no park is recorded that nobody
  // will answer. A timed gate's own timer resolves it.
  if (!env.hasUpstreamSignalResolver && opts.timeout === undefined) {
    // No event records the turn that parked, so its state change goes with
    // it. A retry continues from the state committed before that turn.
    if (opts.stepState !== undefined) opts.stepState.delta = undefined;
    throw new Error(unanswerableParkMessage(opts.stepId, opts.signalName));
  }
  // A fresh park notifies the host only after the flush below: a correlation
  // must be in the log before the hub hears of it, or a crash in between
  // strands a hub row the log cannot rebuild. A re-park writes no
  // `SignalAwaited` and does not notify again.
  let parkToNotify: WorkflowPark | undefined;
  let signalParkToNotify: string | undefined;
  const repark = state.steps.get(opts.stepId)?.phase === "awaiting-signal";
  // A turn's state change lands only with the `SignalAwaited` that records
  // its park. A re-park writes no `SignalAwaited`, and a timed park would
  // split it from its `TimerSet`.
  const withStepState = opts.stepState?.delta !== undefined;
  if (withStepState && (repark || opts.timeout !== undefined)) {
    throw new Error(
      `parkOnSignal: step ${opts.stepId} carries a turn's state change into a ${repark ? "re-park" : "timed park"}; only a fresh untimed park records one`,
    );
  }
  if (!repark) {
    const awaited: EventDraft = {
      kind: "SignalAwaited",
      at: env.clock().toISOString(),
      stepId: opts.stepId,
      signalName: opts.signalName,
      ...(opts.timeout !== undefined
        ? {
            timeoutAt: new Date(
              env.clock().getTime() + opts.timeout,
            ).toISOString(),
          }
        : {}),
      // Recovery reads the kind to tell an input park from an approval.
      ...(opts.parkKind !== undefined ? { parkKind: opts.parkKind } : {}),
    };
    state =
      opts.stepState?.delta === undefined
        ? await commitBuffered(env, runId, awaited)
        : await commitWithStepState(run, opts.stepState, () => [awaited]);
    // Only a reserved `signalName(correlationId)` channel carries a
    // correlation. An author gate's name yields none.
    const correlationId = correlationIdFromSignalName(opts.signalName);
    if (correlationId !== undefined) {
      if (opts.parkKind === "input") {
        // The supervisor, not the hub, delivers the next input, so the
        // notify only forwards the correlation upstream.
        parkToNotify = {
          runId,
          correlationId,
          parkKind: "input",
        };
      } else {
        // A reserved channel with no recorded kind is an approval too. The
        // hub co-write requires the snapshot, so a correlated suspend without
        // one (e.g. a director `caps.suspend`) fails here. The check runs
        // before the notify, so the hub never hears of the park, and the
        // step's failure moves it off `awaiting-signal`, which park recovery
        // reads.
        if (opts.approvalSnapshot === undefined) {
          throw new Error(
            `control-plane approval park for ${correlationId} carries no ` +
              `approval snapshot; a snapshot-less correlated suspend (e.g. a ` +
              `director caps.suspend) is not a supported approval`,
          );
        }
        parkToNotify = {
          runId,
          correlationId,
          parkKind: "approval",
          approvalSnapshot: opts.approvalSnapshot,
        };
      }
    } else {
      // An author gate. A suspendable-child body surfaces it so its
      // container can relay it.
      signalParkToNotify = opts.signalName;
    }
  }
  // A durable TimerSet lets a scheduler that re-arms timers from the log
  // keep this deadline across a crash.
  let timerId: string | undefined;
  let fireAtDate: Date | undefined;
  let subscribeFromSeq: number | undefined;
  if (opts.timeout !== undefined) {
    // A re-park re-adopts the step's unfired timer: a second TimerSet would
    // leave two scheduler entries racing. It comes from the read that found
    // the step awaiting; if it fired since, the subscription replays that.
    const existing = findUnfiredTimerForStep(state, opts.stepId);
    if (existing !== undefined) {
      timerId = existing.timerId;
      fireAtDate = new Date(existing.fireAt);
      subscribeFromSeq = state.lastSeq + 1;
    } else {
      timerId = env.newId("timer");
      fireAtDate = new Date(env.clock().getTime() + opts.timeout);
      const timerSet: EventDraft = {
        kind: "TimerSet",
        at: env.clock().toISOString(),
        timerId,
        fireAt: fireAtDate.toISOString(),
        stepId: opts.stepId,
      };
      const armed = await commitBuffered(env, runId, timerSet);
      subscribeFromSeq = armed.lastSeq + 1;
    }
  }

  // Flush before parking, so the scheduler arms the timer from a durable
  // TimerSet, a crash while parked leaves a log resume rebuilds the park
  // from, and the host hears only of a durable park. A park that carried a
  // turn's state change is durable already.
  if (!withStepState) await flush(env, runId);

  if (parkToNotify !== undefined) {
    env.onPark?.(parkToNotify);
  }
  if (signalParkToNotify !== undefined) {
    env.onSignalPark?.({
      runId,
      name: signalParkToNotify,
      ...(opts.timeout !== undefined ? { timeout: opts.timeout } : {}),
    });
  }

  // Only a step whose drain behavior is `"cancel"` aborts on drain. An
  // `awaitSignal` defaults to `"wait"` and sits through it.
  throwIfHostStopped(env);
  if (shouldAbortForDrain(env.drain, opts.stepId)) {
    throw new Error("aborted: drain requested");
  }
  const combinedAbort = new AbortController();
  const onOuterAbort = (): void => {
    combinedAbort.abort();
  };
  // The flush above awaited, so `abort` may have fired already; the bridge
  // checks the level. It aborts the wait rather than throwing, so
  // `awaitSignalFor` still reads the log and consumes a signal that arrived
  // before the park.
  const detachOuterAbort = bridgeAbort(abort, onOuterAbort);
  const onDrain = (): void => {
    if (shouldAbortForDrain(env.drain, opts.stepId)) {
      combinedAbort.abort();
    }
  };
  env.drain.signal.addEventListener("abort", onDrain, { once: true });
  let timerDispose: (() => void) | undefined;
  let timerFired = false;
  const timerWatchFailure: { cause?: unknown } = {};
  let timerWaitAbort: AbortController | undefined;
  let timerWatch: Promise<void> | undefined;
  const detachHostStop = bridgeAborts([env.hostStop], () => {
    combinedAbort.abort();
    timerWaitAbort?.abort();
  });
  if (
    opts.timeout !== undefined &&
    timerId !== undefined &&
    fireAtDate !== undefined &&
    subscribeFromSeq !== undefined
  ) {
    timerDispose = env.scheduler.scheduleIn(runId, timerId, fireAtDate);
    timerWaitAbort = new AbortController();
    const watchedTimerId = timerId;
    const watchedFromSeq = subscribeFromSeq;
    const watchAbort = timerWaitAbort;
    timerWatch = (async (): Promise<void> => {
      for await (const { event } of env.repoStore.subscribe(runId, {
        signal: watchAbort.signal,
        from: { seq: watchedFromSeq },
      })) {
        if (event.kind === "TimerFired" && event.timerId === watchedTimerId) {
          timerFired = true;
          combinedAbort.abort();
          return;
        }
      }
    })().catch((cause: unknown) => {
      // A gate that lost its watch would never see its timer fire.
      timerWatchFailure.cause = cause;
      combinedAbort.abort();
    });
  }
  try {
    // A host channel does not replay a signal that landed before the
    // subscription, so one already in the log is taken from there. A re-park
    // does not re-fire `onSignalPark`, so it notifies `onSignalAwaiter` once
    // the subscriber exists and the caller delivers on that.
    const received = await awaitSignalFor(
      run,
      opts.stepId,
      opts.signalName,
      combinedAbort.signal,
      {
        ...(repark
          ? {
              onWaiting: () => {
                env.onSignalAwaiter?.({ runId, name: opts.signalName });
              },
            }
          : {}),
        ...(opts.race !== undefined ? { race: opts.race } : {}),
      },
    );
    const signalReceived: EventDraft = {
      kind: "SignalReceived",
      at: env.clock().toISOString(),
      signalName: opts.signalName,
      signalId: received.signalId,
      payload: received.payload,
    };
    await commitBuffered(env, runId, signalReceived);
    return { timedOut: false, payload: received.payload };
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    // A fired timeout is the caller's routing decision, so it returns rather
    // than throws. The scheduler already committed the TimerFired.
    if (timerFired) {
      return { timedOut: true };
    }
    if ("cause" in timerWatchFailure) throw timerWatchFailure.cause;
    throw cause;
  } finally {
    detachOuterAbort();
    detachHostStop();
    env.drain.signal.removeEventListener("abort", onDrain);
    if (timerDispose !== undefined) timerDispose();
    if (timerWaitAbort !== undefined) timerWaitAbort.abort();
    if (timerWatch !== undefined) await timerWatch;
  }
}

/**
 * Park on a signal that cannot time out and return its payload. Only the
 * `awaitSignal` gate, which decides whether a timeout fails or routes, calls
 * `parkOnSignalResult` directly.
 */
export async function parkOnSignal(
  run: RunContext,
  opts: Parameters<typeof parkOnSignalResult>[1],
  state: ReturnType<typeof resumeFromLog>,
  abort: AbortSignal,
): Promise<unknown> {
  return requireSignalPayload(
    await parkOnSignalResult(run, opts, state, abort),
  );
}
