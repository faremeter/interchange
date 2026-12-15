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
 * Wait on the signal channel for the signal answering `stepId`'s await. The
 * channel only sees signals delivered after `awaitNext` is called, but the
 * caller read the step as awaiting before that; a signal delivered in between
 * is already in the log, so it is taken from there. `onWaiting` runs only
 * when the log has no such signal, after the subscriber exists and before
 * the wait blocks. `race` is an input the caller races with this signal;
 * its waker ends this wait too.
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
 * Signal-park core, shared by `runAwaitSignal` and the step-suspend arm
 * in `runStep`. Given a step already marked started, it emits the
 * `SignalAwaited` marker (unless the step is already `awaiting-signal` on
 * a re-park resume), arms the optional timeout timer, flushes the
 * segment, parks on the signal channel via `awaitNext`, and on a received
 * signal commits `SignalReceived` and returns the payload WITHOUT
 * completing the step.
 *
 * The completion seam stays with the caller: `runAwaitSignal` completes
 * the gate with the raw payload, whereas the `runStep` step-suspend arm
 * re-invokes the agent against the payload and completes with the reply.
 *
 * The seam: this helper owns only the park/flush/awaitNext/resolve block.
 * The two pieces of resume idempotency that sit ABOVE it stay with the
 * caller, because the `step`-origin caller diverges there:
 *
 *   - The in-flight-with-logged-`SignalReceived` short-circuit (the
 *     crash-after-signal-before-`StepCompleted` window) recovers a payload
 *     bound to an `awaitSignal` gate by signal name, which is not how a
 *     step-suspend caller would recover.
 *   - The `StepStarted` emit is owned by the caller: `runAwaitSignal` owns
 *     its gate's `StepStarted`, whereas an agent step emits its own via
 *     the normal `runStep` entry.
 *
 * `state` is the reduced state as of the `SignalAwaited` decision point;
 * the caller has already emitted `StepStarted` (and reloaded) when
 * starting fresh. The re-park guard here reads `state` to skip re-emitting
 * `SignalAwaited` when the step is already `awaiting-signal`.
 *
 * Returns a discriminated result rather than throwing on timeout: a park with
 * a `timeout` may resolve either with the delivered signal (`timedOut: false`)
 * or because its timer fired (`timedOut: true`), and only the caller knows
 * whether a fired timer routes onward (`awaitSignal.onTimeout`) or fails the
 * step. A park with no `timeout` never yields `timedOut: true`.
 */
export type ParkResult =
  | { timedOut: false; payload: unknown }
  | { timedOut: true };

/**
 * Unwrap a park that the caller KNOWS cannot time out (every control-plane
 * park -- approval, input, signal-relay -- carries no `timeout`). A timeout
 * here is a wiring bug, so surface it loudly rather than mis-route a control
 * decision.
 */
export function unanswerableParkMessage(stepId: string, name: string): string {
  return (
    `step ${stepId} waits on ${name} with no timeout, but ` +
    `nothing outside this run can deliver it. This run has no upstream ` +
    `resolver, so an untimed wait cannot be answered. Give the gate a ` +
    `timeout, or run it where a parent relays the park`
  );
}

function requireSignalPayload(result: ParkResult): unknown {
  if (result.timedOut) {
    throw new Error(
      "parkOnSignal: a control-plane park reported a timeout, but only a " +
        "timed awaitSignal gate sets a timeout",
    );
  }
  return result.payload;
}

export async function parkOnSignalResult(
  run: RunContext,
  opts: {
    stepId: string;
    signalName: string;
    timeout?: number;
    approvalSnapshot?: ApprovalSnapshot;
    /**
     * The control-plane park kind for a reserved-channel suspend. `"approval"`
     * requires a snapshot and notifies the host; `"input"` is snapshot-less
     * and does not notify (the run's owner delivers the next input on this
     * channel). Absent for a plain `awaitSignal` gate on an author-chosen name
     * (not a control-plane suspension) and on a re-park resume, which re-adopts
     * the durable `SignalAwaited` without re-deriving the kind.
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
  // An untimed park waits for a signal from outside this run, so it can only
  // be answered where something upstream can deliver one. This env has no
  // upstream resolver, so the wait would never end. The flag is the sole
  // reason: a child whose parent relays sets it true, and a run that sets it
  // false refuses here whether or not a parent exists.
  //
  // Refuse before anything durable is written, so the run fails at the step
  // that asked for the impossible and no suspension is recorded for a
  // correlation nobody will hear about. A timed gate is exempt -- its own
  // timer resolves it in process, needing nothing upstream.
  if (!env.hasUpstreamSignalResolver && opts.timeout === undefined) {
    // No event records the turn that parked, so its state change goes with
    // it. A retry continues from the state committed before that turn.
    if (opts.stepState !== undefined) opts.stepState.delta = undefined;
    throw new Error(unanswerableParkMessage(opts.stepId, opts.signalName));
  }
  // Re-emit `SignalAwaited` only when the gate is not already awaiting it.
  // On a re-park resume the gate is already `awaiting-signal` (StepStarted
  // + SignalAwaited durable), so this is skipped and the tail re-parks on
  // the signal channel for a signal that has not yet arrived.
  //
  // A fresh control-plane suspension also notifies the host so the hub can
  // co-write the approval/correlation rows, but that notify is DEFERRED to
  // after the durable flush below (see the `env.onPark` call past the
  // flush). The correlationId must be recorded in the workflow log (this
  // `SignalAwaited` event) before it is transmitted to the hub: a crash
  // between the notify and the flush would otherwise strand a hub row for a
  // correlation the log cannot reconstruct on resume. Capturing the park
  // here but transmitting after the flush keeps identity durable-before-
  // transmit. The park is captured only on the fresh-emit branch, so a
  // re-park resume (which skips the SignalAwaited re-emit) does not
  // re-notify on every scheduler pass; the initial park notifies exactly
  // once, and the host's idempotent register absorbs the re-emit driven
  // from durable state on a later re-establishment.
  let parkToNotify: WorkflowPark | undefined;
  // Author `awaitSignal` gate (non-reserved name) captured on the fresh park
  // so the suspendable-child seam's `onSignalPark` sink fires after the flush,
  // mirroring the `parkToNotify` deferral below. Set only on the author branch.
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
      // Record the park kind so recovery can distinguish an input park from an
      // approval one after a crash/reconnect (see parked-correlations).
      ...(opts.parkKind !== undefined ? { parkKind: opts.parkKind } : {}),
    };
    state =
      opts.stepState?.delta === undefined
        ? await commitBuffered(env, runId, awaited)
        : await commitWithStepState(run, opts.stepState, () => [awaited]);
    // Only a park on a reserved `signalName(correlationId)` channel (the
    // agent-step suspend arm) carries a correlation the resolver routes a
    // decision back on; a plain `awaitSignal` gate parked on an
    // author-chosen name is not a control-plane suspension, so
    // `correlationIdFromSignalName` returns `undefined` and no notify fires.
    const correlationId = correlationIdFromSignalName(opts.signalName);
    if (correlationId !== undefined) {
      if (opts.parkKind === "input") {
        // An input park carries no snapshot and does NOT notify the hub.
        // The supervisor (not the hub) owns the next input delivery, so
        // the child forwards the correlationId upstream so the supervisor
        // can cache it for signal delivery.
        parkToNotify = {
          runId,
          correlationId,
          parkKind: "input",
        };
      } else {
        // A reserved control-plane channel is an APPROVAL park (a legacy
        // reserved-channel park with no recorded kind is an approval by
        // construction and falls here too).
        //
        // An approval park REQUIRES its snapshot (the sidecar->hub co-write
        // treats it as mandatory). This is the layer that owns the park, so it
        // is where the invariant is enforced: a correlated suspend that carries
        // no snapshot -- e.g. a director `caps.suspend` -- fails loud here rather
        // than mislabelling a snapshot-less park and crashing the co-write three
        // hops downstream. The check runs after the commit, so the
        // `SignalAwaited` can reach the log: a buffered one lands with the
        // step's failure, and one that carries a turn's state change is
        // already durable. It runs before the notify, so the hub never hears
        // of the park, and the step's failure moves the step off
        // `awaiting-signal`, the phase that park recovery reads.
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
      // A plain author `awaitSignal` gate. Not a control-plane suspension the
      // hub registers, but a suspendable-child body surfaces it up so the
      // section proxies + relays it; capture it to fire after the flush.
      signalParkToNotify = opts.signalName;
    }
  }
  // The per-step timeout commits TimerSet before asking the scheduler
  // to fire, so the pairing with the scheduler-committed `TimerFired`
  // is explicit in the log. Without TimerSet, a production scheduler
  // that reads logs at startup to re-arm unfired timers cannot see
  // signal-await timeouts -- the deadline would be silently lost
  // across a crash. The scheduler is the single writer of TimerFired
  // to the log; the runtime body only commits TimerSet here and then
  // tails the log for TimerFired via `repoStore.subscribe`.
  let timerId: string | undefined;
  let fireAtDate: Date | undefined;
  let subscribeFromSeq: number | undefined;
  if (opts.timeout !== undefined) {
    // On a re-park resume the durable log already carries this step's
    // TimerSet with its original id in `pendingTimers` (unfired -- a fired
    // timeout would have moved the step to `in-flight` and been refused).
    // Re-adopt that timer rather than minting a second one: a duplicate
    // TimerSet would double-count the deadline and leave two scheduler
    // entries racing to fire. It comes from the read that found the step
    // awaiting: a later read can show it fired, which the subscription below
    // replays.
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

  // Segment boundary: the run is about to park on the signal channel
  // (and, when a timeout is set, tail the durable log for the
  // scheduler-committed `TimerFired`). Flush the buffered
  // `SignalAwaited` (+ `TimerSet`) to durable storage BEFORE parking so
  // (a) the scheduler can tail the durable `TimerSet` and arm the
  // timeout, (b) a crash-while-suspended leaves a complete
  // pre-suspension log that resume reconstructs the awaiting-signal
  // state from, and (c) the control-plane suspension is durable in
  // the log before the host is notified below, so the hub is
  // never told about a correlation the log cannot reconstruct on resume.
  // `subscribeFromSeq` above is past the flushed markers on a fresh park. On a
  // re-park it comes from the read that found the step awaiting, so the
  // timer-watch subscription replays whatever landed since. A park that
  // carried a turn's state change committed it durably with its
  // `SignalAwaited` above.
  if (!withStepState) await flush(env, runId);

  // Notify the host of the fresh control-plane suspension only now that it
  // is durable in the log. Transmitting the correlationId after the flush
  // is the invariant that closes the crash-across-park boundary: a crash
  // before this point leaves no hub row (the notify never fired) and the
  // log has no `SignalAwaited`, so resume finds the step in flight and
  // settles it `crash-mid-invocation` with nothing on the hub to retract; a
  // crash after it leaves both the durable `SignalAwaited` and (possibly)
  // the hub row, which the re-emit driven from durable state reconciles
  // idempotently.
  if (parkToNotify !== undefined) {
    env.onPark?.(parkToNotify);
  }
  // The author-signal sibling notify: a suspendable-child body's `awaitSignal`
  // gate is surfaced up so the section can proxy it. Fired after the flush like
  // `onPark` so the `SignalAwaited` is durable before the section observes it.
  if (signalParkToNotify !== undefined) {
    env.onSignalPark?.({
      runId,
      name: signalParkToNotify,
      ...(opts.timeout !== undefined ? { timeout: opts.timeout } : {}),
    });
  }

  // Drain observation point #4: signal-park entry. If drain has
  // fired and the step's behavior is `"cancel"` (an awaitSignal whose
  // author explicitly opted in to cancel-on-drain), abort
  // immediately. `awaitSignal` defaults to `"wait"` so the typical
  // human-in-the-loop pause sits through drain untouched -- the
  // supervisor's drainTimeout accumulator pauses while this step is
  // the in-flight work.
  throwIfHostStopped(env);
  if (shouldAbortForDrain(env.drain, opts.stepId)) {
    throw new Error("aborted: drain requested");
  }
  const combinedAbort = new AbortController();
  const onOuterAbort = (): void => {
    combinedAbort.abort();
  };
  // The durable flush above is an await, so the outer signal may already have
  // aborted by the time this bridge is built. An abort is an edge, not a
  // level: a listener attached after the fact never fires, and the park below
  // would then wait on a signal nothing will send.
  //
  // Abort the combined controller rather than throwing, which is what
  // `waitForTimer` does from the same position. `awaitNext` consults its
  // pre-delivery queue before the abort signal, so a signal that arrived
  // before the park is still consumed as durable progress; throwing would
  // discard it.
  const detachOuterAbort = bridgeAbort(abort, onOuterAbort);
  // Listen for drain transitions that land mid-await.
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
    // `awaitNext` registers its subscriber before this returns. A host
    // channel tails from head and does not replay a blob that landed
    // earlier. A signal already in the log is taken from there. Otherwise
    // a re-park notifies `onSignalAwaiter` and then waits: the re-park does
    // not re-fire `onSignalPark`, so the caller delivers on that
    // notification while the wait is outstanding. A fresh park omits the
    // notify; its delivery arrives later, once this subscription exists.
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
    // Distinguish timeout from outer cancellation: the safe-runner's
    // catch treats `cancelling` phase specially, but a timeout that
    // fires while the run is still `running` is not a failure here -- it
    // is a routing decision the caller owns (route onward via onTimeout,
    // or fail the step). Return the discriminated timeout rather than
    // throwing. The scheduler has already committed TimerFired by the time
    // the watch loop set `timerFired = true`; the runtime body MUST NOT
    // commit a second TimerFired here -- single-writer is the invariant.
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
 * Park on a signal that CANNOT time out and return the delivered payload
 * directly. Every control-plane park (approval, input, signal-relay) carries no
 * `timeout`, so it never yields the discriminated timeout; a timeout here is a
 * wiring bug that {@link requireSignalPayload} surfaces loudly. Only the
 * `awaitSignal` gate, which owns the fail-vs-route decision, calls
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
