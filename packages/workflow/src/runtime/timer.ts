// Durable timers: waiting for the TimerFired the scheduler commits, and the
// sleep primitive.

import type { SleepPrimitive } from "../definition/index";
import { resumeResidualOf } from "./dag";
import {
  commitBuffered,
  type EventDraft,
  flushChain as flush,
  reloadState,
} from "./commit-chain";
import type { WorkflowRuntimeEnv } from "./env";
import { shouldAbortForDrain } from "./drain";
import { bridgeAborts } from "./abort-bridge";
import { createIdleWait } from "./activity";
import { throwIfHostStopped, WorkflowHostStoppedError } from "./errors";
import type { RunState } from "../state-machine/index";
import type { RunContext } from "./run-context";
import { emitStepCompleted, emitStepStarted } from "./step-commit";

/**
 * Event-sourced timer wait.
 *
 * Tells the scheduler to commit `TimerFired{timerId}` at `fireAt`,
 * then subscribes to the run's log tail and resolves on the matching
 * `TimerFired`. The scheduler is the single writer of `TimerFired`
 * to the log; the runtime body never commits `TimerFired` itself.
 *
 * Disposing the scheduler entry on abort cancels the pending
 * `TimerFired` commit so a stale TimerFired does not land in the log
 * after the awaiter has already settled on a sibling event (e.g. an
 * `awaitSignal` step whose signal arrived before the timeout).
 *
 * The replay base is `state.lastSeq + 1`: the scheduler may commit
 * `TimerFired` before the subscriber's `for await` reaches the first
 * iteration, so the subscription must start from the seq immediately
 * after the caller's last-observed event rather than from `"head"`,
 * which would miss a TimerFired that landed during the
 * `await env.repoStore.subscribe(...)` setup.
 *
 * The wait is idle only where the resume guard continues the step from
 * the log. A step in retry backoff is not continued, so its wait counts as
 * work and a host waits it out before it stops the process.
 */
export async function waitForTimer(
  run: RunContext,
  timerId: string,
  fireAt: Date,
  abort: AbortSignal,
  stepId: string,
): Promise<void> {
  const { definition, env, runId } = run;
  // Segment boundary: the run parks here, tailing the durable log for
  // the scheduler-committed `TimerFired`. Flush the buffered segment
  // (the `TimerSet` -- and, on the retry path, the preceding
  // `StepFailed`/`AttemptScheduled`) to durable storage BEFORE
  // computing `subscribeFromSeq` and subscribing, so the scheduler can
  // tail the durable `TimerSet` and a crash-while-waiting leaves a
  // resumable pre-suspension log.
  await flush(env, runId);
  const settled = await reloadState(env, runId);
  const subscribeFromSeq = settled.lastSeq + 1;
  const ac = new AbortController();
  const idle = createIdleWait();
  const wake = idle.waker();
  const onOuterAbort = (): void => {
    wake();
    ac.abort();
  };
  throwIfHostStopped(env);
  if (abort.aborted) {
    throw new Error("aborted");
  }
  // Drain observation point #3: waitForTimer entry. If drain is
  // already aborted and the step's behavior is `"cancel"`, bail
  // immediately without arming the subscription.
  if (shouldAbortForDrain(env.drain, stepId)) {
    throw new Error("aborted: drain requested");
  }
  // The flush queues behind every commit already on the run's chain, so a
  // `TimerFired` the scheduler committed in the meantime is in `settled`
  // and before `subscribeFromSeq`. A restored child's scheduler fires a
  // due timer this way before its resumed run waits on it.
  if (!settled.pendingTimers.has(timerId)) return;
  const detachAbort = bridgeAborts([abort, env.hostStop], onOuterAbort);
  // Listen for drain transitions that land mid-wait. A drain that
  // fires after the subscription has armed must abort the local
  // controller so the `for await` ends cleanly.
  const onDrain = (): void => {
    if (shouldAbortForDrain(env.drain, stepId)) {
      wake();
      ac.abort();
    }
  };
  env.drain.signal.addEventListener("abort", onDrain, { once: true });
  const dispose = env.scheduler.scheduleIn(runId, timerId, fireAt);
  try {
    const waiting = (async () => {
      for await (const { event } of env.repoStore.subscribe(runId, {
        signal: ac.signal,
        from: { seq: subscribeFromSeq },
      })) {
        if (event.kind === "TimerFired" && event.timerId === timerId) {
          // The return closes the subscription, which ends this entry's
          // delivery.
          wake();
          return true;
        }
      }
      wake();
      return false;
    })();
    const fired =
      resumeResidualOf(definition, stepId, "awaiting-timer") === "continue"
        ? await idle.wait(waiting, [wake])
        : await waiting;
    if (fired) return;
    if (env.hostStop?.aborted) throw new WorkflowHostStoppedError();
    if (abort.aborted) throw new Error("aborted");
    if (shouldAbortForDrain(env.drain, stepId)) {
      throw new Error("aborted: drain requested");
    }
    // The subscription ended without a matching TimerFired and the
    // outer abort did not fire. The only ways to get here are an
    // explicit consumer-side `return()` (we are the consumer; this
    // does not happen) or the substrate closing the stream
    // unexpectedly. Either is a substrate-level invariant violation.
    throw new Error(
      `waitForTimer ${timerId} on run ${runId}: subscription ended without matching TimerFired`,
    );
  } finally {
    dispose();
    detachAbort();
    env.drain.signal.removeEventListener("abort", onDrain);
  }
}

/**
 * Find an unfired pending timer bound to `stepId` in the reduced state.
 * On a re-park resume of an awaiting-signal step with a timeout, its
 * original `TimerSet` is still pending (a fired timeout would have moved
 * the step to `in-flight`); re-arming re-adopts it rather than minting a
 * duplicate.
 */
export function findUnfiredTimerForStep(
  state: RunState,
  stepId: string,
): { timerId: string; fireAt: string } | undefined {
  for (const pending of state.pendingTimers.values()) {
    if (pending.stepId === stepId) {
      return { timerId: pending.timerId, fireAt: pending.fireAt };
    }
  }
  return undefined;
}

export async function runSleep(
  run: RunContext,
  primitive: SleepPrimitive,
  abort: AbortSignal,
): Promise<unknown> {
  const { env, runId } = run;
  // Read the log once for resume idempotency. A fresh sleep has no state
  // entry and mints its `StepStarted`/`TimerSet`; a re-driving run re-adopts
  // the durable timer instead (mirroring runAwaitSignal / parkOnSignalResult).
  const state = await reloadState(env, runId);
  const resumed = state.steps.has(primitive.id);

  // Short-circuit resume: a `sleep` found `in-flight` means its `TimerFired`
  // already landed and only its `StepCompleted` is missing -- the
  // crash-after-TimerFired-before-StepCompleted window. `TimerFired` is the
  // sole mover off `awaiting-timer` for a sleep (no signal, no payload), and
  // `StepStarted`+`TimerSet` flush together at `waitForTimer`, so a durable
  // in-flight sleep always carries a fired timer. Complete with `null`
  // without re-parking; no outcome to reconstruct from the log.
  if (resumed && state.steps.get(primitive.id)?.phase === "in-flight") {
    // handleTimerFired clears the fired timer from `pendingTimers`; a lingering
    // pending timer on an in-flight sleep would mean the reducer contract broke.
    if (findUnfiredTimerForStep(state, primitive.id) !== undefined) {
      throw new Error(
        `runSleep resume: step ${primitive.id} is in-flight but still has a pending timer; a fired sleep timer must be cleared from pendingTimers`,
      );
    }
    await emitStepCompleted(run, primitive.id, null);
    return null;
  }

  let timerId: string;
  let fireAtDate: Date;
  if (resumed) {
    // Re-park resume (phase `awaiting-timer`): the durable log already carries
    // this sleep's unfired `TimerSet` in `pendingTimers` (a fired timer would
    // have moved the step to `in-flight`, handled above). Re-adopt it rather
    // than minting a second one: a duplicate `TimerSet` would double-count the
    // deadline and leave two scheduler entries racing to fire, and re-minting
    // from a recomputed delay would restart the clock and discard the sleep
    // already elapsed before the crash.
    const existing = findUnfiredTimerForStep(state, primitive.id);
    if (existing === undefined) {
      throw new Error(
        `runSleep resume: step ${primitive.id} is awaiting-timer but has no pending timer to re-adopt`,
      );
    }
    timerId = existing.timerId;
    fireAtDate = new Date(existing.fireAt);
  } else {
    const delay =
      primitive.duration ?? computeDelayToUntil(primitive.until, env);
    await emitStepStarted(run, primitive.id, {
      ...(primitive.duration !== undefined
        ? { duration: primitive.duration }
        : {}),
      ...(primitive.until !== undefined ? { until: primitive.until } : {}),
      ...(primitive.drainBehavior !== undefined
        ? { drainBehavior: primitive.drainBehavior }
        : {}),
    });
    timerId = env.newId("timer");
    fireAtDate = new Date(env.clock().getTime() + delay);
    const timerSet: EventDraft = {
      kind: "TimerSet",
      at: env.clock().toISOString(),
      timerId,
      fireAt: fireAtDate.toISOString(),
      stepId: primitive.id,
    };
    await commitBuffered(env, runId, timerSet);
  }
  await waitForTimer(run, timerId, fireAtDate, abort, primitive.id);
  await emitStepCompleted(run, primitive.id, null);
  return null;
}

function computeDelayToUntil(
  until: string | undefined,
  env: WorkflowRuntimeEnv,
): number {
  if (until === undefined) {
    throw new Error("sleep requires either `duration` or `until`");
  }
  const fireAt = new Date(until).getTime();
  const now = env.clock().getTime();
  return Math.max(0, fireAt - now);
}
