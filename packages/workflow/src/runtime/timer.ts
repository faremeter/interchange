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
 * Ask the scheduler to commit `TimerFired` at `fireAt` and resolve when it
 * lands in the log. The scheduler is the only writer of `TimerFired`.
 *
 * The subscription starts after the last seq read, not at `"head"`, so a
 * `TimerFired` committed during the subscribe setup is still seen. Leaving
 * disposes the scheduler entry, so a stale `TimerFired` cannot land after
 * the caller settled on something else, such as a gate's signal.
 *
 * The wait is idle only where the resume guard continues the step from the
 * log. A step in retry backoff is not continued, so its wait counts as work
 * and a host waits it out before it stops the process.
 */
export async function waitForTimer(
  run: RunContext,
  timerId: string,
  fireAt: Date,
  abort: AbortSignal,
  stepId: string,
): Promise<void> {
  const { definition, env, runId } = run;
  // Flush the buffered `TimerSet` (and a retry's `StepFailed` and
  // `AttemptScheduled`) first: the scheduler tails the durable `TimerSet`,
  // and a crash while waiting must leave a resumable log.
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
  if (shouldAbortForDrain(env.drain, stepId)) {
    throw new Error("aborted: drain requested");
  }
  // The flush queues behind every commit already on the run's chain, so a
  // `TimerFired` the scheduler committed in the meantime is in `settled`
  // and before `subscribeFromSeq`. A restored child's scheduler fires a
  // due timer this way before its resumed run waits on it.
  if (!settled.pendingTimers.has(timerId)) return;
  const detachAbort = bridgeAborts([abort, env.hostStop], onOuterAbort);
  // A drain that lands mid-wait ends the subscription.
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
    // Nothing aborted the subscription, so the store closed it unexpectedly.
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
 * The unfired timer bound to `stepId`, if any. A re-parked step re-adopts
 * it rather than minting a duplicate.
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
  const state = await reloadState(env, runId);
  const resumed = state.steps.has(primitive.id);

  // Only `TimerFired` moves a sleep off `awaiting-timer`, so an in-flight
  // sleep crashed after its timer fired and before its `StepCompleted`. That
  // holds only while its `StepStarted` never lands without its `TimerSet`.
  if (resumed && state.steps.get(primitive.id)?.phase === "in-flight") {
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
    // Re-adopt the durable timer. A new one would restart the clock and
    // leave two scheduler entries racing to fire.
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
