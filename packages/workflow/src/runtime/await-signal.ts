// The awaitSignal primitive.

import type { AwaitSignalPrimitive } from "../definition/index";
import { reloadState } from "./commit-chain";
import { RuntimeResumeUnsupportedError } from "./errors";
import type { RunContext } from "./run-context";
import {
  gateTimerId,
  hasForeignSameNameAwaiter,
  reconstructGateOutcome,
  timerMovedGate,
} from "./signal-binding";
import { emitSkipClosure, outcomeBranchClosure } from "./branch";
import { emitStepCompleted, emitStepStarted } from "./step-commit";
import { parkOnSignalResult, type ParkResult } from "./signal-park";

export async function runAwaitSignal(
  run: RunContext,
  primitive: AwaitSignalPrimitive,
  abort: AbortSignal,
): Promise<unknown> {
  const { env, runId } = run;
  // Read the log once for resume idempotency. On a run re-driving the
  // durable log, the gate's `StepStarted`/`SignalAwaited`/`TimerSet` are
  // already committed; re-emitting any of them throws in the state
  // machine, so each marker below is emitted only when absent (mirroring
  // runLoop). A fresh gate has no state entry, so all three emit normally.
  let state = await reloadState(env, runId);
  const resumed = state.steps.has(primitive.id);

  // Short-circuit resume: an `awaitSignal` step found `in-flight` means a
  // mover already took it off `awaiting-signal` -- a `SignalReceived` (or a
  // pre-await queued signal consumed by `SignalAwaited`), or, for a timed gate,
  // a `TimerFired`. The step only lacks its `StepCompleted` (or, on timeout,
  // its routing/failure) -- the crash-after-move-before-StepCompleted window
  // (`isResumableReceivedAwaitSignalStep`). The reduced `StepState` records
  // neither which mover won nor the payload, so reconstruct both from the
  // durable log and complete without parking on `awaitNext`.
  if (resumed && state.steps.get(primitive.id)?.phase === "in-flight") {
    const log = await env.repoStore.read(runId);
    // The in-flight gate's payload survives only on the log; the replay below
    // binds it by signal name, which is faithful only while this gate is the
    // sole awaiter of the name. Another step awaiting the same name -- even a
    // sibling that already completed -- makes the binding ambiguous, so refuse
    // rather than risk recovering a wrong payload.
    if (hasForeignSameNameAwaiter(log, primitive.name, primitive.id)) {
      // A timeout has no payload to bind.
      if (timerMovedGate(log, runId, primitive.id)) {
        return completeAwaitSignalOutcome(
          run,
          primitive,
          { timedOut: true },
          abort,
        );
      }
      throw new RuntimeResumeUnsupportedError(
        primitive.id,
        "in-flight",
        `another awaitSignal gate for ${primitive.name} awaited the signal on a different step, so the consumed signal cannot be unambiguously bound to step ${primitive.id}`,
      );
    }
    // Reconstruct which mover took the gate off `awaiting-signal`: a delivered
    // signal (recovering its payload) or, for a timed gate, the gate's own
    // `TimerFired`. That timer is the gate's durable `TimerSet`; a no-timeout
    // gate has none to fold. Fail loud if the log shows nothing moved the gate.
    const selfTimerId =
      primitive.timeout !== undefined
        ? gateTimerId(log, primitive.id)
        : undefined;
    const outcome = reconstructGateOutcome(
      log,
      primitive.name,
      primitive.id,
      selfTimerId,
    );
    if (outcome === undefined) {
      throw new Error(
        `runAwaitSignal resume: step ${primitive.id} is in-flight but the log shows no mover (signal or timeout) for ${primitive.name}`,
      );
    }
    return completeAwaitSignalOutcome(run, primitive, outcome, abort);
  }

  if (!resumed) {
    await emitStepStarted(run, primitive.id, {
      name: primitive.name,
      ...(primitive.timeout !== undefined
        ? { timeout: primitive.timeout }
        : {}),
      ...(primitive.onTimeout !== undefined
        ? { onTimeout: primitive.onTimeout }
        : {}),
      ...(primitive.drainBehavior !== undefined
        ? { drainBehavior: primitive.drainBehavior }
        : {}),
    });
    state = await reloadState(env, runId);
  }
  // The SignalAwaited emit, timeout plumbing, flush, and awaitNext/resolve
  // block live in the shared `parkOnSignal` core. The two resume
  // idempotency pieces ABOVE this call -- the in-flight-received
  // short-circuit and the `StepStarted` emit -- stay here because
  // runAwaitSignal owns its gate's `StepStarted` (the step-suspend arm
  // emits its own via runStep) and recovers the crash-window payload by
  // binding it to an awaitSignal gate by name. The completion seam is
  // also owned here: an awaitSignal gate completes with the raw delivered
  // payload, whereas the step-suspend arm re-invokes and completes with a
  // reply.
  const result = await parkOnSignalResult(
    run,
    {
      stepId: primitive.id,
      signalName: primitive.name,
      ...(primitive.timeout !== undefined
        ? { timeout: primitive.timeout }
        : {}),
    },
    state,
    abort,
  );

  return completeAwaitSignalOutcome(run, primitive, result, abort);
}

/**
 * Settle an `awaitSignal` gate from its resolved {@link ParkResult}.
 */
async function completeAwaitSignalOutcome(
  run: RunContext,
  primitive: AwaitSignalPrimitive,
  result: ParkResult,
  abort: AbortSignal,
): Promise<unknown> {
  // No onTimeout: preserve the prior behavior -- a delivered signal completes
  // the gate with its payload; a fired timer fails the step.
  if (primitive.onTimeout === undefined) {
    if (result.timedOut) {
      throw new Error(
        `signal-await on ${primitive.name} timed out after ${String(primitive.timeout)}ms`,
      );
    }
    await emitStepCompleted(run, primitive.id, result.payload);
    return result.payload;
  }

  // onTimeout set: route conditionally via the gate mechanism (prune the
  // not-taken branch with skip-sentinels, complete the gate, let the taken
  // branch schedule off its `after`), exactly as `routeLoopOutcome` does for a
  // loop's onExhausted. A fired timer routes to the onTimeout target and prunes
  // the normal successors; a delivered signal takes the normal successors and
  // prunes the onTimeout branch. The gate completes either way -- a long-lived
  // section keeps working through a timed-out body gate instead of failing.
  const toSkip = outcomeBranchClosure(
    run.definition,
    primitive.id,
    primitive.onTimeout,
    result.timedOut,
  );
  const sentinel = {
    skipped: true,
    gateId: primitive.id,
    timedOut: result.timedOut,
  };
  await emitSkipClosure(run, toSkip, sentinel, abort);
  const output = result.timedOut ? { timedOut: true } : result.payload;
  await emitStepCompleted(run, primitive.id, output);
  return output;
}
