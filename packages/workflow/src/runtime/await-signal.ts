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
  let state = await reloadState(env, runId);
  const resumed = state.steps.has(primitive.id);

  // An in-flight gate crashed after a signal or its timer moved it and
  // before its completion. The state records neither which one won nor the
  // payload, so both are read back from the log.
  if (resumed && state.steps.get(primitive.id)?.phase === "in-flight") {
    const log = await env.repoStore.read(runId);
    // The payload is bound by signal name, which is only faithful while this
    // gate is the sole awaiter of the name, even counting completed steps.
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

  // A resumed gate already holds its `StepStarted`, and the state machine
  // refuses a second one.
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

/** Settle an `awaitSignal` gate from its resolved {@link ParkResult}. */
async function completeAwaitSignalOutcome(
  run: RunContext,
  primitive: AwaitSignalPrimitive,
  result: ParkResult,
  abort: AbortSignal,
): Promise<unknown> {
  // Without onTimeout a delivered signal completes the gate with its payload
  // and a fired timer fails the step.
  if (primitive.onTimeout === undefined) {
    if (result.timedOut) {
      throw new Error(
        `signal-await on ${primitive.name} timed out after ${String(primitive.timeout)}ms`,
      );
    }
    await emitStepCompleted(run, primitive.id, result.payload);
    return result.payload;
  }

  // With onTimeout the gate completes either way and prunes the branch not
  // taken, as `routeLoopOutcome` does for onExhausted, so a long-lived section
  // keeps working through a timed-out body gate.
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
