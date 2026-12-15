// Running one primitive of a run, and settling the failures it throws.

import {
  type EscalationPrimitive,
  type GatePrimitive,
  type MapPrimitive,
  onFailureOf,
  type Primitive,
  type StepPrimitive,
} from "../definition/index";
import { evaluate, type SelectorContext } from "./selectors";
import { isCrashedInvocationStep } from "./dag";
import {
  commitBuffered,
  commitBufferedFrom,
  type EventDraft,
  isRunFlushFailure,
  reloadState,
} from "./commit-chain";
import { beginWork } from "./activity";
import {
  ChildWorkflowFailedError,
  rethrowIfHostStopped,
  SuccessTerminalizationError,
  thrownMessage,
} from "./errors";
import { scopedStepId } from "./step-scope";
import { isTerminalRunPhase, type StepFailed } from "../state-machine/index";
import type { RunContext } from "./run-context";
import { collectBranchClosure, emitSkipClosure } from "./branch";
import {
  buildFailureTerminal,
  cancelPropagated,
  commitFailure,
  commitUnroutedFailure,
  emitStepCompleted,
  emitStepStarted,
  routedOutput,
} from "./step-commit";
import { runSleep } from "./timer";
import { runAwaitSignal } from "./await-signal";
import {
  flushParkedChildWorkflowFailure,
  runChildWorkflow,
} from "./child-workflow";
import { runLoop } from "./loop";
import { runOnTrigger } from "./on-trigger";
import { runAction, runStep } from "./invocation";

async function runPrimitive(
  run: RunContext,
  primitive: Primitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  canCoalesceRunCompleted: () => boolean,
): Promise<unknown> {
  switch (primitive.kind) {
    case "step":
      return runStep(
        run,
        primitive,
        { stepPath: [...run.lineage.stepPathPrefix, primitive.id] },
        selectorCtx,
        abort,
        { mode: "durable", canCoalesceRunCompleted },
      );
    case "action":
      return runAction(
        run,
        primitive,
        selectorCtx,
        abort,
        canCoalesceRunCompleted,
      );
    case "loop":
      return runLoop(run, primitive, selectorCtx, abort);
    case "onTrigger":
      return runOnTrigger(run, primitive, selectorCtx, abort);
    case "map":
      return runMap(run, primitive, selectorCtx, abort);
    case "gate":
      return runGate(run, primitive, selectorCtx, abort);
    case "awaitSignal":
      return runAwaitSignal(run, primitive, abort);
    case "sleep":
      return runSleep(run, primitive, abort);
    case "childWorkflow":
      return runChildWorkflow(run, primitive, selectorCtx, abort);
    case "escalation":
      return runEscalation(run, primitive, selectorCtx);
  }
}

/**
 * Run a primitive and record a failure it did not settle. A host stop or a
 * failed flush is left to recovery over the durable log.
 */
export async function runPrimitiveSafe(
  run: RunContext,
  primitive: Primitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  canCoalesceRunCompleted: () => boolean,
): Promise<unknown> {
  const { definition, env, runId } = run;
  try {
    return await runPrimitive(
      run,
      primitive,
      selectorCtx,
      abort,
      canCoalesceRunCompleted,
    );
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    // Only this run's failed flush. A child's carries the same marker, and
    // the parent must still record this step's failure and ChildCompleted.
    if (isRunFlushFailure(env, runId, cause)) throw cause;
    const state = await reloadState(env, runId);
    const stepState = state.steps.get(primitive.id);
    if (!stepState) {
      // The step never started. A cancelling or ended run settles it
      // itself, and the state machine refuses StepStarted there.
      if (state.phase === "cancelling" || isTerminalRunPhase(state.phase)) {
        throw cause;
      }
      // E.g. an input selector threw. A synthetic StepStarted and
      // StepFailed end the step so the scheduler does not spin on it. They
      // land in one batch: a durable StepStarted alone reads on resume as a
      // crash mid-invocation, which routes to a handler this failure does not.
      const message = thrownMessage(cause);
      const syntheticStarted: EventDraft = {
        kind: "StepStarted",
        at: env.clock().toISOString(),
        stepId: primitive.id,
        attempt: 1,
        input: { ref: "(error)" },
      };
      const syntheticFailed: EventDraft = {
        kind: "StepFailed",
        at: env.clock().toISOString(),
        stepId: primitive.id,
        attempt: 1,
        error: { message },
        retriesExhausted: true,
      };
      await commitBufferedFrom(env, runId, () => [
        syntheticStarted,
        syntheticFailed,
      ]);
      throw cause;
    }
    const stillRunning =
      stepState.phase === "in-flight" ||
      stepState.phase === "awaiting-signal" ||
      stepState.phase === "awaiting-timer";
    if (stillRunning) {
      // Cancellation wins over failure for a step the cancel reached.
      if (state.phase === "cancelling") {
        await commitBuffered(env, runId, cancelPropagated(env, primitive.id));
      } else {
        const message = thrownMessage(cause);
        // An action or childWorkflow routes its failure to its handler
        // here. A step routes inside runStep and reaches this arm only on an
        // out-of-band rejection, so it is not routed here. A cancelled child,
        // a unit this run stopped and a SuccessTerminalizationError keep a
        // bare StepFailed: a route would fire the handler on an intentional
        // stop or on work that succeeded.
        const unit = definition.steps[primitive.id];
        const onFailure =
          unit !== undefined &&
          (unit.kind === "action" || unit.kind === "childWorkflow")
            ? unit.onFailure
            : undefined;
        const cancelledChild =
          cause instanceof ChildWorkflowFailedError &&
          cause.childTerminalStatus === "cancelled";
        if (
          onFailure !== undefined &&
          !cancelledChild &&
          !abort.aborted &&
          !(cause instanceof SuccessTerminalizationError)
        ) {
          const failedState = await commitFailure(
            run,
            await buildFailureTerminal(
              run,
              primitive.id,
              onFailure,
              stepState.currentAttempt,
              message,
            ),
            false,
          );
          await flushParkedChildWorkflowFailure(run, primitive.kind);
          if (failedState.steps.get(primitive.id)?.phase !== "routed")
            throw cause;
          return routedOutput(primitive.id, message);
        }
        const failed: EventDraft<StepFailed> = {
          kind: "StepFailed",
          at: env.clock().toISOString(),
          stepId: primitive.id,
          attempt: stepState.currentAttempt,
          error: { message },
          retriesExhausted: true,
        };
        await commitUnroutedFailure(
          run,
          failed,
          isCrashedInvocationStep(definition, primitive.id, stepState.phase) &&
            onFailureOf(primitive) !== undefined,
        );
        await flushParkedChildWorkflowFailure(run, primitive.kind);
      }
    }
    throw cause;
  }
}

async function runMap(
  run: RunContext,
  primitive: MapPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const over = evaluate(primitive.over, selectorCtx);
  if (!Array.isArray(over)) {
    throw new Error(`map.over for ${primitive.id} did not resolve to an array`);
  }
  // Resume cannot continue a map in flight, so the map counts as working
  // while an item waits: stopping the process would fail its run.
  const endMapWork = beginWork();
  try {
    await emitStepStarted(run, primitive.id, over);
    // Items run one at a time. A parallel fan-out would need per-item
    // commit ordering on one run log and a parallelism bound on the env.
    const inner = primitive.step;
    const outputs: unknown[] = [];
    for (let i = 0; i < over.length; i += 1) {
      const item = over[i];
      const itemCtx: SelectorContext = {
        ...selectorCtx,
        trigger: { payload: item },
      };
      const scopedStep: StepPrimitive = {
        ...inner,
        id: scopedStepId(primitive.id, i),
        // The map's retry policy fills in for an inner step without one.
        ...(inner.retry === undefined && primitive.retry !== undefined
          ? { retry: primitive.retry }
          : {}),
      };
      // Resume cannot continue a map still in flight, so an item's completion
      // stays buffered when it carries no step state. One that does lands
      // durably, since its state change lands only with its event.
      const output = await runStep(
        run,
        scopedStep,
        {
          stepPath: [...run.lineage.stepPathPrefix, primitive.id],
          mapIndex: i,
        },
        itemCtx,
        abort,
        { mode: "buffered" },
      );
      outputs.push(output);
    }
    await emitStepCompleted(run, primitive.id, outputs);
    return outputs;
  } finally {
    endMapWork();
  }
}

async function runGate(
  run: RunContext,
  primitive: GatePrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const { definition } = run;
  const value = evaluate(primitive.when, selectorCtx);
  const selected = value ? primitive.then : primitive.else;
  const notSelected = value ? primitive.else : primitive.then;
  await emitStepStarted(run, primitive.id, {
    when: value,
    then: primitive.then,
    else: primitive.else,
  });
  // Skip the not-selected branch before the gate completes, so the scheduler
  // never runs it. A skipped step's output names the gate and branch, so a
  // join reading both branches can tell a skip from a real `null`.
  const toSkip = collectBranchClosure(definition, [notSelected], [selected]);
  const sentinel = { skipped: true, gateId: primitive.id, branch: notSelected };
  await emitSkipClosure(run, toSkip, sentinel, abort);
  const output = { branch: selected, value };
  await emitStepCompleted(run, primitive.id, output);
  return output;
}

async function runEscalation(
  run: RunContext,
  primitive: EscalationPrimitive,
  selectorCtx: SelectorContext,
): Promise<unknown> {
  const payload =
    primitive.data !== undefined ? evaluate(primitive.data, selectorCtx) : null;
  await emitStepStarted(run, primitive.id, {
    to: primitive.to,
    data: payload,
  });
  const output = { escalatedTo: primitive.to, payload };
  await emitStepCompleted(run, primitive.id, output);
  return output;
}
