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

// Record failures the primitive did not settle. Host stops and failed
// flushes leave recovery to the next run over the durable log.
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
    // Only this run's failed flush. A nested run stamps the same
    // marker on its own append error, and that error rejects the
    // child. The parent still records this step's failure; rethrowing
    // the marker here would drop the buffered ChildCompleted and
    // leave the parent without a terminal event.
    if (isRunFlushFailure(env, runId, cause)) throw cause;
    const state = await reloadState(env, runId);
    const stepState = state.steps.get(primitive.id);
    if (!stepState) {
      // The step never reached `StepStarted`. If the run is being
      // cancelled (or already cancelled/terminal), the body's cleanup
      // path owns the terminal events; emitting synthetic step events
      // here would be rejected by the state machine because
      // `StepStarted` requires `running`. Surface the original cause
      // so the awaiter sees a coherent failure shape, but leave the
      // log untouched.
      if (state.phase === "cancelling" || isTerminalRunPhase(state.phase)) {
        throw cause;
      }
      // No StepStarted was committed (e.g., the input-materialization
      // selector threw before runStep emitted StepStarted). Emit a
      // synthetic StepStarted + StepFailed so the scheduler sees the
      // step as terminal and does not busy-loop on it. They land in one
      // batch: a durable StepStarted alone reads on resume as a crash
      // mid-invocation, which routes to an onFailure handler this
      // failure does not.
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
      // If the run is being cancelled, propagate cancellation
      // directly rather than landing StepFailed -- a step that was
      // mid-flight when cancellation reached it should end up
      // `cancelled`, not `failed`. The state machine documents this
      // ordering as "cancellation wins over failure" but only at
      // the run-level; the step-level guarantee lives here.
      if (state.phase === "cancelling") {
        await commitBuffered(env, runId, cancelPropagated(env, primitive.id));
      } else {
        const message = thrownMessage(cause);
        // action/childWorkflow route their permanent failure to an onFailure
        // handler HERE -- this arm commits their terminal StepFailed (unlike
        // `step`, which routes inside runStep and reaches this safety-net arm
        // only on an out-of-band rejection; it is NOT routed here, so gate on
        // the invocation kinds explicitly). This covers only a post-StepStarted
        // invocation failure; a structural pre-StepStarted throw lands in the
        // no-StepStarted arm above and fails hard by design. A cancelled child
        // or a unit this run stopped keeps a bare StepFailed, no routedTo:
        // routing it would fire the fallback handler on an intentional stop.
        const unit = definition.steps[primitive.id];
        const onFailure =
          unit !== undefined &&
          (unit.kind === "action" || unit.kind === "childWorkflow")
            ? unit.onFailure
            : undefined;
        const cancelledChild =
          cause instanceof ChildWorkflowFailedError &&
          cause.childTerminalStatus === "cancelled";
        // A SuccessTerminalizationError means the unit's WORK succeeded but
        // landing its terminal failed; it must NOT route (that would fire the
        // handler on a success) and NOT retry. It falls through to the bare
        // failure below, so the run fails loudly via the verdict rather than
        // inverting a success into a routed failure.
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
    // v1 runs the inner steps sequentially. A parallel fan-out would
    // need per-item commit serialization against the same run log
    // beyond what the existing commit chain offers, plus a parallelism
    // bound on the env. The spec does not commit to either semantic;
    // sequential keeps the event log readable and the runtime simple.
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
        // The outer map's retry policy applies as the fan-out-level
        // default when the inner step does not declare its own. The
        // inner step's policy already rides in via `...inner`; the
        // spread below only fills in from the map when the inner is
        // missing one.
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
  // Mark every step in the not-selected branch's transitive downstream
  // closure as skipped before the gate's own StepCompleted lands, so
  // the DAG scheduler treats them as resolved without ever invoking
  // their bodies. The selected branch's closure is left untouched and
  // proceeds through the normal schedule path. The skipped step's output
  // is a structured sentinel naming the gate and the not-selected branch
  // head, so a diamond-join reading both branches sees a well-defined
  // value and can branch on `skipped` without ambiguity against a
  // legitimate `null`.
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
