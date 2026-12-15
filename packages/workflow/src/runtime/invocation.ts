// The invocation primitives, an agent step and an action, which call a
// handler and record its outcome.

import type { StepPlace } from "@intx/types";
import { correlationIdFromSignalName, signalName } from "@intx/types/signals";

import type { ActionPrimitive, StepPrimitive } from "../definition/index";
import {
  evaluateInput,
  resolveStepInference,
  type SelectorContext,
} from "./selectors";
import {
  commit as commitDurable,
  commitBuffered,
  commitBufferedFrom,
  type EventDraft,
  isRepoWriteFailure,
  reloadState,
} from "./commit-chain";
import type { WorkflowRuntimeEnv } from "./env";
import { shouldAbortForDrain } from "./drain";
import { bridgeAbort, bridgeAborts } from "./abort-bridge";
import { beginWork } from "./activity";
import {
  rethrowIfHostStopped,
  StepOutcomeCommitError,
  SuccessTerminalizationError,
  throwIfHostStopped,
  thrownMessage,
} from "./errors";
import { controlParkKindOf, type StepFailed } from "../state-machine/index";
import type { RunContext } from "./run-context";
import { findAwaitedSignalNameForStep } from "./signal-binding";
import {
  buildFailureTerminal,
  cancelPropagated,
  commitFailure,
  commitInvocationCompleted,
  commitUnroutedFailure,
  commitWithStepState,
  type InvocationCompletion,
  type PendingStepState,
  recordStepStarted,
  retireOpenApproval,
  routedOutput,
} from "./step-commit";
import { waitForTimer } from "./timer";
import { parkOnSignal } from "./signal-park";

function createInvocationAbort(
  abort: AbortSignal,
  hostStop: AbortSignal | undefined,
): { signal: AbortSignal; dispose: () => void } {
  if (hostStop === undefined) {
    return { signal: abort, dispose: () => undefined };
  }
  const controller = new AbortController();
  const dispose = bridgeAborts([abort, hostStop], () => {
    controller.abort();
  });
  return { signal: controller.signal, dispose };
}

/**
 * Run an agent step, retrying per its policy.
 *
 * `StepStarted` is committed durably before the agent runs. A crash
 * mid-invocation then leaves a `StepStarted` with no `StepCompleted`, which
 * `settleCrashedInvocations` fails rather than re-invoking the agent
 * (at-most-once).
 */
export async function runStep(
  run: RunContext,
  step: StepPrimitive,
  place: StepPlace,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  completion: InvocationCompletion,
): Promise<unknown> {
  const { env, runId } = run;
  let attempt = 1;
  const maxAttempts = step.retry?.maxAttempts ?? 1;
  // A retry re-enters through AttemptScheduled and TimerFired, and the state
  // machine refuses a second StepStarted.
  let stepStartedEmitted = false;
  // The state change of the turn that last settled, until the event that
  // records the turn commits it.
  const stepState: PendingStepState = { delta: undefined };

  // A resumed step left `awaiting-signal` already parked on an approval.
  // Invoking it with its input would start a new turn and re-run the
  // suspended work, so it re-parks on the recovered channel and is invoked
  // with the delivered decision.
  const entryState = await reloadState(env, runId);
  const entryStepState = entryState.steps.get(step.id);
  let resumeFromPark: { signalName: string; correlationId: string } | undefined;
  if (entryStepState?.phase === "awaiting-signal") {
    const parkedSignalName = findAwaitedSignalNameForStep(entryState, step.id);
    if (parkedSignalName === undefined) {
      throw new Error(
        `runStep resume: step ${step.id} is awaiting-signal but no awaited signal name is in the reduced state`,
      );
    }
    const correlationId = correlationIdFromSignalName(parkedSignalName);
    if (correlationId === undefined) {
      throw new Error(
        `runStep resume: step ${step.id} is parked on ${parkedSignalName}, which is not a reserved control-plane signal name; an agent step suspends only on a signalName(correlationId) channel`,
      );
    }
    const awaited = entryStepState.awaitingSignal;
    if (awaited === undefined) {
      throw new Error(
        `runStep resume: step ${step.id} is awaiting-signal but has no awaitingSignal in the reduced state`,
      );
    }
    const parkKind = controlParkKindOf(awaited);
    // An agent step parks only on an approval, so no current step writes a
    // step-level input park. A run log that holds one cannot continue it as
    // one more turn, so the run fails and the operator must redeploy.
    if (parkKind === "input") {
      throw new Error(
        `runStep resume: step ${step.id} is parked on an input channel, which a step no longer uses; a step runs one turn per invocation, so redeploy the deployment with the step inside onTrigger`,
      );
    }
    if (parkKind !== "approval") {
      throw new Error(
        `runStep resume: step ${step.id} is parked as ${parkKind}; an agent step suspends only on an approval`,
      );
    }
    resumeFromPark = { signalName: parkedSignalName, correlationId };
    // The re-invoke must carry the attempt that suspended: its state is
    // stamped with that attempt, and any other would roll it back and never
    // correlate the decision. A later failure retries from that attempt.
    attempt = entryStepState.currentAttempt;
    stepStartedEmitted = true;
  }

  while (true) {
    // A selector that throws here leaves no StepStarted, and
    // runPrimitiveSafe settles the step with a synthetic pair.
    const input = evaluateInput(step.input, selectorCtx);
    const inference =
      step.inference !== undefined
        ? resolveStepInference(step.inference, selectorCtx)
        : undefined;
    if (!stepStartedEmitted) {
      await commitDurable(
        env,
        runId,
        await recordStepStarted(run, step.id, attempt, input),
      );
      stepStartedEmitted = true;
    }

    // The bridge checks the outer signal's level, so an abort raised during
    // the commit above still reaches the invoker.
    const stepAbort = new AbortController();
    const onOuter = () => {
      stepAbort.abort();
    };
    bridgeAbort(abort, onOuter);
    let timer: ReturnType<typeof setTimeout> | undefined;
    // The deadline lives only in this process, so a timed step counts as
    // working while it runs, even parked: stopping the process drops it.
    let endTimedWork: (() => void) | undefined;
    if (step.timeout !== undefined) {
      endTimedWork = beginWork();
      timer = setTimeout(() => {
        stepAbort.abort();
      }, step.timeout);
    }

    try {
      // An invocation that parks on a gate returns `suspend`. The step parks
      // on `signalName(correlationId)` and is re-invoked with the decision,
      // and the reply of that invocation, not the decision, is the output.
      let output: unknown;
      let resume: { correlationId: string; decision: unknown } | undefined;
      if (resumeFromPark !== undefined) {
        const parkState = await reloadState(env, runId);
        const decision = await parkOnSignal(
          run,
          {
            stepId: step.id,
            signalName: resumeFromPark.signalName,
          },
          parkState,
          stepAbort.signal,
        );
        resume = {
          correlationId: resumeFromPark.correlationId,
          decision,
        };
        resumeFromPark = undefined;
      }
      // The one place an absent `replyByMail` becomes `false`. The definition
      // keeps the field absent so that the hash of a definition without it
      // does not change.
      const replyByMail = step.replyByMail ?? false;
      while (true) {
        throwIfHostStopped(env);
        const invocationAbort = createInvocationAbort(
          stepAbort.signal,
          env.hostStop,
        );
        let result: Awaited<ReturnType<WorkflowRuntimeEnv["invokeStep"]>>;
        try {
          result = await env.invokeStep({
            agent: step.agent,
            input,
            ...(inference !== undefined ? { inference } : {}),
            replyByMail,
            authzContext: {
              stepId: step.id,
              attempt,
              runId,
            },
            place,
            signal: invocationAbort.signal,
            ...(resume !== undefined ? { resume } : {}),
          });
        } catch (cause) {
          if (cause instanceof StepOutcomeCommitError) {
            stepState.delta = cause.stepState;
          }
          throw cause;
        } finally {
          invocationAbort.dispose();
        }
        stepState.delta = result.stepState;
        if ("output" in result) {
          output = result.output;
          break;
        }
        // A host stop does not end the step here: the park commits the turn's
        // state with its `SignalAwaited` before it checks the host stop, so a
        // drain keeps the approval.
        const parkState = await reloadState(env, runId);
        const decision = await parkOnSignal(
          run,
          {
            stepId: step.id,
            signalName: signalName(result.suspend.correlationId),
            parkKind: result.suspend.kind,
            approvalSnapshot: result.suspend.approvalSnapshot,
            stepState,
          },
          parkState,
          stepAbort.signal,
        );
        resume = {
          correlationId: result.suspend.correlationId,
          decision,
        };
      }
      // The work already succeeded, so a failure to record it must not route
      // or retry. The catch below lands a bare failure for it.
      try {
        const outputRef = (
          await env.blobs.recordOutput(step.id, attempt, output)
        ).ref;
        await commitInvocationCompleted(
          run,
          step.id,
          step.onFailure,
          attempt,
          outputRef,
          completion,
          stepState,
        );
      } catch (termCause) {
        throw new SuccessTerminalizationError(termCause);
      }
      return output;
    } catch (cause) {
      // A settled turn's state change still lands, with the event that ends
      // the step, when the host stops: the turn ran, as for a step that
      // returned its output before the stop.
      if (stepState.delta === undefined) rethrowIfHostStopped(env, cause);
      const message = thrownMessage(cause);
      const exhausted = attempt >= maxAttempts;
      // A map item is never resumed in flight: its whole map fails instead.
      const routedOnResume =
        completion.mode === "durable" && step.onFailure !== undefined;
      let after = await reloadState(env, runId);
      // Cancellation wins over failure: the step's abort fired because the
      // run is cancelling. A settled turn's state change lands with the
      // CancelPropagated, as it has no other event left to land with.
      if (after.phase === "cancelling") {
        const propagated = cancelPropagated(env, step.id);
        if (stepState.delta === undefined) {
          await commitBuffered(env, runId, propagated);
        } else {
          await commitWithStepState(run, stepState, () => [propagated]);
        }
        rethrowIfHostStopped(env, cause);
        throw cause;
      }
      if (
        cause instanceof SuccessTerminalizationError ||
        cause instanceof StepOutcomeCommitError
      ) {
        // The turn ran, so neither route nor retry: a retry would re-invoke
        // the agent. A bare failure fails the run, and
        // `skipUnroutedHandlerBranches` skips the handler branch.
        const failed: EventDraft<StepFailed> = {
          kind: "StepFailed",
          at: env.clock().toISOString(),
          stepId: step.id,
          attempt,
          error: { message },
          retriesExhausted: true,
        };
        // A cancel that lands after the read above wins: its sweep may cancel
        // the step first and refuse the StepFailed.
        await commitFailure(
          run,
          (fresh) =>
            fresh.phase === "cancelling"
              ? [cancelPropagated(env, step.id)]
              : [...retireOpenApproval(env, fresh, step.id), failed],
          routedOnResume,
          stepState,
        );
        rethrowIfHostStopped(env, cause);
        throw cause;
      }
      rethrowIfHostStopped(env, cause);
      // A state change still pending here belongs to a turn whose park failed
      // before its `SignalAwaited` landed, or that hit another failure such as
      // a failed read. A retry, a route or a plain failure would drop it, so
      // the step ends for good. A failed write already stops the run's later
      // commits.
      if (stepState.delta !== undefined) {
        if (isRepoWriteFailure(cause)) throw cause;
        throw new Error(
          `runStep: step ${step.id} failed with the state change of a settled turn uncommitted: ${message}`,
          { cause },
        );
      }
      // A runner stopped by a drain or by an error leaving the run's loop
      // gets no next attempt, and its handler would run off a stop rather
      // than a failure, so its failure is final and does not route.
      const stopped = abort.aborted;
      if (exhausted && !stopped && step.onFailure !== undefined) {
        // Decide the route and record its skips together. If the handler
        // survives, it reads the same failure value here and on resume.
        after = await commitFailure(
          run,
          await buildFailureTerminal(
            run,
            step.id,
            step.onFailure,
            attempt,
            message,
          ),
          false,
        );
        if (after.steps.get(step.id)?.phase !== "routed") throw cause;
        return routedOutput(step.id, message);
      }
      const final = exhausted || stopped;
      const failed: EventDraft<StepFailed> = {
        kind: "StepFailed",
        at: env.clock().toISOString(),
        stepId: step.id,
        attempt,
        error: { message },
        retriesExhausted: final,
      };
      if (final) {
        await commitUnroutedFailure(run, failed, routedOnResume);
        throw cause;
      }
      // Commit the failed attempt with its retry: state readers see buffered
      // events, and a lone StepFailed would read as a terminal failure.
      const backoff = computeBackoff(step.retry, attempt);
      const timerId = env.newId("timer");
      const fireAtDate = new Date(env.clock().getTime() + backoff);
      const fireAt = fireAtDate.toISOString();
      const timerSet: EventDraft = {
        kind: "TimerSet",
        at: env.clock().toISOString(),
        timerId,
        fireAt,
        stepId: step.id,
      };
      const nextAttempt = attempt + 1;
      const scheduled: EventDraft = {
        kind: "AttemptScheduled",
        at: env.clock().toISOString(),
        stepId: step.id,
        nextAttempt,
        timerId,
        fireAt,
      };
      // A cancel that lands first cancels the step instead.
      const retrying = await commitBufferedFrom(env, runId, (fresh) =>
        fresh.phase === "cancelling"
          ? [cancelPropagated(env, step.id)]
          : [
              ...retireOpenApproval(env, fresh, step.id),
              failed,
              timerSet,
              scheduled,
            ],
      );
      if (retrying.phase === "cancelling") throw cause;
      await waitForTimer(run, timerId, fireAtDate, abort, step.id);
      throwIfHostStopped(env);
      // A drain that lands after the timer fired must not start an attempt.
      if (shouldAbortForDrain(env.drain, step.id)) {
        throw new Error("aborted: drain requested");
      }
      attempt = nextAttempt;
    } finally {
      abort.removeEventListener("abort", onOuter);
      if (timer !== undefined) clearTimeout(timer);
      endTimedWork?.();
    }
  }
}

/**
 * Run an action handler once. As in `runStep`, `StepStarted` is committed
 * durably first, so a crash mid-invocation fails the step rather than
 * re-invoking the handler (at-most-once). A thrown handler lands its
 * `StepFailed` through `runPrimitiveSafe`.
 *
 * The invoker refuses to start a handler for an already-aborted signal.
 * Stopping a handler that has started is the handler's own choice.
 */
export async function runAction(
  run: RunContext,
  primitive: ActionPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  canCoalesceRunCompleted: () => boolean,
): Promise<unknown> {
  const { env, runId } = run;
  const invokeAction = env.invokeAction;
  if (invokeAction === undefined) {
    throw new Error(
      `action ${primitive.id} requires an invokeAction on the env; this host does not support action primitives`,
    );
  }
  const input = evaluateInput(primitive.input, selectorCtx);
  await commitDurable(
    env,
    runId,
    await recordStepStarted(run, primitive.id, 1, input),
  );

  // The bridge checks the outer signal's level, so an abort raised during
  // the commit above still reaches the handler.
  const actionAbort = new AbortController();
  const detachAbort = bridgeAborts([abort, env.hostStop], () => {
    actionAbort.abort();
  });
  let timer: ReturnType<typeof setTimeout> | undefined;
  if (primitive.timeout !== undefined) {
    timer = setTimeout(() => {
      actionAbort.abort();
    }, primitive.timeout);
  }

  try {
    throwIfHostStopped(env);
    const result = await invokeAction({
      handler: primitive.handler,
      input,
      requires: primitive.effect?.requires ?? [],
      credentials: primitive.credentials ?? [],
      authzContext: { stepId: primitive.id, attempt: 1, runId },
      signal: actionAbort.signal,
    });
    // The work already succeeded, so a failure to record it must land a bare
    // failure in runPrimitiveSafe, not route.
    try {
      const { ref: outputRef } = await env.blobs.recordOutput(
        primitive.id,
        1,
        result.output,
      );
      await commitInvocationCompleted(
        run,
        primitive.id,
        primitive.onFailure,
        1,
        outputRef,
        { mode: "durable", canCoalesceRunCompleted },
      );
    } catch (termCause) {
      throw new SuccessTerminalizationError(termCause);
    }
    return result.output;
  } finally {
    detachAbort();
    if (timer !== undefined) clearTimeout(timer);
  }
}

function computeBackoff(
  retry: { initialBackoffMs: number; maxBackoffMs?: number } | undefined,
  attempt: number,
): number {
  if (!retry) return 0;
  const cap = retry.maxBackoffMs ?? Number.MAX_SAFE_INTEGER;
  return Math.min(retry.initialBackoffMs * 2 ** (attempt - 1), cap);
}
