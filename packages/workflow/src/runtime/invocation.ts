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
 * Run an agent step (the agent path; `runAction` is the separate action
 * path).
 *
 * Agent-invoke durability barrier: the step's `StepStarted` is flushed
 * durably via `commitDurable` BEFORE `env.invokeStep` is called, not
 * left in the run-body buffer. The agent invocation is a
 * non-deterministic, potentially non-idempotent side effect that the
 * runtime cannot record exactly-once; flushing the marker first means a
 * crash mid-invocation leaves a durable `StepStarted` with no
 * `StepCompleted`, which the recovery path in `executeRunBody` settles
 * as a terminal failure rather than silently re-invoking the agent
 * (at-most-once). On a fresh single-step run this flush carries the
 * still-buffered `RunStarted` to durable storage together with the
 * `StepStarted` in one batch, so both are on disk before the agent
 * runs. `StepStarted` is emitted exactly once per step (the
 * `stepStartedEmitted` guard), so retry attempts re-enter without a
 * second flush.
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
  // StepStarted is committed exactly once per step -- the entry to
  // the first attempt. Subsequent attempts re-enter via the
  // AttemptScheduled + TimerFired pair, which moves the step from
  // awaiting-timer back to in-flight without a fresh StepStarted.
  // The state machine's handleStepStarted rejects a re-emit, so the
  // runtime mirrors the invariant here.
  let stepStartedEmitted = false;
  // The state change of the turn that last settled, until the event that
  // records the turn commits it.
  const stepState: PendingStepState = { delta: undefined };

  // Crash-resume re-entry. A run re-driving the durable log re-offers a
  // `step` left `awaiting-signal` (its `StepStarted` + `SignalAwaited` are
  // durable, no `StepCompleted`) via `isResumableAwaitingSignalStep`. The
  // agent already parked on a reactor gate before the crash; re-invoking
  // it with the original input here would build a fresh agent and start a
  // NEW turn, silently re-running the suspended work. Instead recover the
  // channel it parked on from the reduced state (the runtime-minted
  // `signalName(correlationId)` lives only on the durable `SignalAwaited`,
  // not in the definition), RE-PARK on it -- `parkOnSignal`'s guard skips
  // re-emitting `SignalAwaited` since the step is already
  // `awaiting-signal` -- and, once the signal arrives, seed the
  // suspend/resume bridge with the recovered `resume` so the first
  // `invokeStep` re-invokes the agent against the delivered decision.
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
    // Recover the park kind from the durable reduced state. The kind only
    // decides whether the step can resume: the checks below refuse an input
    // park and any other park that is not an approval. The awaiting-signal phase
    // guarantees `awaitingSignal` is set -- read it definitely and fail loud on
    // the invariant rather than papering over a missing field; `controlParkKindOf`
    // is the single point that maps its optional kind to a definite one.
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
    // Recover the attempt the step suspended on. The suspend committed its
    // pending-op + turns stamped with the invocation that parked, which
    // names this attempt; the resume re-invoke must carry that SAME attempt
    // so the restore continues the state as its own, `rehydrateGates` finds
    // the pending-op and the delivered decision correlates. A step
    // that suspended on its first attempt reduces `currentAttempt` to 1 (the
    // hardcoded default was correct only by coincidence there); a step that
    // RETRIED before suspending reduces to >=2, and leaving `attempt` at 1
    // would find state another invocation stamped, roll it back, rehydrate
    // no gate, and hang on a decision that correlates nothing. Recovering
    // it also continues the outer retry lineage from the suspended attempt:
    // a resumed step that later fails schedules attempt N+1, not attempt 2.
    attempt = entryStepState.currentAttempt;
    // The durable log already carries this step's StepStarted, so the
    // fresh-attempt emit below must be skipped: re-emitting throws.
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

    // Build per-step abort: timeout AND outer cancellation both abort. The
    // durable commit above is an await, so check the outer signal's level
    // before subscribing to its edge; an abort raised during that commit
    // would otherwise never reach the invoker, which would then work on
    // behalf of a run that is already cancelled.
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
      // Suspend/resume bridge. The first invocation drives a plain agent
      // send; if the reactor parks on a gate, `invokeStep` returns
      // `{ suspend: { correlationId } }` instead of an output. The step
      // then becomes a durable `awaiting-signal` step parked under the
      // reserved `signalName(correlationId)` channel via `parkOnSignal`
      // (which emits SignalAwaited + parks and returns the delivered
      // decision). When the decision arrives, the step is re-invoked with
      // `resume`, so the invoker re-dispatches the tool and drives the
      // reactor to a real reply -- that reply, not the raw signal payload,
      // is the step output. A resume that parks again re-parks, mirroring
      // runAwaitSignal's re-park.
      let output: unknown;
      let resume: { correlationId: string; decision: unknown } | undefined;
      // A crash-resume re-entry re-parks on the recovered channel FIRST,
      // before any `invokeStep`, so the agent is never re-sent the original
      // input. The delivered decision seeds `resume` so the bridge loop's
      // first `invokeStep` re-invokes the agent against it, exactly as a
      // same-process resume would. `resumeFromPark` is consumed once per
      // step; a resume that suspends AGAIN re-parks through the normal
      // `{ suspend }` arm below.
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
        // The reactor parked. A host stop does not end the step here: the
        // park commits the turn's state with its `SignalAwaited` and checks
        // the host stop only after that, so a drain keeps the approval.
        //
        // Park the step on the reserved signal channel
        // for this correlation. Unlike runAwaitSignal, the agent step
        // already emitted its own `StepStarted` on runStep entry, so the
        // reduced state passed to `parkOnSignal` reads the step as
        // `in-flight`, and its re-park guard emits a fresh `SignalAwaited`
        // rather than treating this as a re-park of an already-awaiting
        // gate.
        const parkState = await reloadState(env, runId);
        const decision = await parkOnSignal(
          run,
          {
            stepId: step.id,
            signalName: signalName(result.suspend.correlationId),
            // An invoker can only suspend as an approval, and the approval
            // arm carries a mandatory snapshot.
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
      // Wrap the success terminalization -- recording the output, pruning the
      // handler branch, and committing StepCompleted -- so a durable-store
      // failure here is distinguishable from an invocation failure in the
      // catch below. The step's work already succeeded, so it must not be
      // routed or retried; the catch lands a bare failure instead.
      try {
        const outputRef = (
          await env.blobs.recordOutput(step.id, attempt, output)
        ).ref;
        // A unit carrying onFailure routes on BOTH outcomes: on success the
        // handler branch must be pruned, or the scheduler would offer the
        // failure handler off its `after: [unit]` once the unit is terminal.
        // The prune lands in the same commit as the StepCompleted.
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
      // Cancellation wins over step-level failure: if the run is
      // cancelling, the catch landed because the step's abort fired,
      // and the audit log should record this as a step cancellation
      // rather than a runtime-attributed failure. CancelPropagated
      // moves the step to `cancelled` so the main loop sees it as
      // terminal and the post-loop cancellation branch settles the
      // run. A settled turn's state change lands with it: a cancel that
      // cancelled the step while its turn settled makes the step's own
      // terminal event fail, and the change has no other event left.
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
        // The step's work succeeded but landing its terminal failed, or the
        // invoker could not commit the outcome of a turn that ran. Do not
        // route and do not retry -- both would act on a step that already did
        // its work (a retry would re-invoke the agent, an at-most-once
        // violation). Land a bare failure so the run fails loudly via the
        // verdict; a resume re-drives under the at-most-once contract. The
        // handler branch is skipped by `skipUnroutedHandlerBranches` once this
        // failure lands, as for every failure that does not route.
        const failed: EventDraft<StepFailed> = {
          kind: "StepFailed",
          at: env.clock().toISOString(),
          stepId: step.id,
          attempt,
          error: { message },
          retriesExhausted: true,
        };
        // A cancel that lands after the read above wins, as it does for a
        // retry: its sweep can cancel the step first, which refuses the
        // StepFailed and would leave a settled turn's state change with no
        // event to land with.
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
      // Only a settled turn hands back a state change, and its failure is a
      // `StepOutcomeCommitError` or a failed terminalization, which the
      // branches above commit, or a failure of its park before the park's
      // `SignalAwaited` lands. A failed write of that commit already stops
      // every later commit of the run. Any other failure, such as a failed
      // read of the run, ends the step for good: a retry, a route or a plain
      // failure would drop the change of a turn that ran.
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
      // Publish the failed attempt with its retry. State readers include buffered
      // events, so separate commits could expose a terminal failure while this
      // runner is still scheduling the next attempt.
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
      // A cancel that lands first wins: the step is cancelled rather than
      // given an attempt the run never makes.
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
      // Wait for the scheduler to commit TimerFired before looping
      // into the next attempt. The step itself stays awaiting-timer
      // through the wait.
      await waitForTimer(run, timerId, fireAtDate, abort, step.id);
      throwIfHostStopped(env);
      // Drain observation point #2: retry-between-attempts in
      // runStep. If drain has fired and the step's behavior is
      // `"cancel"`, abort before launching the next attempt. The
      // outer `abort` was wired through `createStepAbort` to fire on
      // drain already; this guard is the explicit second site so a
      // drain that lands during the brief window between
      // waitForTimer settling and the next attempt's invokeStep call
      // does not stall behind a live invokeStep that the supervisor
      // is waiting on to wind down.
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
 * Execute a deterministic effect node -- the action invocation boundary.
 * Like `runStep`, the action's `StepStarted` is flushed durably via
 * `commitDurable` BEFORE `env.invokeAction` runs, not left in the run-body
 * buffer. An action handler can perform observable side effects the
 * runtime cannot record. Flushing the marker first means a crash
 * mid-invocation leaves a durable `StepStarted` with no `StepCompleted`,
 * which the recovery path in `executeRunBody` settles as a terminal
 * failure rather than re-invoking the handler (at-most-once). On a fresh
 * single-action run this flush carries the still-buffered `RunStarted` to
 * durable storage together with the `StepStarted` in one batch.
 *
 * No retry loop: an action is single-attempt, so a thrown effect lands
 * `StepFailed` through `runPrimitiveSafe` like every other non-step
 * runner. The barrier here is what makes the action non-re-invocable at
 * the runtime layer, not the per-effect ledger (see `EffectLedger`).
 *
 * Cancellation splits along the same line. The runtime owes that a handler
 * is never STARTED for a run already known to be cancelled, which the
 * invoker enforces by refusing a pre-aborted signal at entry. Stopping once
 * started is the author's half: the handler is handed the signal, and the
 * runtime cannot make a side effect already in flight transactional.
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

  // As in `runStep`: the durable commit above is an await, so check the outer
  // signal's level before subscribing to its edge, or an abort raised during
  // the commit never becomes observable to the handler at all.
  //
  // Observable is the whole of what this bridge promises. Whether a handler
  // stops once it can see the abort is the handler's own choice, and whether
  // the effect is started at all belongs to the invoker one layer down.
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
    // Wrap the success terminalization so a durable-store failure while
    // pruning the handler branch or committing StepCompleted is distinguishable
    // from an invocation failure in runPrimitiveSafe -- the action's work
    // already succeeded, so it must land a bare failure, not route or retry.
    try {
      // Mirror runStep's success terminal: a unit carrying onFailure prunes
      // its handler branch in the same commit as its StepCompleted.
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
