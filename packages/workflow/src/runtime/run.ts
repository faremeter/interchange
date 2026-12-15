// Keep host-specific behavior in the environment so runLocal and the
// workflow child exercise the same execution and recovery code.

import type { StepPlace } from "@intx/types";
import { correlationIdFromSignalName, signalName } from "@intx/types/signals";

import {
  type ActionPrimitive,
  type BodyFailurePolicy,
  type ChildWorkflowPrimitive,
  type EscalationPrimitive,
  type GatePrimitive,
  hashDefinition,
  type LoopPrimitive,
  type MapPrimitive,
  onFailureOf,
  type OnTriggerPrimitive,
  type Primitive,
  RUN_ID_PATTERN,
  type StepPrimitive,
  type WorkflowDefinition,
} from "../definition/index";
import {
  evaluate,
  evaluateInput,
  resolveStepInference,
  type SelectorContext,
} from "./selectors";
import {
  hasFailedStep,
  isCrashedInvocationStep,
  isRunDone,
  nextSchedulable,
  resumeResidualOf,
} from "./dag";
import {
  commit as commitDurable,
  commitBuffered,
  commitBufferedFrom,
  commitFrom as commitDurableFrom,
  dropChain,
  type EventDraft,
  flushChain as flush,
  flushFailureCause,
  isRepoWriteFailure,
  isRunFlushFailure,
  markRepoWriteFailure,
  onRunFlushFailure,
  reloadState,
  whenRunDurable,
} from "./commit-chain";
import type {
  RunResult,
  RuntimeWorkflowRun,
  SuspendableChildHandle,
  WorkflowRuntimeEnv,
} from "./env";
import { type DrainController, shouldAbortForDrain } from "./drain";
import { bridgeAbort, bridgeAborts } from "./abort-bridge";
import { beginWork, waitIdle } from "./activity";
import {
  assertSpawnDepthWithinLimit,
  resolveMaxChildSpawnDepth,
} from "./child-depth";
import {
  ChildWorkflowFailedError,
  EphemeralResumeSeedError,
  isHostStopped,
  rethrowIfHostStopped,
  RuntimeResumeUnsupportedError,
  StepOutcomeCommitError,
  SuccessTerminalizationError,
  throwIfHostStopped,
  thrownMessage,
  WorkflowHostStoppedError,
} from "./errors";
import { loopBodyRunId, scopedStepId, sectionBodyRunId } from "./step-scope";
import { inlineBodyRef } from "../inline-body-ref";
import {
  type ConsumedMailIdentity,
  controlParkKindOf,
  isTerminalRunPhase,
  isTerminalStepPhase,
  resumeFromLog,
  type RunStarted,
  type RunState,
  type StepFailed,
  type TerminalRunPhase,
  TransitionError,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import {
  assertBodyInFlight,
  type ChildRelay,
  childSpawnSeq,
  inputParkOf,
  loadPlannedRelays,
  planBodyRelays,
  planChildRelays,
  type PlannedChildRelay,
} from "./child-relay-plan";
import { findAwaitedSignalNameForStep } from "./signal-binding";
import {
  canRouteTo,
  collectBranchClosure,
  emitSkipClosure,
  outcomeBranchClosure,
  pruneAroundRoute,
  skipUnroutedHandlerBranches,
} from "./branch";
import {
  buildFailureTerminal,
  buildSuccessTerminal,
  cancelPropagated,
  commitFailure,
  commitInvocationCompleted,
  commitUnroutedFailure,
  commitWithStepState,
  emitStepCompleted,
  emitStepStarted,
  type InvocationCompletion,
  type PendingStepState,
  recordStepStarted,
  retireOpenApproval,
  routedOutput,
} from "./step-commit";
import {
  buildResultFromLog,
  childCancelEvents,
  emitChildCancelCascade,
  readStepOutputs,
  runResult,
  settleCancelling,
  settleThrownBody,
} from "./run-terminal";
import { runSleep, waitForTimer } from "./timer";
import { runAwaitSignal } from "./await-signal";
import { parkOnSignal, unanswerableParkMessage } from "./signal-park";
import {
  awaitChildPark,
  type ChildDriveResult,
  closeFailedChild,
  driveContainerSignalRelay,
  drivePlannedChildRelay,
  emitChildCompleted,
  waitChildDetached,
} from "./child-relay";
import {
  driveSuspendableOccurrence,
  endingBodyStatus,
  holdsPark,
  type OccurrenceReattach,
} from "./occurrence";

export interface RuntimeRunOptions {
  triggerPayload?: unknown;
  /**
   * Claim-check identity of the mail that fired the run. `RunStarted`
   * records a delivery key as `consumedDeliveryKey` and a legacy Message-ID
   * as `consumedMessageId`.
   */
  consumedMail?: ConsumedMailIdentity;
  runId?: string;
  /**
   * Seed the run with prior events. Existing events at the same sequence
   * must match. The store may already hold a longer history.
   *
   * Recovery uses the stored log whether or not a seed was supplied.
   * An empty log starts a run. A terminal log supplies the result without
   * invoking any steps. To resume a seed with blob-backed outputs, use a
   * durable blob store that can resolve the recorded references.
   * An ephemeral store rejects such a seed with `EphemeralResumeSeedError`.
   */
  resumeFromEvents?: readonly WorkflowEvent[];
  /**
   * This run's nesting depth in the childWorkflow spawn chain. The
   * top-level triggered run is depth 0; a `childWorkflow` child is one
   * deeper than the run that spawned it. Carried on the spawn seam, not in
   * the durable log. The spawning parent passes the depth when it
   * reattaches a child, and that child counts from the depth it is given.
   * Default 0.
   */
  depth?: number;
  /**
   * Ceiling on child spawn depth for this run tree, resolved once at the
   * `runtimeRun` edge (see `resolveMaxChildSpawnDepth`). An injected value
   * can only lower the ceiling below `MAX_CHILD_SPAWN_DEPTH`, never raise
   * it. Threaded to each spawned child so the whole tree shares one
   * ceiling. Default `MAX_CHILD_SPAWN_DEPTH`.
   */
  maxChildSpawnDepth?: number;
  /**
   * This run's step path prefix: the step ids of the container steps
   * (loop, onTrigger, childWorkflow) from the top-level run down to this
   * run. The top-level triggered run's prefix is empty. Carried on the spawn
   * seam, not in the durable log. The spawning parent passes the prefix when
   * it reattaches a child. Default `[]`. See `StepPlace`.
   */
  stepPathPrefix?: readonly string[];
  /**
   * A parent-supplied abort that tears this run down LOCALLY on fire: it
   * aborts the run's own cancel controller directly, so an in-flight or parked
   * step rethrows and settles `StepFailed` and the run settles `RunFailed`
   * under THIS run's own principal. Unlike `WorkflowRun.cancel`, it writes NO
   * durable `CancelRequested` and the run never enters the `cancelling` phase.
   * This is the teardown for an in-process suspendable child -- a loop iteration
   * OR an onTrigger section body -- whose `workflow-process` principal cannot
   * sign the control-plane `CancelRequested` a cascade cancel would require.
   */
  localAbort?: AbortSignal;
  /**
   * Called as the run settles, before it stops counting as work. A caller
   * that waits idle on this run resumes here.
   */
  onSettle?: () => void;
}

/**
 * Start or resume a workflow. A resumed run restores completed outputs
 * before scheduling dependents. See `resumeResidualOf` for the step
 * phases the scheduler can resume, including a sleep with a pending timer.
 *
 * An agent waiting for approval resumes from its `SignalAwaited` event.
 * Recovery fails an agent or action left in flight because retrying it
 * could repeat its effects. Unsupported work such as a partially completed
 * map raises `RuntimeResumeUnsupportedError` and is recorded as `RunFailed`.
 */
export function runtimeRun(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  options: RuntimeRunOptions = {},
): RuntimeWorkflowRun {
  const runId = options.runId ?? env.newId("run");
  // A run id is a durable-store path segment and a mail-address local part, so
  // an unconstrained caller-supplied id is a path-escape and addressing hazard.
  // Validate at this boundary, where a run id enters the system; derived child
  // run ids are built from already-validated components and satisfy the shape.
  if (!RUN_ID_PATTERN.test(runId)) {
    throw new Error(
      `run id ${JSON.stringify(runId)} must match ${RUN_ID_PATTERN.source}`,
    );
  }
  // Only a top-level run omits its place in the run tree, so the top-level
  // values are resolved here.
  const run: RunContext = {
    definition,
    env,
    runId,
    lineage: {
      depth: options.depth ?? 0,
      maxChildSpawnDepth: resolveMaxChildSpawnDepth(options.maxChildSpawnDepth),
      stepPathPrefix: options.stepPathPrefix ?? [],
    },
  };
  const cancelController = new AbortController();
  // A local teardown aborts the run's own controller directly -- no durable
  // `CancelRequested`, so the run fails (a parked/in-flight step aborts to
  // `StepFailed` -> `RunFailed`) rather than cancelling. See
  // `RuntimeRunOptions.localAbort`.
  const detachLocal =
    options.localAbort === undefined
      ? undefined
      : bridgeAbort(options.localAbort, () => cancelController.abort());
  const started = Promise.withResolvers<boolean>();
  const markStarted = (committed: boolean) => {
    started.resolve(committed);
  };
  const completePromise = executeRun(
    run,
    cancelController,
    options,
    markStarted,
  );
  const settled = () => {
    detachLocal?.();
    markStarted(false);
  };
  void completePromise.then(settled, settled);
  return {
    runId,
    started: started.promise,
    complete: completePromise,
    async cancel(origin, reason) {
      // The run can still finish after this read. A terminal-phase
      // rejection below makes that late cancellation a no-op too.
      const live = await reloadState(env, runId);
      if (isTerminalRunPhase(live.phase)) return;
      const event: EventDraft = {
        kind: "CancelRequested",
        at: env.clock().toISOString(),
        reason,
        origin,
      };
      try {
        // Flush the cancellation and pending events before aborting work.
        await commitDurable(env, runId, event);
        // Buffer child requests before aborting. A child that exits in
        // response would be skipped by a later cascade.
        await emitChildCancelCascade(run);
      } catch (cause) {
        if (
          cause instanceof TransitionError &&
          cause.code === "terminal-phase"
        ) {
          return;
        }
        throw cause;
      }
      cancelController.abort();
    },
    async applyCommittedCancellation() {
      try {
        await emitChildCancelCascade(run);
      } catch (cause) {
        if (
          !(cause instanceof TransitionError) ||
          cause.code !== "terminal-phase"
        ) {
          throw cause;
        }
      } finally {
        // A parked body waits on this abort, so a failed read or cascade must
        // not withhold it.
        cancelController.abort();
      }
    },
    async signal(name, payload, signalId) {
      await env.signalChannel.deliver(name, payload, signalId);
    },
  };
}

async function executeRun(
  run: RunContext,
  cancelController: AbortController,
  options: RuntimeRunOptions,
  onStarted: (committed: boolean) => void,
): Promise<RunResult> {
  const { env, runId } = run;
  const endWork = beginWork();
  try {
    return await executeRunBody(run, cancelController, options, onStarted);
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    // Settle against the durable log. A failed read may have rejected
    // the pending events, so flushing them here could repeat the failure.
    return await settleThrownBody(run, cause);
  } finally {
    dropChain(env, runId);
    options.onSettle?.();
    endWork();
  }
}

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

async function executeRunBody(
  run: RunContext,
  cancelController: AbortController,
  options: RuntimeRunOptions,
  onStarted: (committed: boolean) => void,
): Promise<RunResult> {
  const { env, runId } = run;
  await seedLog(run, options.resumeFromEvents ?? []);
  // A later commit in the store takes precedence over the end of the seed.
  let state = await reloadState(env, runId);
  if (isTerminalRunPhase(state.phase)) {
    return buildResultFromLog(env, state, "strict");
  }
  state = await settleCrashedInvocations(run, state);
  state = await issueRunStarted(run, state, options, onStarted);

  const canonicalLog = await env.repoStore.read(runId);
  const started = canonicalLog.find((event) => event.kind === "RunStarted");
  const triggerPayload =
    started === undefined ? options.triggerPayload : started.trigger.payload;
  const stepOutputs = await readStepOutputs(env, canonicalLog, "strict");
  state = await restoreRoutedOutputs(
    run,
    state,
    stepOutputs,
    cancelController.signal,
  );
  state = await driveSteps(
    run,
    state,
    cancelController.signal,
    triggerPayload,
    stepOutputs,
  );
  state = await settleRunEnd(run, state);
  return runResult(state, await env.repoStore.read(runId), stepOutputs);
}

/**
 * Append the resume seed's events the store does not hold yet. Seeds carry
 * their sequence numbers, and the caller owns the log while seeding, so they
 * are appended verbatim outside the commit chain.
 */
async function seedLog(
  run: RunContext,
  seed: readonly WorkflowEvent[],
): Promise<void> {
  const { env, runId } = run;
  const existing = await env.repoStore.read(runId);
  throwIfHostStopped(env);
  const existingBySeq = new Map(existing.map((e) => [e.seq, e]));
  for (const event of seed) {
    const already = existingBySeq.get(event.seq);
    if (already !== undefined) {
      // Matching kinds alone could hide a conflicting payload.
      if (!eventsStructurallyEqual(already, event)) {
        throw new Error(
          `resume seed conflicts with store at seq ${String(event.seq)}: store holds ${already.kind}, seed carries ${event.kind} (or a different payload)`,
        );
      }
      continue;
    }
    try {
      await env.repoStore.append(runId, event);
    } catch (cause) {
      // Same as a failed flush: settlement must not hide a write the
      // store rejected.
      markRepoWriteFailure(cause);
      throw cause;
    }
  }

  // Diagnose missing seed storage before either result reconstruction
  // or a downstream selector tries to resolve the first blob.
  const seedBlobRefs = seed.filter(
    (e): e is typeof e & { kind: "StepCompleted" } =>
      e.kind === "StepCompleted" && e.output.ref.startsWith("blob:"),
  );
  if (seedBlobRefs.length > 0 && env.blobs.ephemeral) {
    throw new EphemeralResumeSeedError(seedBlobRefs.length);
  }
}

/**
 * Fail each agent step or action a crash left in flight, since retrying it
 * could repeat its effects. As with exhausted retries, the failure routes to
 * the onFailure handler if it still can. A step left in a phase resume cannot
 * continue throws `RuntimeResumeUnsupportedError`.
 */
async function settleCrashedInvocations(
  run: RunContext,
  initial: RunState,
): Promise<RunState> {
  const { definition, env, runId } = run;
  // The cancel path settles unfinished steps itself.
  if (initial.phase !== "running") return initial;
  const crashedInFlight: { stepId: string; attempt: number }[] = [];
  // Classify all steps before settling any. Each commit replaces state,
  // so committing here would leave the loop iterating the old step map.
  for (const [stepId, stepState] of initial.steps) {
    const residual = resumeResidualOf(definition, stepId, stepState.phase);
    if (residual === "continue") {
      continue;
    }
    if (residual === "crashed-invocation") {
      crashedInFlight.push({
        stepId,
        attempt: stepState.currentAttempt,
      });
      continue;
    }
    // Every other non-terminal residual still throws. The throw is
    // recorded as `RunFailed`.
    if (residual === "unsupported") {
      // `resumeResidualOf` returns this only for a non-terminal phase.
      // The constructor's phase is that same set, so a terminal phase
      // here is a broken guard.
      if (
        stepState.phase !== "in-flight" &&
        stepState.phase !== "awaiting-signal" &&
        stepState.phase !== "awaiting-timer"
      ) {
        throw new Error(
          `resume residual for step ${stepId} is unsupported in phase ${stepState.phase}`,
        );
      }
      throw new RuntimeResumeUnsupportedError(
        stepId,
        stepState.phase,
        `durable log leaves step ${stepId} in phase ${stepState.phase} with no schedulable primitive on the DAG`,
      );
    }
  }

  let state = initial;
  for (const { stepId, attempt } of crashedInFlight) {
    const primitive = definition.steps[stepId];
    const onFailure =
      primitive !== undefined &&
      (primitive.kind === "step" || primitive.kind === "action")
        ? primitive.onFailure
        : undefined;
    state = await commitDurableFrom(env, runId, (fresh) => [
      {
        kind: "StepFailed",
        at: env.clock().toISOString(),
        stepId,
        attempt,
        error: {
          message: `step ${stepId} crashed mid-invocation; the invoked primitive is non-deterministic and unrecorded, so it is not re-invoked (at-most-once)`,
          code: "crash-mid-invocation",
        },
        retriesExhausted: true,
        ...(onFailure !== undefined && canRouteTo(fresh, onFailure)
          ? { routedTo: onFailure }
          : {}),
      },
    ]);
  }
  return state;
}

/**
 * Issue RunStarted unless the log already holds it, and report through
 * `onStarted` whether the run's start is durable. A RunStarted issued here
 * becomes durable with the next flush.
 */
async function issueRunStarted(
  run: RunContext,
  initial: RunState,
  options: RuntimeRunOptions,
  onStarted: (committed: boolean) => void,
): Promise<RunState> {
  const { definition, env, runId } = run;
  let state = initial;
  if (state.phase === "pending") {
    const event: EventDraft = {
      kind: "RunStarted",
      at: env.clock().toISOString(),
      runId,
      definitionHash: bytesToHex(hashDefinition(definition)),
      trigger: triggerSnapshot(definition, options.triggerPayload),
      ...consumedMailFields(options.consumedMail),
    };
    try {
      const issued = await commitBuffered(env, runId, event);
      void whenRunDurable(env, runId, issued.lastSeq).then(() => {
        onStarted(true);
      });
      return issued;
    } catch (cause) {
      // Only a cancel that beats this first RunStarted rejects it with
      // `code: "phase"`, since CancelRequested is legal from `pending`. The
      // reloaded run is cancelling, and the scheduler settles it.
      if (!(cause instanceof TransitionError && cause.code === "phase")) {
        throw cause;
      }
      state = await reloadState(env, runId);
    }
  }
  // A log that held RunStarted already, unless a cancellation beat this
  // one and the run settles cancelled without it.
  onStarted(state.definitionHash !== undefined);
  return state;
}

/**
 * Restore the handler inputs of units that routed their failure, and finish
 * pruning a crash interrupted. Only a running workflow can write skips. A
 * completed unit may itself have been skipped while its handler stayed live.
 */
async function restoreRoutedOutputs(
  run: RunContext,
  state: RunState,
  stepOutputs: Record<string, unknown>,
  cancel: AbortSignal,
): Promise<RunState> {
  const { definition, env, runId } = run;
  if (state.phase !== "running") return state;
  for (const [stepId, primitive] of Object.entries(definition.steps)) {
    const onFailure = onFailureOf(primitive);
    const step = state.steps.get(stepId);
    if (onFailure === undefined || step?.phase !== "routed") continue;
    await pruneAroundRoute(run, stepId, onFailure, "routed", cancel);
    if (step.lastError === undefined) {
      throw new Error(
        `routed unit ${stepId} has no lastError to reconstruct its onFailure sentinel`,
      );
    }
    stepOutputs[stepId] = routedOutput(stepId, step.lastError.message);
  }
  return reloadState(env, runId);
}

/**
 * Run the definition's steps until every step settles or the run ends, and
 * return the last state read. A cancelling run is settled here once every
 * runner joins, unless every step settled first.
 */
async function driveSteps(
  run: RunContext,
  initial: RunState,
  cancel: AbortSignal,
  triggerPayload: unknown,
  stepOutputs: Record<string, unknown>,
): Promise<RunState> {
  const { definition, env, runId } = run;
  let state = initial;
  type StepRunner = {
    controller: AbortController;
    done: Promise<void>;
    settled: boolean;
  };
  const runners = new Map<string, StepRunner>();
  const joinRunners = () =>
    Promise.allSettled(Array.from(runners.values(), (runner) => runner.done));
  let hostStoppedFailure: WorkflowHostStoppedError | undefined;
  let wakeLoop: (() => void) | undefined;
  onRunFlushFailure(env, runId, () => wakeLoop?.());

  function throwIfStopped(): void {
    if (hostStoppedFailure !== undefined) throw hostStoppedFailure;
    const failure = flushFailureCause(env, runId);
    if (failure !== undefined) throw failure;
  }

  function startStep(primitive: Primitive): void {
    const ctx: SelectorContext = {
      trigger: { payload: triggerPayload },
      steps: Object.fromEntries(
        Object.entries(stepOutputs).map(([id, output]) => [id, { output }]),
      ),
    };
    const { controller, detach } = createStepAbort(
      primitive.id,
      cancel,
      env.drain,
    );
    const endStepWork = beginWork();
    const runner: StepRunner = {
      controller,
      settled: false,
      done: runPrimitiveSafe(run, primitive, ctx, controller.signal, () => {
        for (const [id, other] of runners) {
          if (id !== primitive.id && !other.settled) return false;
        }
        return true;
      })
        .then((output) => {
          stepOutputs[primitive.id] = output;
        })
        .catch((cause: unknown) => {
          // A failed flush can leave no event in the log. The chain retains
          // that error for throwIfStopped even after this runner settles.
          if (isHostStopped(cause) || env.hostStop?.aborted) {
            hostStoppedFailure ??= isHostStopped(cause)
              ? cause
              : new WorkflowHostStoppedError("workflow host stopped", {
                  cause,
                });
          }
        })
        .finally(() => {
          detach();
          runner.settled = true;
          wakeLoop?.();
          endStepWork();
        }),
    };
    runners.set(primitive.id, runner);
  }

  function collectSettled(): boolean {
    let settled = false;
    for (const [id, runner] of runners) {
      if (!runner.settled) continue;
      runners.delete(id);
      settled = true;
    }
    return settled;
  }

  // A step's terminal event can be visible before its runner publishes
  // the output. Keep dependents blocked until the runner settles.
  try {
    while (
      !isTerminalRunPhase(state.phase) &&
      (runners.size > 0 || !isRunDone(definition, state))
    ) {
      throwIfStopped();
      // Once the host is stopping, schedule no further branches or steps;
      // active invocations observe env.hostStop directly and parked steps
      // detach cleanly while the catch waits for all in-flight promises.
      throwIfHostStopped(env);
      if (cancel.aborted && state.phase !== "cancelling") {
        state = await reloadState(env, runId);
      }

      if (state.phase === "running") {
        try {
          state = await skipUnroutedHandlerBranches(
            run,
            state,
            runners,
            cancel,
          );
        } catch (cause) {
          // A cancel that lands while a branch is being skipped makes the next
          // skip StepStarted throw `code: "phase"`. A runner's own skip reaches
          // the cancelling branch through runPrimitiveSafe; this one reloads
          // and reaches it below.
          if (!(cause instanceof TransitionError && cause.code === "phase")) {
            throw cause;
          }
          state = await reloadState(env, runId);
          if (state.phase === "running") throw cause;
        }
        if (runners.size === 0 && isRunDone(definition, state)) break;
      }

      for (const primitive of nextSchedulable(definition, state, runners)) {
        startStep(primitive);
      }

      if (state.phase === "cancelling") {
        await commitBufferedFrom(env, runId, (fresh) => {
          const at = env.clock().toISOString();
          const events: EventDraft[] = [];
          for (const [stepId, step] of fresh.steps) {
            if (!isTerminalStepPhase(step.phase)) {
              events.push({ kind: "CancelPropagated", at, stepId });
            }
          }
          return [...events, ...childCancelEvents(fresh, at)];
        });
        await joinRunners();
        const cancelled: EventDraft = {
          kind: "RunCancelled",
          at: env.clock().toISOString(),
        };
        state = await commitDurable(env, runId, cancelled);
        break;
      }

      throwIfStopped();
      if (runners.size === 0) {
        throw new Error(
          `workflow ${definition.id} run ${runId} stalled with no schedulable primitives`,
        );
      }

      // Retire only runners that settled before the read. A snapshot can
      // predate a completion that arrives while the read is in progress.
      if (!collectSettled()) {
        await waitIdle(
          (resume) =>
            new Promise<void>((resolve) => {
              wakeLoop = () => {
                resume();
                resolve();
              };
            }),
        );
        wakeLoop = undefined;
        throwIfStopped();
        collectSettled();
      }
      state = await reloadState(env, runId);
      throwIfStopped();
    }
  } catch (cause) {
    // On hostStop, do not abort sibling step controllers -- parked siblings
    // observe env.hostStop directly and detach without writing StepFailed,
    // while active invocations observe env.hostStop on their own signal.
    if (!isHostStopped(cause) && !env.hostStop?.aborted) {
      // Nothing supervises a step once the error leaves the loop, so each one
      // still running is stopped before the run settles.
      for (const runner of runners.values()) {
        if (!runner.settled) runner.controller.abort();
      }
    }
    await joinRunners();
    rethrowIfHostStopped(env, cause);
    throw cause;
  }

  // A runner whose completion also completed the run ends the loop as soon
  // as a reload sees RunCompleted, which can be before its write returns or
  // its output is published. It does so only once every other step is
  // terminal, so each runner left settles.
  if (state.phase === "completed") {
    await joinRunners();
    throwIfStopped();
  }
  return state;
}

/**
 * Commit the run's terminal event if the scheduler left it unsettled. A
 * `cancelling` run lands here too when the cancel-vs-completion race makes
 * `isRunDone` true before the scheduler's cancellation block ran.
 */
async function settleRunEnd(
  run: RunContext,
  state: RunState,
): Promise<RunState> {
  const { env, runId } = run;
  if (state.phase === "cancelling") return settleCancelling(run);
  if (state.phase !== "running") return state;
  const at = env.clock().toISOString();
  const terminal: EventDraft = hasFailedStep(state)
    ? { kind: "RunFailed", at, error: { message: "one or more steps failed" } }
    : { kind: "RunCompleted", at };
  try {
    return await commitDurable(env, runId, terminal);
  } catch (cause) {
    // A cancel can win the chain after the scheduler's last read. Only that
    // phase change turns this rejection into a cancellation.
    if (!(cause instanceof TransitionError && cause.code === "phase")) {
      throw cause;
    }
    const again = await reloadState(env, runId);
    if (again.phase === "cancelling") return settleCancelling(run);
    if (!isTerminalRunPhase(again.phase)) throw cause;
    return again;
  }
}

/**
 * Structural equality for two events at the same seq. The events are
 * plain JSON-serializable objects by the state-machine contract; a
 * canonical-JSON comparison ignores key order and absent-vs-undefined
 * field differences.
 */
function eventsStructurallyEqual(a: WorkflowEvent, b: WorkflowEvent): boolean {
  return canonicalEventJSON(a) === canonicalEventJSON(b);
}

function canonicalEventJSON(value: unknown): string {
  if (value === null || typeof value !== "object") {
    return JSON.stringify(value) ?? "null";
  }
  if (Array.isArray(value)) {
    return `[${value.map(canonicalEventJSON).join(",")}]`;
  }
  const entries = Object.entries(value)
    .filter(([, v]) => v !== undefined)
    .sort(([l], [r]) => (l < r ? -1 : l > r ? 1 : 0));
  return `{${entries.map(([k, v]) => `${JSON.stringify(k)}:${canonicalEventJSON(v)}`).join(",")}}`;
}

/**
 * The `RunStarted` field that records the consumed mail: exactly one of
 * `consumedDeliveryKey` and `consumedMessageId`, or neither when no mail
 * fired the run.
 */
function consumedMailFields(
  consumedMail: ConsumedMailIdentity | undefined,
): Pick<RunStarted, "consumedDeliveryKey" | "consumedMessageId"> {
  if (consumedMail === undefined) return {};
  if (consumedMail.deliveryKey !== undefined) {
    return { consumedDeliveryKey: consumedMail.deliveryKey };
  }
  return { consumedMessageId: consumedMail.messageId };
}

function triggerSnapshot(
  definition: WorkflowDefinition,
  payload: unknown,
): { type: string; payload: unknown } {
  const first = definition.triggers[0];
  if (!first) {
    return { type: "manual", payload };
  }
  return { type: first.type, payload };
}

function bytesToHex(bytes: Uint8Array): string {
  let out = "";
  for (const b of bytes) {
    out += b.toString(16).padStart(2, "0");
  }
  return out;
}

/**
 * Check drain when the step starts or when the signal fires. A step
 * with `wait` behavior (the default for `awaitSignal`) ignores drain
 * but still responds to cancellation.
 */
function createStepAbort(
  stepId: string,
  outerSignal: AbortSignal,
  drain: DrainController,
) {
  const controller = new AbortController();
  const detachOuter = bridgeAbort(outerSignal, () => controller.abort());
  const detachDrain = bridgeAbort(drain.signal, () => {
    if (shouldAbortForDrain(drain, stepId)) controller.abort();
  });
  return {
    controller,
    detach() {
      detachOuter();
      detachDrain();
    },
  };
}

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
async function runPrimitiveSafe(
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
async function runStep(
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
async function runAction(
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

/**
 * Bounded rework loop. Each iteration is a separate child run of the
 * body against the shared store (via `env.spawnLoopIteration`), scoped
 * `<loopId>[<index>]` at the step level (mirroring `runMap`) with a
 * path-safe child run id `<runId>__<loopId>__<index>` (`loopBodyRunId`,
 * carrying the container run id so a nested loop's iterations stay unique).
 * The registered `while`
 * predicate decides whether to continue on each iteration's output; the
 * registered `carry` threads the next iteration's input. On convergence
 * (`while` false) the loop routes to its normal `after`-dependents; on
 * hitting `maxIterations` with `while` still true it routes to
 * `onExhausted` -- a gate-style mutually-exclusive branch, so the
 * not-taken side is pruned with skip sentinels before the loop's own
 * StepCompleted lands.
 */
async function runLoop(
  run: RunContext,
  primitive: LoopPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const { definition, env, runId } = run;
  const spawnLoopIteration = env.spawnLoopIteration;
  const loopFns = env.loopFns;
  if (spawnLoopIteration === undefined || loopFns === undefined) {
    throw new Error(
      `loop ${primitive.id} requires spawnLoopIteration and loopFns on the env; this host does not support loops`,
    );
  }
  const bodyRef = inlineBodyRef(definition.id, primitive.id);
  const whileFn = loopFns(primitive.while);
  const carryFn = loopFns(primitive.carry);

  // Read the log once for cursor re-derivation and input reconstruction.
  // reloadState reflects durable + this-process buffer, so every "already
  // emitted?" check below is against everything committed so far; a
  // re-emit of anything reflected is refused by the state machine. The state
  // goes first: input landing between the reads would otherwise read as taken
  // in the state and be missing from the log a plan hands it on from.
  let state = await reloadState(env, runId);
  const log = await env.repoStore.read(runId);

  // The loop container is in state.steps only on resume; a fresh run
  // emits its StepStarted, a resumed run must not (re-emit throws).
  if (!state.steps.has(primitive.id)) {
    await emitStepStarted(run, primitive.id, {
      while: primitive.while,
      carry: primitive.carry,
      maxIterations: primitive.maxIterations,
    });
  }

  // Replay finished attempts to re-derive the cursor and the threaded input.
  // A completed attempt (child completed AND scoped step completed) replays
  // while/carry, which are pure. A tolerated failure has no scoped
  // StepCompleted: skip it without while/carry, keep the same input, and
  // count the attempt, so the frontier below is the attempt planLoopResume
  // must re-link. A terminal attempt the policy will not continue throws
  // here, before that planner runs and before any drive: planLoopResume
  // returns no relays for a terminal child, and occurrenceRelays is cleared
  // after the first drive, so driving the terminal attempt would spawn the
  // later park with nothing to re-link it.
  let currentInput = evaluateInput(primitive.input, selectorCtx);
  let iteration = 0;
  let terminated = false;
  let outcome: "converged" | "exhausted" = "exhausted";
  // The output of the most recent COMPLETED attempt, boxed so a legitimately
  // `undefined` iteration output stays distinguishable from "no attempt has
  // completed". A tolerated failure does not set this. The settle path
  // publishes it as `final`, or `null` when every attempt was tolerated.
  let lastIteration: { output: unknown } | undefined;
  const policy = iterationFailurePolicyOf(primitive);
  while (true) {
    const doneStepId = scopedStepId(primitive.id, iteration);
    const cursor = loopIterationCursor(
      state,
      runId,
      primitive.id,
      iteration,
      policy,
    );
    if (cursor.kind === "completed") {
      const doneInput = await resolveIterationInput(env, log, doneStepId);
      const doneOutput = await resolveIterationOutput(env, log, doneStepId);
      lastIteration = { output: doneOutput };
      iteration += 1;
      if (!whileFn(doneOutput, doneInput)) {
        outcome = "converged";
        terminated = true;
        break;
      }
      if (iteration >= primitive.maxIterations) {
        outcome = "exhausted";
        terminated = true;
        break;
      }
      currentInput = carryFn(doneOutput, doneInput);
      continue;
    }
    if (cursor.kind === "tolerated") {
      iteration += 1;
      if (iteration >= primitive.maxIterations) {
        outcome = "exhausted";
        terminated = true;
        break;
      }
      continue;
    }
    if (cursor.kind === "terminal") {
      // Durable half only. The recovering process's abort signal is not a
      // reason to reclassify a recorded genuine failure as teardown.
      throw new Error(
        `loop ${primitive.id} iteration ${String(iteration)} ended ${cursor.terminalStatus}`,
      );
    }
    break;
  }

  // Prefer the resume iteration's own recorded input (an in-flight
  // iteration whose StepStarted is durable) over the carry recomputation.
  if (!terminated) {
    const resumeInputRef = findStepInputRef(
      log,
      scopedStepId(primitive.id, iteration),
    );
    if (resumeInputRef !== undefined) {
      currentInput = await env.blobs.resolveRef(resumeInputRef);
    }
  }

  // A crash-recovered iteration whose body was parked or mid-relay needs an
  // active re-link on its FIRST drive below. planLoopResume yields those relays
  // (none when the forward drive can re-adopt the iteration from the child's
  // own durable log). Cleared after the recovered iteration is driven so
  // every later iteration spawns fresh.
  let occurrenceRelays = terminated
    ? []
    : await planLoopResume(run, primitive, state, log, iteration);

  let iterations = iteration;
  for (let i = iteration; !terminated && i < primitive.maxIterations; i += 1) {
    throwIfHostStopped(env);
    iterations = i + 1;
    const stepId = scopedStepId(primitive.id, i);
    const childRunId = loopBodyRunId(runId, primitive.id, i);

    state = await reloadState(env, runId);
    if (!state.steps.has(stepId)) {
      await emitStepStarted(run, stepId, currentInput);
    }
    // Drive the iteration body through the suspendable-child seam: this commits
    // ChildSpawned on the loop container step, spawns the body under the
    // inherited-env executor, proxies any body park up on the container, and
    // buffers ChildCompleted, which the `flush` after the drive makes
    // durable. A non-suspending body drives straight to
    // terminal; a body that parks in-process (e.g. an agent step on an approval
    // gate, or an author `awaitSignal`) is serviced by the park proxy above
    // without the body reaching a terminal. `occurrenceRelays` is non-empty
    // only on the recovered iteration of a crash resume, where it re-links a
    // body parked or mid-relay at the crash; it is cleared after this drive so
    // every later iteration spawns fresh.
    const driven = await driveSuspendableOccurrence(run, primitive.id, {
      childRunId,
      bodyRef,
      input: currentInput,
      relays: occurrenceRelays,
      spawnSuspendableChild: spawnLoopIteration,
      abort,
      signalRelayAddressing: "name",
    });
    occurrenceRelays = [];
    await flush(env, runId);

    // Trust the recorded child, not only the drive's return. A child log
    // that is missing is re-executed, and that fresh terminal can disagree
    // with a ChildCompleted the parent already recorded. `abortedTeardown`
    // lives only on the record. `abort.aborted` is this process's live
    // signal: an abort during the drive's commit/flush has no durable flag
    // yet, and a tolerate loop must still end rather than continue.
    const recorded = (await reloadState(env, runId)).children.get(childRunId);
    const terminalStatus = recorded?.terminalStatus ?? driven.terminalStatus;
    const abortedTeardown = recorded?.abortedTeardown === true;
    if (
      endingBodyStatus(
        terminalStatus,
        policy,
        abort.aborted || abortedTeardown,
      ) !== undefined
    ) {
      // A failed or cancelled iteration the policy will not continue is a
      // real failure, not an exhaustion. Throw so runPrimitiveSafe lands
      // StepFailed (or CancelPropagated when the run is cancelling) on the
      // loop node. Throwing skips routeLoopOutcome, so neither branch is
      // pruned; both the normal dependents and onExhausted then run before
      // the run settles failed, per the engine's "a failed dependency is
      // resolved" scheduling (the same as a failed gate). The
      // mutually-exclusive routing holds only on the success path.
      throw new Error(
        `loop ${primitive.id} iteration ${String(i)} ended ${terminalStatus}`,
      );
    }
    if (terminalStatus === "failed") {
      // Leave the scoped step in-flight. StepFailed would make hasFailedStep
      // fail the run after a tolerated exhaust, and StepCompleted would make
      // the replay walk treat the failure as a success.
      if (i + 1 >= primitive.maxIterations) {
        outcome = "exhausted";
        break;
      }
      continue;
    }

    // The drive returns only the terminal status; the iteration's step outputs
    // live in the child's durable log, so hydrate them here -- the scoped
    // StepCompleted records them, and while/carry read them. Only a completed
    // attempt gets that record. A tolerated failure has no output to carry.
    const output = await readStepOutputs(
      env,
      await env.repoStore.read(childRunId),
      "strict",
    );
    lastIteration = { output };

    const after = await reloadState(env, runId);
    if (after.steps.get(stepId)?.phase !== "completed") {
      await emitStepCompleted(run, stepId, output);
    }
    await flush(env, runId);

    if (!whileFn(output, currentInput)) {
      outcome = "converged";
      break;
    }
    if (i + 1 >= primitive.maxIterations) {
      outcome = "exhausted";
      break;
    }
    currentInput = carryFn(output, currentInput);
  }

  if (iterations === 0) {
    // Unreachable through `loop()`, which rejects a non-positive
    // maxIterations, so every settle follows at least one attempt --
    // replayed or driven. A definition that reached here by another road
    // has no attempt to report; fail loud rather than publish a record the
    // loop never produced. Checked BEFORE the route so the throw cannot
    // leave one branch of the loop's dependents pruned. A positive count
    // whose every attempt was tolerated is a real exhaust: `final` is null.
    throw new Error(
      `loop ${primitive.id} settled ${outcome} without running an iteration`,
    );
  }
  await routeLoopOutcome(run, primitive, outcome, abort);
  const output = {
    outcome,
    iterations,
    carry: currentInput,
    final: lastIteration === undefined ? null : lastIteration.output,
  };
  await emitStepCompleted(run, primitive.id, output);
  return output;
}

/**
 * Run a long-lived onTrigger section. The section services each occurrence
 * of its trigger as an EVENT: it spawns the body as a child run resolved by
 * the deployed `bodyRef`, awaits the body's terminal, then re-arms on a
 * snapshot-less input park to await the next occurrence. The container never
 * self-completes -- the run stays alive between events and settles only when
 * a body run ends non-`completed` (terminal-is-final) or the run is
 * cancelled/aborted.
 *
 * Each event's body is a full sub-run under
 * `runs/<parentRunId>__<sectionId>__<index>/` (`sectionBodyRunId`). A body
 * already recorded as `runs/<sectionId>__<index>/` stays on that id. Per-event
 * detail lives in its own log; the parent log carries only the
 * container `StepStarted`, a `ChildSpawned`/`ChildCompleted` pair per event,
 * and the input-park `SignalAwaited`/`SignalReceived` re-arm -- all existing
 * event kinds, so the state machine is untouched.
 *
 * A body that suspends mid-run on an approval park is serviced by proxying the
 * park up on the shared correlation via this run's own park machinery. On
 * crash-recovery the driver reconstructs its position from the container's
 * reduced state and durable log -- which event is current, whether its body is
 * parked mid-approval (and whether the grant already landed), or whether the
 * section is idle between events -- and re-links the parked body rather than
 * re-running from event 0.
 */
async function runOnTrigger(
  run: RunContext,
  primitive: OnTriggerPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const { env, runId } = run;
  if (!("ref" in primitive.body)) {
    throw new Error(
      `onTrigger ${primitive.id} reached the runtime with an inline body; ` +
        `the deploy step must materialize the body to a workflow-asset ref`,
    );
  }
  const bodyRef = primitive.body.ref;
  const spawnSuspendableChild = env.spawnSuspendableChild;
  if (spawnSuspendableChild === undefined) {
    throw new Error(
      `onTrigger ${primitive.id}: this host does not support onTrigger ` +
        `sections (spawnSuspendableChild is not wired)`,
    );
  }

  const initial = await reloadState(env, runId);
  let eventIndex: number;
  let currentInput: unknown;
  // Set only on a crash-recovered event whose body was mid-flight: the relays
  // that re-link it on its first drive, cleared so every later event is a
  // fresh spawn.
  let resumeRelays: ChildRelay[] = [];

  if (!initial.steps.has(primitive.id)) {
    await emitStepStarted(run, primitive.id, {
      on: primitive.on,
      bodyRef,
    });
    // Event 0's input is the run's firing trigger payload; each later event's
    // input arrives on the input park below.
    eventIndex = 0;
    currentInput = evaluate({ from: "trigger.payload" }, selectorCtx);
  } else {
    // A durable container `StepStarted` means this section is being re-driven
    // after a crash. Reconstruct the drive position from the reduced state and
    // the log rather than re-running from event 0.
    const log = await env.repoStore.read(runId);
    const plan = await planOnTriggerResume(run, primitive, initial, log);
    switch (plan.kind) {
      case "fresh":
        eventIndex = 0;
        currentInput = evaluate({ from: "trigger.payload" }, selectorCtx);
        break;
      case "terminal-is-final":
        // The body already ended non-`completed` before the crash; end the
        // section the same way the steady-state loop does.
        throw new Error(
          `onTrigger ${primitive.id} body run ${recordedSectionBodyRunId(runId, primitive.id, plan.eventIndex, initial.children)} ended ${plan.terminalStatus}`,
        );
      case "relink-body":
        // The event's body was mid-flight. Re-spawn it from its own durable log
        // on the same event, whose RunStarted holds its input; a body whose log
        // is gone starts over with the event's input.
        eventIndex = plan.eventIndex;
        currentInput =
          plan.startsOverWith === undefined
            ? undefined
            : plan.startsOverWith.from === "trigger"
              ? evaluate({ from: "trigger.payload" }, selectorCtx)
              : plan.startsOverWith.payload;
        resumeRelays = plan.relays;
        break;
      case "advance-with-input":
        // The next event's trigger already arrived durably on the input channel
        // -- its SignalReceived consumed the re-arm, moving the container off
        // `awaiting-signal` -- but the body spawn had not yet committed. Advance
        // to that event with the delivered input WITHOUT re-parking, so the
        // trigger is not dropped.
        currentInput = plan.input;
        eventIndex = plan.eventIndex + 1;
        break;
      case "reawait-input": {
        // The current event's body completed; the section is idle on its input
        // re-arm. Re-adopt the durable input park or mint a fresh one, await
        // the next event's input, then advance to the next event.
        const inputSignalName =
          plan.existingSignalName ?? signalName(env.newId("corr"));
        const rearm = await reloadState(env, runId);
        currentInput = await parkOnSignal(
          run,
          {
            stepId: primitive.id,
            signalName: inputSignalName,
            parkKind: "input",
          },
          rearm,
          abort,
        );
        eventIndex = plan.eventIndex + 1;
        break;
      }
    }
  }

  while (true) {
    throwIfHostStopped(env);
    const childRunId = recordedSectionBodyRunId(
      runId,
      primitive.id,
      eventIndex,
      (await reloadState(env, runId)).children,
    );
    const { terminalStatus } = await driveSuspendableOccurrence(
      run,
      primitive.id,
      {
        childRunId,
        bodyRef,
        input: currentInput,
        relays: resumeRelays,
        spawnSuspendableChild,
        abort,
        signalRelayAddressing: "correlation",
      },
    );
    resumeRelays = [];

    // Terminal-is-final unless the section tolerates a body failure. Two cases
    // always end the section, `tolerate` or not: a `cancelled` body, and ANY
    // body terminal reached while the container itself is aborting (`abort` --
    // a drain or operator cancel tearing the section down). An in-process body's
    // parent-abort teardown surfaces as a `failed` terminal, not `cancelled`
    // (it cannot durably self-cancel), so the abort check is what makes a
    // torn-down `tolerate` section end rather than re-arm into a park whose
    // already-aborted signal never resolves. A `failed` body absent that abort
    // ends the section only under the default `end` policy; under `tolerate` it
    // falls through to the re-arm below, and the ChildCompleted{failed}
    // buffered above, which lands with the re-arm, still records the
    // occurrence.
    if (
      endingBodyStatus(
        terminalStatus,
        bodyFailurePolicyOf(primitive),
        abort.aborted,
      ) !== undefined
    ) {
      // Throwing lands the parent terminal via `runPrimitiveSafe`; the run does
      // not relaunch. The ChildCompleted of a `failed` or `cancelled` body
      // lands in the same commit as the section's settlement: its StepFailed,
      // or on a cancel its CancelPropagated. The drive already flushed an
      // abort teardown's ChildCompleted.
      throw new Error(
        `onTrigger ${primitive.id} body run ${childRunId} ended ` +
          `${terminalStatus}`,
      );
    }

    // Re-arm: park on a fresh input channel for the next event. The park is
    // snapshot-less (`kind: "input"`); the run's owner delivers the next
    // event's payload on this channel and `parkOnSignal` returns it.
    const correlationId = env.newId("corr");
    const rearm = await reloadState(env, runId);
    currentInput = await parkOnSignal(
      run,
      {
        stepId: primitive.id,
        signalName: signalName(correlationId),
        parkKind: "input",
      },
      rearm,
      abort,
    );
    eventIndex += 1;
  }
}

/**
 * Discriminated resume plan for a crash-recovered onTrigger container, derived
 * from the container's reduced `state` plus its durable `log`, and the body's
 * own log while it is mid-flight. The `children` map locates the current event
 * index and the container step's phase locates its lifecycle point; a body
 * mid-flight gets the relays `planChildRelays` plans for it.
 */
type OnTriggerResumePlan<R = PlannedChildRelay> =
  | { kind: "fresh" }
  // The event's body was mid-flight: re-spawn it from its own log and drive
  // these relays first, none when nothing waits on the section. A body whose
  // log is gone starts over with `startsOverWith`.
  | {
      kind: "relink-body";
      eventIndex: number;
      relays: R[];
      startsOverWith?: OnTriggerEventInput;
    }
  | { kind: "reawait-input"; eventIndex: number; existingSignalName?: string }
  | { kind: "advance-with-input"; eventIndex: number; input: unknown }
  | {
      kind: "terminal-is-final";
      eventIndex: number;
      terminalStatus: "failed" | "cancelled";
    };

/**
 * The section's body-failure policy, defaulting an absent field to `"end"`
 * (terminal-is-final). Single source for the default so the steady-state drive
 * loop and the resume planner cannot drift.
 */
function bodyFailurePolicyOf(primitive: {
  readonly onBodyFailure?: BodyFailurePolicy;
}): BodyFailurePolicy {
  return primitive.onBodyFailure ?? "end";
}

/** Decimal event index with no leading zero. `section__01` is not index 1. */
const CANONICAL_EVENT_INDEX = /^(0|[1-9][0-9]*)$/;

function canonicalEventIndex(text: string): number | undefined {
  if (!CANONICAL_EVENT_INDEX.test(text)) return undefined;
  return Number(text);
}

/**
 * Event index carried by a section body run id. The minted form
 * (`sectionBodyRunId`) is tried before the legacy `<sectionId>__<index>`
 * form, so a parent run id that itself begins with `<sectionId>__` still
 * parses as the minted id.
 */
function sectionBodyEventIndex(
  parentRunId: string,
  sectionId: string,
  childRunId: string,
): number | undefined {
  const mintedPrefix = `${parentRunId}__${sectionId}__`;
  if (childRunId.startsWith(mintedPrefix)) {
    return canonicalEventIndex(childRunId.slice(mintedPrefix.length));
  }
  const legacyPrefix = `${sectionId}__`;
  if (childRunId.startsWith(legacyPrefix)) {
    return canonicalEventIndex(childRunId.slice(legacyPrefix.length));
  }
  return undefined;
}

/**
 * The body run id to drive for one event of this section. A child already
 * recorded under the minted key or the legacy key is returned as that key.
 * Neither key mints `sectionBodyRunId`. Both keys is a corrupt log: throw
 * before any spawn. `spawnedBy` keeps a same-shaped id another step recorded
 * from counting as this section's body.
 */
function recordedSectionBodyRunId(
  parentRunId: string,
  sectionId: string,
  eventIndex: number,
  children: RunState["children"],
): string {
  const minted = sectionBodyRunId(parentRunId, sectionId, eventIndex);
  const legacy = `${sectionId}__${String(eventIndex)}`;
  const hasMinted = children.get(minted)?.spawnedBy === sectionId;
  const hasLegacy = children.get(legacy)?.spawnedBy === sectionId;
  if (hasMinted && hasLegacy) {
    throw new Error(
      `onTrigger ${sectionId} event ${String(eventIndex)} records both ${minted} and ${legacy}`,
    );
  }
  if (hasMinted) return minted;
  if (hasLegacy) return legacy;
  return minted;
}

/**
 * Highest event index this section has spawned, or `undefined` when it has
 * spawned nothing (the crash after the container `StepStarted` and before
 * the first `ChildSpawned`). A child this section spawned whose id is neither
 * body-run form throws: that log is not a fresh section.
 */
function highestSectionEventIndex(
  parentRunId: string,
  sectionId: string,
  children: RunState["children"],
): number | undefined {
  let eventIndex: number | undefined;
  for (const [childRunId, child] of children) {
    if (child.spawnedBy !== sectionId) continue;
    const parsed = sectionBodyEventIndex(parentRunId, sectionId, childRunId);
    if (parsed === undefined) {
      throw new Error(
        `onTrigger ${sectionId} child ${childRunId} is not a section body run id`,
      );
    }
    if (eventIndex === undefined || parsed > eventIndex) eventIndex = parsed;
  }
  return eventIndex;
}

async function planOnTriggerResume(
  run: RunContext,
  primitive: OnTriggerPrimitive,
  state: RunState,
  log: readonly WorkflowEvent[],
): Promise<OnTriggerResumePlan<ChildRelay>> {
  const { env, lineage } = run;
  const plan = await finishOnTriggerResume(
    primitive,
    state,
    log,
    (childRunId) => env.repoStore.read(childRunId),
    env.clock().getTime(),
  );
  if (plan.kind !== "relink-body") return plan;
  const childRunId = recordedSectionBodyRunId(
    state.runId,
    primitive.id,
    plan.eventIndex,
    state.children,
  );
  const childLog = await env.repoStore.read(childRunId);
  return {
    ...plan,
    relays: await loadPlannedRelays(
      env,
      `onTrigger ${primitive.id}`,
      childRunId,
      [...lineage.stepPathPrefix, primitive.id],
      resumeFromLog(childRunId, childLog),
      plan.relays,
    ),
  };
}

async function finishOnTriggerResume(
  primitive: {
    readonly id: string;
    readonly onBodyFailure?: BodyFailurePolicy;
  },
  state: RunState,
  log: readonly WorkflowEvent[],
  loadChild: (childRunId: string) => Promise<readonly WorkflowEvent[]>,
  nowMs: number,
): Promise<OnTriggerResumePlan> {
  const eventIndex = highestSectionEventIndex(
    state.runId,
    primitive.id,
    state.children,
  );
  if (eventIndex === undefined) {
    // The container `StepStarted` is durable but no body was ever spawned.
    return { kind: "fresh" };
  }
  const childRunId = recordedSectionBodyRunId(
    state.runId,
    primitive.id,
    eventIndex,
    state.children,
  );
  const child = state.children.get(childRunId);
  if (child === undefined) {
    throw new Error(
      `onTrigger ${primitive.id} resume: event ${String(eventIndex)} has no child state`,
    );
  }
  // ORDERING IS LOAD-BEARING: the body-TERMINAL checks (terminal-is-final for
  // failed/cancelled, reawait-input for completed) MUST precede the
  // container-in-flight throw below. This is what lets the signal-relay abandon
  // path own no distinct resume arm: after a body's timed gate abandons, the
  // container drops to the ordinary in-flight driving state and every sub-state
  // is already owned -- a body that then completed is caught HERE (reawait-
  // input), not by the in-flight throw. Inverting the order would wrongly fail a
  // post-abandon-completed body.
  // Terminal-is-final unless the section tolerates a GENUINE body failure. A
  // cancelled body always ends; so does an abort-teardown `failed` body
  // (`abortedTeardown`, the durable record of the live `abort.aborted` guard in
  // the drive loop) -- the container was being torn down, so a torn-down
  // `tolerate` section stays ended here rather than resurrecting to await the
  // next event. A failed body absent that abort ends only under the default
  // `end` policy; a tolerated genuine failure falls through to the completed
  // block below, which re-adopts the SAME input park a completed body does --
  // never a bare new arm (which would wedge the section).
  const endedWith = endingBodyStatus(
    child.terminalStatus,
    bodyFailurePolicyOf(primitive),
    child.abortedTeardown === true,
  );
  if (endedWith !== undefined) {
    return { kind: "terminal-is-final", eventIndex, terminalStatus: endedWith };
  }
  const container = state.steps.get(primitive.id);
  if (
    child.terminalStatus === "completed" ||
    (child.terminalStatus === "failed" &&
      bodyFailurePolicyOf(primitive) === "tolerate")
  ) {
    // The event's body finished (completed, or failed under a `tolerate`
    // policy); the section is idle on its input re-arm. Re-adopt the durable
    // input park if it was committed, else re-arm fresh.
    const inputPark = inputParkOf(container);
    if (inputPark !== undefined) {
      return {
        kind: "reawait-input",
        eventIndex,
        existingSignalName: inputPark.name,
      };
    }
    // The re-arm's next trigger may have been DELIVERED before the crash
    // spawned its body: the input `SignalReceived` moved the container to
    // in-flight (awaitingSignal stripped), so it is not caught above. Advance
    // to that event with the delivered payload rather than re-parking and
    // dropping it -- the input sibling of the delivered-approval/relay windows
    // on the body-in-flight side.
    const delivered = recoverDeliveredInput(primitive.id, log);
    if (delivered !== undefined) {
      return {
        kind: "advance-with-input",
        eventIndex,
        input: delivered.payload,
      };
    }
    return { kind: "reawait-input", eventIndex };
  }
  // The body was mid-flight at crash.
  const label = `onTrigger ${primitive.id}`;
  assertBodyInFlight(label, container, childRunId);
  // Re-link the body: re-establish the relay the section awaits, hand on input
  // delivered to it but not to the body, and relay every park the body holds
  // that the section never relayed. A body that holds none re-adopts from its
  // own log, and its own resume classifier decides its terminal: a `sleep`
  // resumes via `isResumableSleepStep`, a mid-flight `childWorkflow`
  // reattaches, a mid-flight `map` records `RunFailed`, and a crashed agent step
  // settles a terminal `StepFailed`. A `tolerate` section absorbs either of the
  // last two before it re-arms.
  const childLog = await loadChild(childRunId);
  const relays = planBodyRelays(
    label,
    primitive.id,
    childRunId,
    log,
    state,
    childLog,
    nowMs,
  );
  if (childLog.length === 0) {
    return {
      kind: "relink-body",
      eventIndex,
      relays,
      startsOverWith: onTriggerEventInput(
        primitive.id,
        log,
        eventIndex,
        childSpawnSeq(log, childRunId),
      ),
    };
  }
  return { kind: "relink-body", eventIndex, relays };
}

/**
 * The relays a crash-recovered loop iteration needs on its next drive, derived
 * from the container's reduced `state` and durable `log` for the given
 * `iteration` and the body's own log: re-establish what the container awaits,
 * hand on a grant or signal delivered to it but not to the body, and relay
 * every park the body holds that the container never relayed.
 *
 * An empty list means "nothing to re-link", and `runLoop`'s forward drive
 * re-adopts the iteration from the child's own durable log -- a terminal body
 * short-circuits, a body that crashed mid-invocation settles failed, a body
 * that had not yet worked re-runs. This is where the planner diverges from
 * `planOnTriggerResume`: `runLoop` owns the iteration cursor (it passes
 * `iteration` in) rather than an event cursor it would have to reset, so there
 * is no `fresh` arm to reset and no `terminal-is-final` arm -- the
 * `isIterationDone` replay and the forward drive already own the terminal and
 * re-adopt cases.
 */
async function planLoopResume(
  run: RunContext,
  primitive: LoopPrimitive,
  state: RunState,
  log: readonly WorkflowEvent[],
  iteration: number,
): Promise<ChildRelay[]> {
  const { env, runId, lineage } = run;
  const childRunId = loopBodyRunId(runId, primitive.id, iteration);
  const childLog = await env.repoStore.read(childRunId);
  return loadPlannedRelays(
    env,
    `loop ${primitive.id}`,
    childRunId,
    [...lineage.stepPathPrefix, primitive.id],
    resumeFromLog(childRunId, childLog),
    finishLoopResume(
      primitive,
      runId,
      state,
      log,
      iteration,
      childLog,
      env.clock().getTime(),
    ),
  );
}

function finishLoopResume(
  primitive: { readonly id: string },
  runId: string,
  state: RunState,
  log: readonly WorkflowEvent[],
  iteration: number,
  childLog: readonly WorkflowEvent[],
  nowMs: number,
): PlannedChildRelay[] {
  const childRunId = loopBodyRunId(runId, primitive.id, iteration);
  const child = state.children.get(childRunId);
  if (child === undefined || child.terminalStatus !== undefined) {
    return [];
  }
  const label = `loop ${primitive.id}`;
  assertBodyInFlight(label, state.steps.get(primitive.id), childRunId);
  return planBodyRelays(
    label,
    primitive.id,
    childRunId,
    log,
    state,
    childLog,
    nowMs,
  );
}

export function loopOccurrenceReattach(args: {
  readonly loopId: string;
  readonly runId: string;
  readonly iteration: number;
  readonly state: RunState;
  readonly log: readonly WorkflowEvent[];
  readonly childLog: readonly WorkflowEvent[];
  // Bounds a timed gate's remaining wait; a verdict does not depend on it.
  readonly nowMs: number;
}): OccurrenceReattach {
  const childRunId = loopBodyRunId(args.runId, args.loopId, args.iteration);
  try {
    const plan = finishLoopResume(
      { id: args.loopId },
      args.runId,
      args.state,
      args.log,
      args.iteration,
      args.childLog,
      args.nowMs,
    );
    if (!holdsPark(plan)) {
      const child = args.state.children.get(childRunId);
      if (child === undefined || child.terminalStatus !== undefined) {
        return { kind: "open" };
      }
      return { kind: "reenter", childRunId };
    }
    return { kind: "parked", childRunId };
  } catch {
    return { kind: "rejected" };
  }
}

export async function onTriggerOccurrenceReattach(args: {
  readonly sectionId: string;
  readonly onBodyFailure?: BodyFailurePolicy;
  readonly state: RunState;
  readonly log: readonly WorkflowEvent[];
  readonly loadChild: (childRunId: string) => Promise<readonly WorkflowEvent[]>;
  // Bounds a timed gate's remaining wait; a verdict does not depend on it.
  readonly nowMs: number;
}): Promise<OccurrenceReattach> {
  try {
    const plan = await finishOnTriggerResume(
      {
        id: args.sectionId,
        ...(args.onBodyFailure !== undefined
          ? { onBodyFailure: args.onBodyFailure }
          : {}),
      },
      args.state,
      args.log,
      args.loadChild,
      args.nowMs,
    );
    // A recorded body keeps the id the log stored. `sectionBodyRunId`
    // mints the parent-prefixed form, which is an empty log when the
    // child was committed as `<sectionId>__<index>`.
    const recordedChild = (eventIndex: number): string =>
      recordedSectionBodyRunId(
        args.state.runId,
        args.sectionId,
        eventIndex,
        args.state.children,
      );
    switch (plan.kind) {
      case "reawait-input":
        return { kind: "parked" };
      case "relink-body":
        return {
          kind: holdsPark(plan.relays) ? "parked" : "reenter",
          childRunId: recordedChild(plan.eventIndex),
        };
      case "fresh":
      case "advance-with-input":
      case "terminal-is-final":
        return { kind: "open" };
    }
  } catch {
    return { kind: "rejected" };
  }
}

// The input an onTrigger event's body was spawned with: the run's trigger
// payload for event 0, else what the section's input park delivered.
type OnTriggerEventInput =
  | { from: "trigger" }
  | { from: "input"; payload: unknown };

/**
 * The input event `eventIndex` of an onTrigger section started with, for a body
 * that starts over without its log. A later event took what the section's last
 * input park before the body's `ChildSpawned` at `spawnSeq` received.
 */
function onTriggerEventInput(
  stepId: string,
  log: readonly WorkflowEvent[],
  eventIndex: number,
  spawnSeq: number,
): OnTriggerEventInput {
  if (eventIndex === 0) return { from: "trigger" };
  let inputAwait: string | undefined;
  for (const event of log) {
    if (
      event.seq < spawnSeq &&
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      controlParkKindOf(event) === "input"
    ) {
      inputAwait = event.signalName;
    }
  }
  for (const event of log) {
    if (
      inputAwait !== undefined &&
      event.seq < spawnSeq &&
      event.kind === "SignalReceived" &&
      event.signalName === inputAwait
    ) {
      return { from: "input", payload: event.payload };
    }
  }
  throw new Error(
    `onTrigger ${stepId} resume: the body of event ${String(eventIndex)} lost its log, and the log holds no input that started that event`,
  );
}

/**
 * Recover an input re-arm whose next trigger was delivered but whose body spawn
 * had not yet committed at the crash. After a body completes, the container
 * re-arms an `input` park for event N+1; when that park's `SignalReceived`
 * landed (moving the container to `in-flight` and stripping its
 * `awaitingSignal`) but `ChildSpawned` N+1 was not written, the delivered
 * trigger survives only in the log. Return its payload so the resume advances
 * to N+1 instead of re-parking and dropping it.
 *
 * The seq DISCRIMINATOR is load-bearing: the input re-arm await must be NEWER
 * than the highest `ChildSpawned` for this container. An input await OLDER than
 * that belongs to an already-spawned event, and advancing on its
 * already-consumed trigger would double-spawn the next event.
 */
function recoverDeliveredInput(
  stepId: string,
  log: readonly WorkflowEvent[],
): { payload: unknown } | undefined {
  let maxChildSpawnedSeq = -1;
  for (const event of log) {
    if (
      event.kind === "ChildSpawned" &&
      event.stepId === stepId &&
      event.seq > maxChildSpawnedSeq
    ) {
      maxChildSpawnedSeq = event.seq;
    }
  }
  let lastInputAwait: { name: string; seq: number } | undefined;
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      controlParkKindOf(event) === "input"
    ) {
      lastInputAwait = { name: event.signalName, seq: event.seq };
    }
  }
  if (lastInputAwait === undefined) return undefined;
  if (lastInputAwait.seq <= maxChildSpawnedSeq) return undefined;
  let payload: unknown;
  let found = false;
  for (const event of log) {
    if (
      event.kind === "SignalReceived" &&
      event.signalName === lastInputAwait.name
    ) {
      payload = event.payload;
      found = true;
    }
  }
  if (!found) return undefined;
  return { payload };
}

/**
 * The loop's iteration-failure policy, defaulting an absent field to `"end"`.
 * One read for the replay walk and the post-drive check so they cannot drift.
 * Absent stays off the primitive; this is the only place that fills it in.
 */
function iterationFailurePolicyOf(primitive: LoopPrimitive): BodyFailurePolicy {
  return primitive.onIterationFailure ?? "end";
}

/**
 * One iteration of the replay walk, without `while` or `carry`. `runLoop`
 * still threads input on `completed`. A classifier uses the same cursor to
 * name the frontier child, including a tolerated failure it must skip.
 */
export type LoopIterationCursor =
  | { readonly kind: "completed" }
  | { readonly kind: "tolerated" }
  | {
      readonly kind: "terminal";
      readonly terminalStatus: "failed" | "cancelled";
    }
  | { readonly kind: "frontier" };

export function loopIterationCursor(
  state: RunState,
  runId: string,
  loopId: string,
  iteration: number,
  policy: BodyFailurePolicy,
): LoopIterationCursor {
  if (isIterationDone(state, runId, loopId, iteration)) {
    return { kind: "completed" };
  }
  const child = state.children.get(loopBodyRunId(runId, loopId, iteration));
  const step = state.steps.get(scopedStepId(loopId, iteration));
  if (
    child?.terminalStatus === "failed" &&
    child.abortedTeardown !== true &&
    policy === "tolerate" &&
    step?.phase !== "completed"
  ) {
    return { kind: "tolerated" };
  }
  const terminalStatus = endingBodyStatus(
    child?.terminalStatus,
    policy,
    child?.abortedTeardown === true,
  );
  if (terminalStatus !== undefined) {
    return { kind: "terminal", terminalStatus };
  }
  return { kind: "frontier" };
}

function isIterationDone(
  state: RunState,
  runId: string,
  loopId: string,
  iteration: number,
): boolean {
  const child = state.children.get(loopBodyRunId(runId, loopId, iteration));
  const step = state.steps.get(scopedStepId(loopId, iteration));
  // Completed only. Any other terminal child plus a completed scoped step is
  // the crash window where StepCompleted landed before the failure throw, and
  // replaying it as a success would continue a loop that had already failed.
  return child?.terminalStatus === "completed" && step?.phase === "completed";
}

function findStepInputRef(
  log: readonly WorkflowEvent[],
  stepId: string,
): string | undefined {
  for (const event of log) {
    if (event.kind === "StepStarted" && event.stepId === stepId) {
      return event.input.ref;
    }
  }
  return undefined;
}

async function resolveIterationInput(
  env: WorkflowRuntimeEnv,
  log: readonly WorkflowEvent[],
  stepId: string,
): Promise<unknown> {
  const ref = findStepInputRef(log, stepId);
  if (ref === undefined) {
    throw new Error(`loop resume: no StepStarted input for ${stepId}`);
  }
  return env.blobs.resolveRef(ref);
}

async function resolveIterationOutput(
  env: WorkflowRuntimeEnv,
  log: readonly WorkflowEvent[],
  stepId: string,
): Promise<unknown> {
  for (const event of log) {
    if (event.kind === "StepCompleted" && event.stepId === stepId) {
      return env.blobs.resolveRef(event.output.ref);
    }
  }
  throw new Error(`loop resume: no StepCompleted output for ${stepId}`);
}

/**
 * Prune the not-taken branch of a completed loop with skip sentinels,
 * BEFORE the loop's own StepCompleted lands, so the scheduler only ever
 * hands back the live side. Converged -> the normal `after`-dependents
 * run and `onExhausted` is pruned; exhausted -> `onExhausted` runs and
 * the normal dependents are pruned. `onExhausted` names the loop in its
 * own `after` (enforced at definition time), so it is excluded from the
 * normal-dependent set here.
 */
async function routeLoopOutcome(
  run: RunContext,
  primitive: LoopPrimitive,
  outcome: "converged" | "exhausted",
  abort: AbortSignal,
): Promise<void> {
  const toSkip = outcomeBranchClosure(
    run.definition,
    primitive.id,
    primitive.onExhausted,
    outcome === "exhausted",
  );
  const sentinel = { skipped: true, loopId: primitive.id, outcome };
  await emitSkipClosure(run, toSkip, sentinel, abort);
}

function computeBackoff(
  retry: { initialBackoffMs: number; maxBackoffMs?: number } | undefined,
  attempt: number,
): number {
  if (!retry) return 0;
  const cap = retry.maxBackoffMs ?? Number.MAX_SAFE_INTEGER;
  return Math.min(retry.initialBackoffMs * 2 ** (attempt - 1), cap);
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

/**
 * Publish a childWorkflow step failure that landed while a sibling may
 * still be parked. Those commits are buffered, and the parked sibling
 * has already passed its segment boundary, so nothing later flushes
 * them. The supervisor reads the durable log.
 */
async function flushParkedChildWorkflowFailure(
  run: RunContext,
  kind: Primitive["kind"],
): Promise<void> {
  const { env, runId } = run;
  if (kind !== "childWorkflow") return;
  await flush(env, runId);
}

type ChildWorkflowResumePlan =
  | { kind: "fresh"; stepStarted: boolean }
  | {
      kind: "reattach";
      childRunId: string;
      relays: ChildRelay[];
      seed: boolean;
    }
  | {
      kind: "terminal";
      childRunId: string;
      terminalStatus: TerminalRunPhase;
    };

function recordedChildSpawn(
  parentLog: readonly WorkflowEvent[],
  state: RunState,
  stepId: string,
  definitionRef: string,
):
  | {
      childRunId: string;
      terminalStatus: TerminalRunPhase | undefined;
    }
  | undefined {
  const spawned: Extract<WorkflowEvent, { kind: "ChildSpawned" }>[] = [];
  for (const event of parentLog) {
    if (event.kind === "ChildSpawned" && event.stepId === stepId) {
      spawned.push(event);
    }
  }
  if (spawned.length > 1) {
    throw new Error(
      `childWorkflow ${stepId} has ${String(spawned.length)} ChildSpawned events`,
    );
  }
  const logged = spawned[0];
  const fromState: {
    childRunId: string;
    terminalStatus: TerminalRunPhase | undefined;
  }[] = [];
  for (const child of state.children.values()) {
    if (child.spawnedBy !== stepId) continue;
    fromState.push({
      childRunId: child.childRunId,
      terminalStatus: child.terminalStatus,
    });
  }
  if (fromState.length > 1) {
    throw new Error(
      `childWorkflow ${stepId} has ${String(fromState.length)} child records`,
    );
  }
  const recorded = fromState[0];
  if (logged === undefined && recorded === undefined) return undefined;
  if (logged === undefined || recorded === undefined) {
    throw new Error(
      `childWorkflow ${stepId} child record disagrees with the log`,
    );
  }
  if (logged.childRunId !== recorded.childRunId) {
    throw new Error(
      `childWorkflow ${stepId} child run ${logged.childRunId} disagrees with state child ${recorded.childRunId}`,
    );
  }
  if (logged.childDefinitionRef !== definitionRef) {
    throw new Error(
      `childWorkflow ${stepId} was spawned as ${logged.childDefinitionRef}, not ${definitionRef}`,
    );
  }
  return {
    childRunId: logged.childRunId,
    terminalStatus: recorded.terminalStatus,
  };
}

async function planChildWorkflowResume(
  env: WorkflowRuntimeEnv,
  stepId: string,
  childStepPathPrefix: readonly string[],
  definitionRef: string,
  prior: RunState,
  parentLog: readonly WorkflowEvent[],
): Promise<ChildWorkflowResumePlan> {
  const step = prior.steps.get(stepId);
  const recorded = recordedChildSpawn(parentLog, prior, stepId, definitionRef);
  if (step === undefined) {
    if (recorded !== undefined) {
      throw new Error(
        `childWorkflow ${stepId} has child run ${recorded.childRunId} but the spawn step is not in state`,
      );
    }
    return { kind: "fresh", stepStarted: false };
  }
  if (step.phase !== "in-flight" && step.phase !== "awaiting-signal") {
    throw new Error(
      `childWorkflow ${stepId} cannot resume from phase ${step.phase}`,
    );
  }
  if (recorded === undefined) {
    if (step.phase === "awaiting-signal") {
      throw new Error(
        `childWorkflow ${stepId} is awaiting a signal with no child run`,
      );
    }
    return { kind: "fresh", stepStarted: true };
  }
  if (recorded.terminalStatus !== undefined) {
    return {
      kind: "terminal",
      childRunId: recorded.childRunId,
      terminalStatus: recorded.terminalStatus,
    };
  }
  const childLog = await env.repoStore.read(recorded.childRunId);
  if (childLog.length === 0) {
    if (step.phase === "awaiting-signal") {
      throw new Error(
        `childWorkflow ${stepId} is awaiting a signal but child run ${recorded.childRunId} has an empty log`,
      );
    }
    return {
      kind: "reattach",
      childRunId: recorded.childRunId,
      relays: [],
      seed: false,
    };
  }
  const childState = resumeFromLog(recorded.childRunId, childLog);
  const childPhase = childState.phase;
  if (
    childPhase === "completed" ||
    childPhase === "failed" ||
    childPhase === "cancelled"
  ) {
    return {
      kind: "terminal",
      childRunId: recorded.childRunId,
      terminalStatus: childPhase,
    };
  }
  return {
    kind: "reattach",
    childRunId: recorded.childRunId,
    relays: await loadPlannedRelays(
      env,
      `childWorkflow ${stepId}`,
      recorded.childRunId,
      childStepPathPrefix,
      childState,
      planChildRelays(
        `childWorkflow ${stepId}`,
        stepId,
        recorded.childRunId,
        parentLog,
        prior,
        childLog,
        childState,
        env.clock().getTime(),
        childSpawnSeq(parentLog, recorded.childRunId),
        "fail",
      ),
    ),
    seed: true,
  };
}

async function runChildWorkflow(
  run: RunContext,
  primitive: ChildWorkflowPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const { env, runId: parentRunId, lineage } = run;
  // Bound the spawn chain BEFORE committing StepStarted/ChildSpawned. A
  // reject here lands a clean StepFailed on this spawn step (runPrimitiveSafe
  // synthesizes it) and never writes a phantom child-run log. The child runs
  // one rung deeper; the ceiling is tree-wide (threaded from this run).
  const childDepth = lineage.depth + 1;
  const childStepPathPrefix = [...lineage.stepPathPrefix, primitive.id];
  assertSpawnDepthWithinLimit(
    childDepth,
    primitive.id,
    lineage.maxChildSpawnDepth,
  );
  // Post-extraction the child definition is the internal `{ ref }` handle: the
  // deploy step lifts the authored inline child to a standalone definition and
  // the host resolves it from an in-memory closure map keyed by this ref. An
  // inline child reaching the runtime is a deploy-step bug -- the same
  // contract `runOnTrigger` enforces on its body.
  if (!("ref" in primitive.definition)) {
    throw new Error(
      `childWorkflow ${primitive.id} reached the runtime with an inline ` +
        `definition; the deploy step must lift the child to an internal ref`,
    );
  }
  const definitionRef = primitive.definition.ref;
  // Plan before spawn. An approval the parent never proxied has no snapshot
  // in the log, and emitting a fresh one would throw after the child was
  // already reattached. A child the parent already closed is finished from
  // that record and is not spawned again.
  const prior = await reloadState(env, parentRunId);
  const parentLog = [...(await env.repoStore.read(parentRunId))];
  const plan = await planChildWorkflowResume(
    env,
    primitive.id,
    childStepPathPrefix,
    definitionRef,
    prior,
    parentLog,
  );
  let childRunId: string;
  let child: { terminalStatus: TerminalRunPhase } | undefined;
  if (plan.kind === "terminal") {
    childRunId = plan.childRunId;
    child = { terminalStatus: plan.terminalStatus };
  } else {
    const childInput =
      primitive.input !== undefined
        ? evaluate(primitive.input, selectorCtx)
        : null;
    if (plan.kind === "fresh") {
      // A StepStarted with no ChildSpawned is a crash before the spawn
      // record. Keep that step and allocate a new child id. The first
      // visit emits StepStarted, then ChildSpawned, before the spawner
      // runs, so a cancel sweep can find the child.
      if (!plan.stepStarted) {
        await emitStepStarted(run, primitive.id, {
          definitionRef,
          input: childInput,
          ...(primitive.drainBehavior !== undefined
            ? { drainBehavior: primitive.drainBehavior }
            : {}),
        });
      }
      childRunId = env.newId("run");
      const spawned: EventDraft = {
        kind: "ChildSpawned",
        at: env.clock().toISOString(),
        stepId: primitive.id,
        childRunId,
        childDefinitionRef: definitionRef,
      };
      await commitBuffered(env, parentRunId, spawned);
      // Segment boundary: the parent is about to hand off to and AWAIT a
      // sub-run (which commits its own events -- including its terminal --
      // to the same workflow-run repo while this await blocks). Flush the
      // parent's buffered pre-spawn events (RunStarted .. ChildSpawned) to
      // durable storage BEFORE the child runs so the parent's audit log
      // records the spawn ahead of any child-side work and a concurrent
      // cancel sweep iterating state.children finds the child to cascade
      // against -- the exact invariant the ChildSpawned-before-spawn
      // ordering above exists to uphold. Without this flush the parent's
      // RunStarted would not become durable until the parent's own
      // terminal, so its runs/<parentRunId>/ subtree would materialize
      // AFTER its children's.
      await flush(env, parentRunId);
    } else {
      childRunId = plan.childRunId;
    }
    const childEvents =
      plan.kind === "reattach" && plan.seed
        ? [...(await env.repoStore.read(childRunId))]
        : [];
    // The signal handed to the spawner is a controller this drive can abort
    // without aborting the parent run. The step abort is bridged onto it, so
    // a parent cancel still tears the child down. A throw while the child is
    // parked aborts that controller and drains the handle before the parent
    // log records the child closed. Without the drain, ChildCompleted would
    // say the child failed while its steps were still running.
    const childAbort = new AbortController();
    const detachChildAbort = bridgeAbort(abort, () => {
      childAbort.abort();
    });
    let handle: SuspendableChildHandle | undefined;
    try {
      try {
        const spawnedHandle = await env.spawnChild({
          definitionRef,
          childRunId,
          input: childInput,
          parentRunId,
          parentStepId: primitive.id,
          signal: childAbort.signal,
          depth: childDepth,
          maxChildSpawnDepth: lineage.maxChildSpawnDepth,
          stepPathPrefix: childStepPathPrefix,
          ...(childEvents.length > 0 ? { resumeFromEvents: childEvents } : {}),
        });
        handle = spawnedHandle;
        let terminalStatus: TerminalRunPhase | undefined;
        if (plan.kind === "reattach") {
          for (const relay of plan.relays) {
            const driven = await drivePlannedChildRelay(
              run,
              primitive.id,
              spawnedHandle,
              relay,
              childAbort.signal,
              "name",
            );
            if (driven.kind === "terminal") {
              terminalStatus = driven.terminalStatus;
              break;
            }
            if (driven.kind !== "held") {
              throw new Error(
                `childWorkflow ${primitive.id} resume relay returned ${driven.kind}; a held relay does not read the queue`,
              );
            }
          }
        }
        if (terminalStatus === undefined) {
          let pending: ChildDriveResult | undefined;
          for (;;) {
            const bodyEvent =
              pending ??
              (await waitIdle((resume) => spawnedHandle.next(resume)));
            pending = undefined;
            if (bodyEvent.kind === "terminal") {
              terminalStatus = bodyEvent.terminalStatus;
              break;
            }
            if (bodyEvent.kind === "held") {
              throw new Error(
                `childWorkflow ${primitive.id} drive held a park; this drive reads the queue`,
              );
            }
            if (bodyEvent.kind === "park") {
              pending = await awaitChildPark(
                run,
                primitive.id,
                spawnedHandle,
                bodyEvent.park.correlationId,
                bodyEvent.park.approvalSnapshot,
                childAbort.signal,
              );
              continue;
            }
            if (
              bodyEvent.timeout === undefined &&
              !env.hasUpstreamSignalResolver
            ) {
              throw new Error(
                unanswerableParkMessage(primitive.id, bodyEvent.name),
              );
            }
            pending = await driveContainerSignalRelay(
              run,
              primitive.id,
              spawnedHandle,
              bodyEvent.name,
              "name",
              childAbort.signal,
              "park-release",
              bodyEvent.timeout,
            );
          }
        }
        if (terminalStatus === undefined) {
          throw new Error(
            `childWorkflow ${primitive.id} drive ended without a terminal`,
          );
        }
        child = { terminalStatus };
      } catch (cause) {
        if (isHostStopped(cause) || env.hostStop?.aborted) {
          await waitChildDetached(handle);
          rethrowIfHostStopped(env, cause);
        }
        await closeFailedChild(run, childRunId, childAbort, handle);
        throw cause;
      }
    } finally {
      detachChildAbort();
    }
  }
  if (child === undefined) {
    throw new Error(
      `childWorkflow ${primitive.id} drive ended without a terminal`,
    );
  }
  await emitChildCompleted(run, childRunId, child.terminalStatus, undefined);
  if (child.terminalStatus !== "completed") {
    // A child run that ended `failed` or `cancelled` propagates to
    // the parent step as a failure. The runtime is the layer with
    // enough information to know the child did not succeed; pushing
    // the decision to a downstream gate makes the gating mandatory
    // and silent-if-forgotten. runPrimitiveSafe's catch lands the
    // StepFailed when the throw bubbles out of this runner.
    throw new ChildWorkflowFailedError(
      `child run ${childRunId} (${definitionRef}) ended ${child.terminalStatus}`,
      child.terminalStatus,
    );
  }
  const output = { childRunId, terminalStatus: child.terminalStatus };
  // Wrap the success terminalization so a durable-store failure while pruning
  // the handler branch or committing StepCompleted is distinguishable from a
  // child failure in runPrimitiveSafe -- the child already completed, so it
  // must land a bare failure, not route or retry.
  try {
    // Mirror runStep's success terminal, buffered like every child
    // completion: the prune and the StepCompleted enter the buffer together,
    // so whichever flush lands one lands both.
    const { ref } = await env.blobs.recordOutput(primitive.id, 1, output);
    await commitBufferedFrom(
      env,
      parentRunId,
      await buildSuccessTerminal(
        run,
        primitive.id,
        primitive.onFailure,
        1,
        ref,
      ),
    );
  } catch (termCause) {
    throw new SuccessTerminalizationError(termCause);
  }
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
