// Keep host-specific behavior in the environment so runLocal and the
// workflow child exercise the same execution and recovery code.

import {
  hashDefinition,
  type Primitive,
  RUN_ID_PATTERN,
  type WorkflowDefinition,
} from "../definition/index";
import type { SelectorContext } from "./selectors";
import { hasFailedStep, isRunDone, nextSchedulable } from "./dag";
import {
  commit as commitDurable,
  commitBuffered,
  commitBufferedFrom,
  dropChain,
  type EventDraft,
  flushFailureCause,
  onRunFlushFailure,
  reloadState,
  whenRunDurable,
} from "./commit-chain";
import type { RunResult, RuntimeWorkflowRun, WorkflowRuntimeEnv } from "./env";
import { type DrainController, shouldAbortForDrain } from "./drain";
import { bridgeAbort } from "./abort-bridge";
import { beginWork, waitIdle } from "./activity";
import { resolveMaxChildSpawnDepth } from "./child-depth";
import {
  isHostStopped,
  rethrowIfHostStopped,
  throwIfHostStopped,
  WorkflowHostStoppedError,
} from "./errors";
import {
  type ConsumedMailIdentity,
  isTerminalRunPhase,
  isTerminalStepPhase,
  type RunStarted,
  type RunState,
  TransitionError,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import { skipUnroutedHandlerBranches } from "./branch";
import {
  buildResultFromLog,
  childCancelEvents,
  emitChildCancelCascade,
  readStepOutputs,
  runResult,
  settleCancelling,
  settleThrownBody,
} from "./run-terminal";
import { runPrimitiveSafe } from "./primitive";
import {
  restoreRoutedOutputs,
  seedLog,
  settleCrashedInvocations,
} from "./recovery";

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
