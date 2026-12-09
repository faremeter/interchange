// The single runtime body.
//
// `runtimeRun` is the only entry point both `runLocal` and the
// future child-process entry point invoke. The body switches on env
// keys -- never on which host process it is running in. An explicit
// source-level test in `run.test.ts` asserts that this file contains
// no environment-shaped discriminator references; the discipline lets
// us swap the env implementations underneath without re-validating the
// body.

import type { StepPlace } from "@intx/types";
import { correlationIdFromSignalName, signalName } from "@intx/types/signals";
import type {
  ApprovalSnapshot,
  ControlParkKind,
} from "@intx/types/tool-execution";

import type {
  ActionPrimitive,
  AwaitSignalPrimitive,
  BodyFailurePolicy,
  ChildWorkflowPrimitive,
  EscalationPrimitive,
  GatePrimitive,
  LoopPrimitive,
  MapPrimitive,
  OnTriggerPrimitive,
  Primitive,
  SleepPrimitive,
  StepPrimitive,
  WorkflowDefinition,
} from "../definition/index";
import {
  downstreamClosure,
  hashDefinition,
  onFailureOf,
  RUN_ID_PATTERN,
} from "../definition/index";
import {
  evaluate,
  resolveStepInference,
  type SelectorContext,
} from "./selectors";
import {
  hasFailedStep,
  isCrashedInvocationStep,
  isRunDone,
  nextSchedulable,
  resumeResidualOf,
  type StepKindLookup,
} from "./dag";
import {
  commit as commitDurableToChain,
  commitBuffered as commitBufferedToChain,
  commitBufferedFrom as commitBufferedFromChain,
  commitFrom as commitDurableFromChain,
  dropChain,
  flushChain,
  isRepoWriteFailure,
  flushFailureCause,
  isRunFlushFailure,
  markRepoWriteFailure,
  whenRunFlushFails,
  whenRunDurable,
  reloadState as reloadStateInChain,
  runAfterDiscardingBuffer,
} from "./commit-chain";
import type {
  ParkedApprovalOp,
  RunResult,
  RuntimeWorkflowRun,
  SpawnSuspendableChild,
  SuspendableChildHandle,
  WorkflowPark,
  WorkflowRuntimeEnv,
} from "./env";
import { shouldAbortForDrain } from "./drain";
import { bridgeAbort } from "./abort-bridge";
import { beginWork, createIdleWait, type IdleWait, waitIdle } from "./activity";
import {
  assertSpawnDepthWithinLimit,
  resolveMaxChildSpawnDepth,
} from "./child-depth";
import {
  EphemeralResumeSeedError,
  RuntimeResumeUnsupportedError,
  StepOutcomeCommitError,
  WorkflowHostStoppedError,
} from "./errors";
import { loopBodyRunId, scopedStepId, sectionBodyRunId } from "./step-scope";
import { inlineBodyRef } from "../inline-body-ref";
import { findParkedApprovalSnapshot, parkedStepPlace } from "./parked-approval";
import {
  applyEvent,
  controlParkKindOf,
  decideTerminalRunFlip,
  emptyState,
  isApprovalPark,
  isTerminalRunPhase,
  isTerminalStepPhase,
  resumeFromLog,
  TransitionError,
  type ConsumedMailIdentity,
  type RunStarted,
  type RunState,
  type StepFailed,
  type WorkflowEvent,
} from "../state-machine/index";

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
   * Pre-existing event log to resume from. The runtime re-applies the
   * log via `resumeFromLog` and continues from the resulting state.
   *
   * Resume is supported for seed logs that are either
   * complete-or-cancelled or aligned on step boundaries -- every
   * non-terminal entry in `state.steps` must be schedulable by the
   * DAG's `nextSchedulable` set. The resumable carve-outs on top of the
   * step-boundary base are: an in-flight `loop` container (runLoop
   * re-derives its cursor), an `awaitSignal` step still `awaiting-signal`
   * (runAwaitSignal re-parks on the signal channel for a signal delivered
   * later), and an `awaitSignal` step left `in-flight` by a mover -- a
   * received signal or, for a timed gate, a fired timeout -- which
   * runAwaitSignal reconstructs from the log to complete (or, on timeout,
   * route or fail) without parking (the crash-after-move-before-StepCompleted
   * window). A seed log whose tail leaves an invocation-boundary step -- an
   * agent `step` or a deterministic `action` -- `in-flight` is a crash
   * mid-invocation: the runtime settles it as a terminal `StepFailed`
   * (at-most-once refusal) instead of re-invoking it. A step left
   * `awaiting-timer`, mid-`map`, or otherwise `in-flight` with no
   * resumable carve-out stays unsupported and surfaces as
   * `RuntimeResumeUnsupportedError`. A `childWorkflow` spawn step is one
   * of the carve-outs.
   *
   * When omitted, the runtime reduces canonical state from the durable
   * log for `runId`: an empty log starts fresh and emits `RunStarted`;
   * a non-terminal log is adopted and driven to terminal -- the same
   * recovery the seed path performs, for a seedless recovery call; an
   * already-terminal log is returned as-is without
   * re-driving.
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
 * `RuntimeRunOptions` with the run's depth and step path prefix resolved by
 * `runtimeRun`.
 */
type ResolvedRunOptions = RuntimeRunOptions & {
  depth: number;
  stepPathPrefix: readonly string[];
};

/**
 * Run a workflow against a `WorkflowRuntimeEnv`. The function is the
 * single runtime body invoked by both `runLocal` and the (future)
 * child-process entry point.
 *
 * Resume contract: recovery runs against canonical state, whether it
 * arrived as an `options.resumeFromEvents` seed or was reduced from a
 * durable log this call adopts (a seedless recovery call). A supplied seed log
 * must satisfy two constraints:
 *
 *   1. The env's `BlobSubstrate` either holds the blob: refs the seed
 *      log references, or is durable enough that the refs are
 *      resolvable by the same substrate that minted them. The
 *      `runLocal` in-memory substrate is `ephemeral` and starts empty
 *      per instance; resume against a fresh one with a seed log that
 *      contains blob: refs fails fast with a targeted error.
 *   2. The seed log is either complete-or-cancelled, aligned on step
 *      boundaries, or left in one of the resumable carve-outs: an
 *      in-flight `loop` container, or an `awaitSignal` step (still
 *      `awaiting-signal`, or `in-flight` from a received signal or a
 *      fired timeout). An invocation-boundary step -- an agent `step`
 *      or a deterministic `action` -- left `in-flight` is a crash
 *      mid-invocation and settles as a terminal `StepFailed` rather
 *      than re-invoking. A step left `awaiting-timer`, mid-`map`, or
 *      otherwise `in-flight` is unsupported. A `childWorkflow` left
 *      `in-flight` or `awaiting-signal` is a carve-out: resume reattaches
 *      the child from its log. The runtime body has no surface for
 *      re-arming the timer scheduler entry or the inner-map iteration
 *      state from the log alone, so those throw
 *      `RuntimeResumeUnsupportedError`. That throw is recorded as
 *      `RunFailed`, and the run is terminal.
 */
export function runtimeRun(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  options: RuntimeRunOptions = {},
): RuntimeWorkflowRun {
  // A spawned run's seam always passes the run's place in its run tree. Only
  // a top-level run omits it, so the top-level values are resolved here.
  const resolved: ResolvedRunOptions = {
    ...options,
    depth: options.depth ?? 0,
    stepPathPrefix: options.stepPathPrefix ?? [],
  };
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
  const cancelController = new AbortController();
  // A local teardown aborts the run's own controller directly -- no durable
  // `CancelRequested`, so the run fails (a parked/in-flight step aborts to
  // `StepFailed` -> `RunFailed`) rather than cancelling. See
  // `RuntimeRunOptions.localAbort`.
  if (options.localAbort !== undefined) {
    bridgeAbort(options.localAbort, () => {
      cancelController.abort();
    });
  }
  const started = Promise.withResolvers<boolean>();
  const markStarted = (committed: boolean) => {
    started.resolve(committed);
  };
  const completePromise = executeRun(
    definition,
    env,
    runId,
    cancelController,
    resolved,
    markStarted,
  );
  const settled = () => {
    markStarted(false);
  };
  void completePromise.then(settled, settled);
  return {
    runId,
    started: started.promise,
    complete: completePromise,
    async cancel(origin, reason) {
      // Route through `commit` so cancel races against in-flight
      // primitive commits cannot collide on seq numbers. The
      // pre-lock check returns immediately when the run is already
      // terminal; the under-lock try/catch absorbs the narrow race
      // where the run terminates between the pre-lock read and the
      // commit so a late cancel surfaces as a no-op regardless of
      // which side of the lock the terminal transition landed on.
      const live = await reloadState(env, runId);
      if (isTerminalRunPhase(live.phase)) return;
      const event: WorkflowEvent = {
        kind: "CancelRequested",
        seq: live.lastSeq + 1,
        at: env.clock().toISOString(),
        reason,
        origin,
      };
      try {
        // The control-plane cancel is out-of-band relative to the run
        // body's segment buffer; persist it immediately so the run
        // body's loop observes a durable `CancelRequested` and a crash
        // mid-cancel does not lose the request. `commitDurable` flushes
        // any pending run-body buffer first, keeping the durable tip
        // contiguous.
        await commitDurable(env, runId, event);
        // Emit ChildCancelRequested for any live children before the
        // abort listener fires. Without this here, the parent's main
        // loop might settle the spawn step (the child terminates
        // first via its own cancellation cascade) before the
        // ChildCancelRequested event for the *parent* log is
        // emitted, leaving the log without a record that the parent
        // ever asked the child to cancel. The cascade is idempotent
        // -- a second pass in the cancelling block or post-loop
        // skips children whose cancelRequested flag is set.
        const afterCancel = await reloadState(env, runId);
        await emitChildCancelCascade(env, runId, afterCancel);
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
        await emitChildCancelCascade(env, runId, await reloadState(env, runId));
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
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  cancelController: AbortController,
  options: ResolvedRunOptions,
  onStarted: (committed: boolean) => void,
): Promise<RunResult> {
  const endWork = beginWork();
  try {
    return await executeRunBody(
      definition,
      env,
      runId,
      cancelController,
      options,
      onStarted,
    );
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    // The body escaped. A nested `commitDurable` would wait on this
    // settlement forever, so the terminal event is appended directly
    // once the chain's current link finishes and the pending buffer
    // is discarded. The buffer is what a folding read just rejected.
    return await settleThrownBody(env, runId, cause);
  } finally {
    // Always drop the per-runId commit chain entry, even on a thrown
    // body, so long-running processes accumulating many workflows do
    // not hold dead promise chains for runs that crashed during
    // resume seeding or a stall guard.
    dropChain(runId);
    options.onSettle?.();
    endWork();
  }
}

function isHostStopped(cause: unknown): cause is WorkflowHostStoppedError {
  return cause instanceof WorkflowHostStoppedError;
}

function throwIfHostStopped(env: Pick<WorkflowRuntimeEnv, "hostStop">): void {
  if (env.hostStop?.aborted) {
    throw new WorkflowHostStoppedError();
  }
}

function rethrowIfHostStopped(
  env: Pick<WorkflowRuntimeEnv, "hostStop">,
  cause: unknown,
): void {
  if (isHostStopped(cause)) throw cause;
  if (env.hostStop?.aborted) {
    throw new WorkflowHostStoppedError("workflow host stopped", { cause });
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
  const onAbort = (): void => {
    if (!controller.signal.aborted) controller.abort();
  };
  const detachOuter = bridgeAbort(abort, onAbort);
  const detachHostStop = bridgeAbort(hostStop, onAbort);
  return {
    signal: controller.signal,
    dispose: () => {
      detachOuter();
      detachHostStop();
    },
  };
}

async function waitChildDetached(
  handle: SuspendableChildHandle | undefined,
): Promise<void> {
  if (handle === undefined) return;
  try {
    for (;;) {
      const event = await waitIdle((resume) => handle.next(resume));
      if (event.kind === "terminal") return;
    }
  } catch {
    // Expected once the child detaches on hostStop or settles with an error.
  }
}

function thrownMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

async function durableState(
  env: WorkflowRuntimeEnv,
  runId: string,
): Promise<RunState> {
  return resumeFromLog(runId, await env.repoStore.read(runId));
}

function rethrowOriginal(cause: unknown, failure: unknown): never {
  throw new Error(thrownMessage(cause), { cause: failure });
}

/**
 * Child-cancel cascade plus `RunCancelled`, applied in memory. The
 * caller appends the batch itself. `commit` from inside the settlement
 * link waits on that link.
 */
function cancellingTerminalEvents(
  state: RunState,
  at: string,
): { events: WorkflowEvent[]; next: RunState } {
  const events: WorkflowEvent[] = [];
  let current = state;
  for (const [childRunId, childState] of state.children) {
    if (childState.cancelRequested) continue;
    if (childState.terminalStatus !== undefined) continue;
    const event: WorkflowEvent = {
      kind: "ChildCancelRequested",
      seq: current.lastSeq + 1,
      at,
      childRunId,
    };
    current = applyEvent(current, event);
    events.push(event);
  }
  const cancelled: WorkflowEvent = {
    kind: "RunCancelled",
    seq: current.lastSeq + 1,
    at,
  };
  current = applyEvent(current, cancelled);
  events.push(cancelled);
  return { events, next: current };
}

/**
 * The log is already terminal. Strict output resolution can still
 * throw. Discovery skips a terminal log, so that throw would leave
 * the host without the event. Unreadable outputs are omitted.
 */
async function resultFromDurableTerminal(
  env: WorkflowRuntimeEnv,
  runId: string,
  state: RunState,
): Promise<RunResult> {
  try {
    return await buildResultFromLog(env, runId, state);
  } catch {
    const events = await env.repoStore.read(runId);
    const outputs: Record<string, unknown> = {};
    for (const event of events) {
      if (event.kind !== "StepCompleted") continue;
      try {
        outputs[event.stepId] = await env.blobs.resolveRef(event.output.ref);
      } catch {
        // This output is unreadable. Omit it.
      }
    }
    return {
      runId,
      terminalStatus: decideTerminalRunFlip(state.phase),
      outputs,
      events,
    };
  }
}

async function appendEvents(
  env: WorkflowRuntimeEnv,
  runId: string,
  events: readonly WorkflowEvent[],
  next: RunState,
  cause: unknown,
  settleCancelling = true,
): Promise<RunResult> {
  try {
    await env.repoStore.appendBatch(runId, events);
  } catch (failure) {
    const again = await durableState(env, runId);
    if (isTerminalRunPhase(again.phase)) {
      return resultFromDurableTerminal(env, runId, again);
    }
    // A cancel written on the supervisor store can land while this
    // append is in flight. The phase is then `cancelling` and nothing
    // in the body is left to record `RunCancelled`. One attempt does.
    // That attempt appends with `settleCancelling` false, so a second
    // failure rejects instead of recursing for as long as the store
    // keeps failing.
    if (settleCancelling && again.phase === "cancelling") {
      return appendCancellingTerminal(env, runId, again, cause);
    }
    rethrowOriginal(cause, failure);
  }
  return resultFromDurableTerminal(env, runId, next);
}

async function appendRunFailed(
  env: WorkflowRuntimeEnv,
  runId: string,
  state: RunState,
  cause: unknown,
): Promise<RunResult> {
  const at = env.clock().toISOString();
  const failed: WorkflowEvent = {
    kind: "RunFailed",
    seq: state.lastSeq + 1,
    at,
    error: { message: thrownMessage(cause) },
  };
  let next: RunState;
  try {
    next = applyEvent(state, failed);
  } catch (failure) {
    const again = await durableState(env, runId);
    if (isTerminalRunPhase(again.phase)) {
      return resultFromDurableTerminal(env, runId, again);
    }
    if (again.phase === "cancelling") {
      return appendCancellingTerminal(env, runId, again, cause);
    }
    rethrowOriginal(cause, failure);
  }
  return appendEvents(env, runId, [failed], next, cause);
}

async function appendCancellingTerminal(
  env: WorkflowRuntimeEnv,
  runId: string,
  state: RunState,
  cause: unknown,
): Promise<RunResult> {
  const at = env.clock().toISOString();
  let built: { events: WorkflowEvent[]; next: RunState };
  try {
    built = cancellingTerminalEvents(state, at);
  } catch (failure) {
    const again = await durableState(env, runId);
    if (isTerminalRunPhase(again.phase)) {
      return resultFromDurableTerminal(env, runId, again);
    }
    rethrowOriginal(cause, failure);
  }
  return appendEvents(env, runId, built.events, built.next, cause, false);
}

async function settleThrownBody(
  env: WorkflowRuntimeEnv,
  runId: string,
  cause: unknown,
): Promise<RunResult> {
  // The store rejected the write. The durable prefix is what recovery
  // adopts; appending RunFailed here would hide that crash. A seeded
  // resume that names blob refs on an ephemeral substrate is the same
  // kind of refusal: the seed is still runnable once those blobs are
  // present.
  if (isRepoWriteFailure(cause) || cause instanceof EphemeralResumeSeedError) {
    throw cause;
  }
  return runAfterDiscardingBuffer(runId, async () => {
    const state = await durableState(env, runId);
    if (isTerminalRunPhase(state.phase)) {
      try {
        return await buildResultFromLog(env, runId, state);
      } catch (failure) {
        // The seed is already terminal, and rebuilding its result failed
        // (a fresh ephemeral substrate cannot resolve the seed's blob
        // refs). Surface the error the body threw.
        rethrowOriginal(cause, failure);
      }
    }
    if (state.phase === "pending") throw cause;
    if (state.phase === "cancelling") {
      return appendCancellingTerminal(env, runId, state, cause);
    }
    return appendRunFailed(env, runId, state, cause);
  });
}

// Intra-segment commit: validates the transition and assigns the seq
// in memory (unchanged from before batching) but DEFERS the durable
// write into the per-runId buffer. The buffer is flushed in one
// `appendBatch` at the next segment boundary -- a suspension (`flush`
// before the run parks) or completion (`commitDurable` on the terminal
// event). A run of coordination steps buffers its whole segment and
// flushes it together with the terminal RunCompleted in ONE commit; an
// agent step's or action's StepStarted and StepCompleted each close a
// commit of their own, except a map item's completion, which waits for
// the next one, and the completion that finishes the run, which shares
// its commit with RunCompleted.
function commit(
  env: WorkflowRuntimeEnv,
  runId: string,
  event: WorkflowEvent,
): Promise<ReturnType<typeof resumeFromLog>> {
  return commitBufferedToChain(env, runId, event);
}

// Intra-segment commit of the events `build` returns for the state the
// chain holds when this commit's turn comes, landing all of them or none.
// A caller whose write depends on a step's current phase decides it here,
// where no other commit can change that phase first.
function commitFrom(
  env: WorkflowRuntimeEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
): Promise<ReturnType<typeof resumeFromLog>> {
  return commitBufferedFromChain(env, runId, build);
}

// Segment-boundary commit: buffers the event then flushes the whole
// pending buffer (this event LAST) in one durable `appendBatch`. Used
// for the terminal events (RunCompleted/RunFailed/RunCancelled) so the
// terminal is on disk -- and the supervisor's terminal-write sniff
// fires -- the moment the commit resolves, for the control-plane
// `cancel` whose `CancelRequested` must persist immediately, and for
// the invocation barriers in `runStep` and `runAction` (the step's
// `StepStarted` is flushed durably before the agent or handler runs, so
// a crash mid-invocation leaves a durable marker the recovery path
// settles as a terminal failure rather than re-invoking it). The terminal
// event being the last blob in the merge keeps the workflow-run kind
// handler's terminal-lock satisfied.
function commitDurable(
  env: WorkflowRuntimeEnv,
  runId: string,
  event: WorkflowEvent,
): Promise<ReturnType<typeof resumeFromLog>> {
  return commitDurableToChain(env, runId, event);
}

// Segment-boundary twin of `commitFrom`: the events `build` returns land in
// the same durable `appendBatch` as the pending buffer, all or none. An
// agent step's or action's success `StepCompleted` lands here outside a map,
// with the terminal `RunCompleted` when it finishes the run, so a crash after
// the work finished is not settled as one mid-invocation.
function commitDurableFrom(
  env: WorkflowRuntimeEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
): Promise<ReturnType<typeof resumeFromLog>> {
  return commitDurableFromChain(env, runId, build);
}

// Flush the pending buffer to durable storage in one `appendBatch`.
// Called at a suspension boundary AFTER buffering the suspension
// marker (`SignalAwaited`/`TimerSet`) so the marker -- and everything
// before it in the segment -- is durable BEFORE the run parks. The
// host scheduler tails the durable `TimerSet`. A crash-while-suspended
// reconstructs the awaiting state from that log. `TimerFired`'s
// sequence is assigned when the timer fires, after anything buffered
// past this flush. A buffered suspension marker that never flushed would
// be lost on a park, so this flush is load-bearing, not an
// optimisation knob.
async function flush(env: WorkflowRuntimeEnv, runId: string): Promise<void> {
  await flushChain(env, runId);
}

async function reloadState(
  env: WorkflowRuntimeEnv,
  runId: string,
): Promise<ReturnType<typeof resumeFromLog>> {
  return reloadStateInChain(env, runId);
}

async function executeRunBody(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  cancelController: AbortController,
  options: ResolvedRunOptions,
  onStarted: (committed: boolean) => void,
): Promise<RunResult> {
  const initialEvents = options.resumeFromEvents ?? [];

  // Resolve the child-spawn depth guard once at this run edge: this run's
  // own depth (0 at the top level) and the tree-wide ceiling (clamped so an
  // injected override can only tighten it). Both thread down to the
  // childWorkflow spawn site, which checks the child's depth before it
  // commits anything and passes the incremented depth to the child run.
  const lineage: RunLineage = {
    depth: options.depth,
    maxChildSpawnDepth: resolveMaxChildSpawnDepth(options.maxChildSpawnDepth),
    stepPathPrefix: options.stepPathPrefix,
  };

  // Restore prior events to the repo store on resume so a downstream
  // read sees the historical log alongside any newly-appended events.
  // The seeds carry their original seqs from the historical log and
  // must be written verbatim (the commit-lock path reassigns seq,
  // which would corrupt the replay invariant). Resume is therefore a
  // single-owner operation: the caller owns the runId and guarantees
  // no concurrent runtime is writing the same log during the seed
  // phase. Events the store already holds at the same seq are
  // idempotent seeds; conflicting kinds at the same seq throw rather
  // than being silently swallowed.
  const existing = await env.repoStore.read(runId);
  throwIfHostStopped(env);
  const existingBySeq = new Map(existing.map((e) => [e.seq, e]));
  for (const event of initialEvents) {
    const already = existingBySeq.get(event.seq);
    if (already !== undefined) {
      // Same-seq seeds are idempotent only when the payload is
      // structurally identical to what the store already holds.
      // A divergent seed (different kind or different content at the
      // same seq) corrupts the replay invariant and must surface as
      // an error rather than be silently dropped.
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

  // Seed-contract guard, before any blob resolution. A resume that
  // supplied `resumeFromEvents` referencing blob: refs requires the
  // BlobSubstrate that recorded them; the runLocal in-memory substrate
  // is ephemeral and starts empty, so it cannot serve them. Fail with a
  // targeted error naming the contract rather than a deep
  // `resolveRef`-miss surfacing downstream. This must run BEFORE the
  // terminal short-circuit's `buildResultFromLog` and the canonical-log
  // hydration below -- both call `resolveRef`, and either would otherwise
  // hit the raw "unknown blob ref" failure first. Keyed on
  // `initialEvents` because it is the seed contract: it fires for a
  // seeded resume whether the seeded log is terminal or not, and is a
  // no-op for a seedless recovery call.
  const seedBlobRefs = initialEvents.filter(
    (e): e is typeof e & { kind: "StepCompleted" } =>
      e.kind === "StepCompleted" && e.output.ref.startsWith("blob:"),
  );
  if (seedBlobRefs.length > 0 && env.blobs.ephemeral) {
    throw new EphemeralResumeSeedError(seedBlobRefs.length);
  }

  // Establish canonical state from the durable log itself, not from the
  // seed array. The seed may have arrived two ways -- as a
  // `resumeFromEvents` array this process just wrote, or as a log a
  // prior (crashed) process left on disk that this process adopts without an
  // explicit `resumeFromEvents` seed.
  // Reducing the durable
  // log answers the only question that matters for recovery -- "does the
  // canonical log carry residual work?" -- identically for both, so
  // every decision below (terminal short-circuit, crashed-in-flight
  // settling, the RunStarted emit) keys on canonical state rather than
  // on how the events reached this process.
  let state = await reloadState(env, runId);

  // Terminal short-circuit. A recovery call whose canonical log is already
  // terminal (`completed`/`failed`/`cancelled`) must NOT emit a fresh
  // `RunStarted` -- that throws `TransitionError("terminal-phase")`,
  // uncaught, and rejects the run. Return the existing terminal result
  // reconstructed from the durable log, matching the shape the live
  // terminal path below produces (`emitTerminalEvent` and the child
  // entry point walk `events` for the terminal event and read
  // `terminalStatus`).
  if (isTerminalRunPhase(state.phase)) {
    return buildResultFromLog(env, runId, state);
  }

  // Classify residual steps the canonical log leaves in a non-terminal
  // phase the runtime body cannot re-arm. The DAG's `nextSchedulable`
  // skips any step that already appears in `state.steps` (the safe-runner
  // needs a fresh `StepStarted` to advance one), so a step left
  // `in-flight`, `awaiting-signal`, or `awaiting-timer` would stall the
  // main loop with no schedulable primitive. Cancellation paths are
  // exempt -- the cleanup branch owns settling steps whose phase is
  // `cancelling`.
  //
  // A residual `in-flight` step whose primitive is an invocation
  // boundary (`isCrashedInvocationStep`: an agent `step` or an `action`)
  // is a crash mid-invocation: its `StepStarted` is durable but no
  // `StepCompleted` landed, and the invoked primitive is
  // non-deterministic and unrecorded, so it cannot be replayed
  // exactly-once. Rather than re-invoke it (at-most-once refusal), settle
  // it as a terminal `StepFailed`. Every OTHER non-terminal residual -- an
  // `in-flight` `map`, or an `awaiting-signal`/`awaiting-timer` step with
  // no carve-out -- still surfaces `RuntimeResumeUnsupportedError`. The
  // log alone cannot re-arm that step, so the throw is recorded as
  // `RunFailed`.
  //
  // The pass runs whenever canonical state is `running`, whether the
  // residual arrived via a `resumeFromEvents` seed OR was adopted from a
  // durable log this process is adopting without a seed. Keying on
  // `state.phase === "running"` (not on whether a seed was supplied) is
  // what settles a crashed step under seedless recovery; the
  // RunStarted emit below is skipped in that case because the canonical
  // phase is already `running`.
  const crashedInFlight: { stepId: string; attempt: number }[] = [];
  const recoverableParks: {
    stepId: string;
    attempt: number;
    place: StepPlace;
    correlationId: string;
    timeoutAtMs?: number;
  }[] = [];
  // Read once, and only for a step that stored an approval park.
  let runLog: Promise<readonly WorkflowEvent[]> | undefined;
  const readRunLog = (): Promise<readonly WorkflowEvent[]> =>
    (runLog ??= env.repoStore.read(runId));
  if (state.phase === "running") {
    for (const [stepId, stepState] of state.steps) {
      // Resumable carve-outs, each re-offered by `nextSchedulable` on the
      // SAME predicate:
      //   - a mid-loop container (or its in-flight synthetic iteration
      //     step): runLoop re-derives its cursor from the log;
      //   - an `awaitSignal` step still `awaiting-signal`: runAwaitSignal
      //     skips its already-emitted markers and re-parks on the signal
      //     channel, holding a live awaiter for a later signal;
      //   - an `awaitSignal` step left `in-flight` by a mover -- a received
      //     signal or, for a timed gate, a fired timeout: runAwaitSignal
      //     reconstructs the outcome from the log and short-circuits to
      //     completion (or, on timeout, routes or fails) without parking
      //     (the crash-after-move-before-StepCompleted window);
      //   - a `sleep` step still `awaiting-timer` (runSleep re-adopts its
      //     unfired durable timer and re-parks) or left `in-flight` by its
      //     fired timer (runSleep completes it without re-parking -- the
      //     crash-after-TimerFired-before-StepCompleted window);
      //   - a `childWorkflow` spawn step `in-flight` or `awaiting-signal`
      //     (runChildWorkflow reattaches the recorded child and
      //     reestablishes its relay).
      const residual = resumeResidualOf(definition, stepId, stepState.phase);
      if (residual === "continue") {
        // The onTrigger container carries no crash-mid-invocation risk (it never
        // self-completes); `runOnTrigger` re-derives its cursor from the log and
        // re-links a body parked mid-approval. Leave it for `nextSchedulable` to
        // re-offer, the same as the other coordination carve-outs.
        continue;
      }
      // A crashed-mid-invocation step (agent step or action). Before settling
      // it as a terminal failure, check whether the reactor durably recorded an
      // approval suspension for this step-attempt that never reached the log as
      // a flushed `SignalAwaited` -- the crash-mid-park window: `StepStarted`
      // durable, `SignalAwaited` buffered but not flushed, so the reduced phase
      // is `in-flight` rather than `awaiting-signal`. If so the step is
      // recoverable: the suspension decision is durable in the reactor's
      // pending-operation store even though the workflow log lost it, so the
      // reconstruction loop below re-commits the missing `SignalAwaited` rather
      // than failing the run. Otherwise (no binding, no pending approval op, or
      // a stale one) it is a genuine crash mid-agent-turn and settles
      // terminal, the pre-recovery behavior. Both settlings happen AFTER this
      // loop -- committing inline would leave `state` stale and merely
      // relocate the stall to the main loop.
      if (residual === "crashed-invocation") {
        // `isCrashedInvocationStep` admits only definition step ids, so this
        // is a definition step's place.
        const place = { stepPath: [...lineage.stepPathPrefix, stepId] };
        const parked = await lostApprovalPark(
          env,
          runId,
          stepId,
          stepState.currentAttempt,
          place,
          readRunLog,
        );
        if (parked !== undefined) {
          recoverableParks.push({
            stepId,
            attempt: stepState.currentAttempt,
            place,
            correlationId: parked.correlationId,
            ...(parked.timeoutAtMs !== undefined
              ? { timeoutAtMs: parked.timeoutAtMs }
              : {}),
          });
        } else {
          crashedInFlight.push({
            stepId,
            attempt: stepState.currentAttempt,
          });
        }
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
  }

  // Recover each crash-mid-park approval step by committing the `SignalAwaited`
  // the crash prevented from flushing, reconstructed from the reactor's durable
  // pending operation. This advances the step to `awaiting-signal`, converting
  // the crash-mid-park residual into the ordinary crash-after-park residual the
  // resume machinery already handles: `nextSchedulable` re-offers the
  // awaiting-signal step, `runStep`'s resume-from-park re-parks on the recovered
  // channel reusing the original correlationId, and -- because the re-park finds
  // the step already `awaiting-signal` -- it does not re-fire `onPark`; the
  // correlation re-registers exactly once through the durable-state re-emit. The
  // agent turn is never re-invoked, preserving at-most-once.
  //
  // `recoverableParks` come from the reactor's durable approval pending-op
  // store, the only park an agent step makes.
  for (const {
    stepId,
    attempt,
    place,
    correlationId,
    timeoutAtMs,
  } of recoverableParks) {
    try {
      await env.persistRecoveredPark?.({
        runId,
        stepId,
        attempt,
        place,
        correlationId,
      });
    } catch (cause) {
      // The step state goes where the run log is, so this is a failed
      // durable write: recovery retries the park rather than the run failing.
      markRepoWriteFailure(cause);
      throw cause;
    }
    state = await commitDurable(
      env,
      runId,
      lostParkAwaited(state.lastSeq + 1, env.clock().toISOString(), stepId, {
        correlationId,
        ...(timeoutAtMs !== undefined ? { timeoutAtMs } : {}),
      }),
    );
  }

  // Settle each crashed-mid-invocation step as a terminal `StepFailed`
  // (`retriesExhausted: true`), advancing `state`/`seq` per commit. This
  // moves the step to a terminal phase, so `nextSchedulable` will not
  // re-schedule it and the agent is never re-invoked. A unit carrying
  // `onFailure` routes rather than going fatal: the identical logical outcome
  // (the unit did not complete) routes when reached through normal
  // exhaustion, so a crash mid-invocation is the same "run the fallback"
  // case. The onFailure resume reconciliation below observes the `routed`
  // phase, prunes its normal dependents, and reconstructs its sentinel. A unit
  // with no `onFailure`, or whose handler a branch already skipped, stays a
  // bare fatal `StepFailed`, and the post-loop `hasFailedStep` path commits
  // `RunFailed`. (`isCrashedInvocationStep` matches only `step`/`action`; a
  // crashed `childWorkflow` is a host-owned recovery surface handled
  // elsewhere.)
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
        seq: fresh.lastSeq + 1,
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

  // A log that already holds RunStarted is durable; one issued here becomes
  // durable with the next flush.
  let issuedStartSeq: number | undefined;
  // Issue RunStarted only if the state machine has not seen it.
  if (state.phase === "pending") {
    const event: WorkflowEvent = {
      kind: "RunStarted",
      seq: state.lastSeq + 1,
      at: env.clock().toISOString(),
      runId,
      definitionHash: bytesToHex(hashDefinition(definition)),
      trigger: triggerSnapshot(definition, options.triggerPayload),
      ...consumedMailFields(options.consumedMail),
    };
    try {
      state = await commit(env, runId, event);
      issuedStartSeq = state.lastSeq;
    } catch (cause) {
      // This block is reached only when canonical state was `pending`
      // (an empty or RunStarted-less log), so seedless recovery
      // -- whose canonical log already carries `RunStarted` -- never
      // lands here: reload-at-entry sees its `running`/terminal phase and
      // skips this emit entirely. The one race that still lands a
      // `code: "phase"` rejection is a `cancel("self", ...)` that beats
      // this very first `RunStarted` commit: `CancelRequested` is legal
      // from `pending` (the state machine admits early-lifecycle
      // cancellation), so the chain reloads, sees phase=cancelling, and
      // rejects `RunStarted`. Reload and continue -- proceeding routes
      // through the cancellation cleanup branch and emits `RunCancelled`.
      // Any other rejection is a real error and must surface.
      if (cause instanceof TransitionError && cause.code === "phase") {
        state = await reloadState(env, runId);
      } else {
        throw cause;
      }
    }
  }
  if (issuedStartSeq !== undefined) {
    void whenRunDurable(runId, issuedStartSeq).then(() => {
      onStarted(true);
    });
  } else {
    // A log that held RunStarted already, unless a cancellation beat this
    // one and the run settles cancelled without it.
    onStarted(state.definitionHash !== undefined);
  }

  const inFlight = new Set<string>();
  const stepOutputs: Record<string, unknown> = {};
  // Hydrate stepOutputs from the canonical log's StepCompleted events so
  // downstream steps can resolve `{ from: "steps.<id>.output" }`
  // selectors against work that completed before this process took over
  // -- whether that work arrived as a `resumeFromEvents` seed or was
  // adopted from a durable log this process recovered without a seed (the
  // adopt-by-skip frontier). Without hydration, the runtime starts with
  // an empty stepOutputs and any selector referencing a
  // previously-completed step's output throws, landing as a spurious
  // StepFailed. The ephemeral-substrate seed-contract guard that
  // protects these `resolveRef` calls runs up front, before any blob
  // resolution.
  const canonicalLog = await env.repoStore.read(runId);
  // Selectors read the trigger payload the log's RunStarted recorded, so a
  // resume, which is given none, reads what the run started with.
  let triggerPayload = options.triggerPayload;
  for (const event of canonicalLog) {
    if (event.kind === "RunStarted") triggerPayload = event.trigger.payload;
    if (event.kind !== "StepCompleted") continue;
    stepOutputs[event.stepId] = await env.blobs.resolveRef(event.output.ref);
  }

  // onFailure resume reconciliation, after the log hydration above and before
  // the first `nextSchedulable`. A routed unit records no StepCompleted, so its
  // live failure sentinel -- held only in the in-process `stepOutputs` map --
  // is lost on resume; the hydration above cannot rebuild it, and its handler
  // reads `steps.<unit>.output.error.message`. Rebuild it from the routed
  // StepFailed's reduced error so the selector resolves the same value it saw
  // before the crash. The pass also completes the branch prune for each routed
  // onFailure unit. A live route writes its prune with its terminal, so its
  // skips are already present. Crash classification above writes the routed
  // failure first; this pass completes its prune before scheduling. A completed unit
  // needs no pass: a success writes its prune in the same batch as its
  // StepCompleted, and a unit a branch skipped is completed too, so pruning
  // there would skip a handler the branch kept, such as a gate's pick. A
  // prune left by an interrupted recovery is completed idempotently. Skip the
  // pass unless the run is `running` -- a cancelling/terminal
  // resume is owned by the drive loop's settlement, and a skip StepStarted
  // would throw against a non-running run.
  if (state.phase === "running") {
    for (const [stepId, primitive] of Object.entries(definition.steps)) {
      const onFailure = onFailureOf(primitive);
      if (onFailure === undefined) continue;
      if (state.steps.get(stepId)?.phase === "routed") {
        await pruneAroundRoute(
          definition,
          env,
          runId,
          stepId,
          onFailure,
          "routed",
          cancelController.signal,
        );
        const lastError = state.steps.get(stepId)?.lastError;
        if (lastError === undefined) {
          throw new Error(
            `routed unit ${stepId} has no lastError to reconstruct its onFailure sentinel`,
          );
        }
        stepOutputs[stepId] = {
          failed: true,
          stepId,
          error: { message: lastError.message },
        };
      }
    }
    state = await reloadState(env, runId);
  }

  const stepPromises = new Map<string, Promise<void>>();
  const justSettled = new Set<string>();
  // Per-step local abort controllers. Each scheduled primitive gets
  // one of these; the controller fires when (a) the outer
  // cancelController aborts (explicit cancel), or (b) drain.signal
  // aborts AND the drain controller declares the step is
  // `"cancel"`-behavior. The main loop entry observation point reads
  // this map to abort in-flight cancel-mode steps when drain fires
  // after the step was already scheduled.
  const stepAborts = new Map<string, AbortController>();
  // A failed flush drops its batch and the step runner rejects with
  // that same error. The loop below would otherwise treat the
  // rejection as a settled step and schedule the step again, or wait
  // forever on a sibling that is already parked. Remember the first
  // error and rethrow it; the loop stops every in-flight step before
  // the error leaves it.
  let repoWriteFailure: unknown;
  let hostStoppedFailure: WorkflowHostStoppedError | undefined;
  // Whatever ends the loop's wait calls this first, while it still counts
  // itself. Outside a wait it is a spent resume and does nothing.
  let resumeLoop = (): void => undefined;
  // One waiter for the whole loop. A flush that already failed resolves
  // it immediately, so the next race observes it without a new registration.
  const flushFailed = whenRunFlushFails(runId, () => {
    resumeLoop();
  });
  function throwRememberedWriteFailure(): void {
    if (hostStoppedFailure !== undefined) {
      throw hostStoppedFailure;
    }
    if (repoWriteFailure === undefined) {
      repoWriteFailure = flushFailureCause(runId);
    }
    const cause = repoWriteFailure;
    if (cause === undefined) return;
    throw cause;
  }

  // Tick loop: schedule everything ready, await any in-flight to
  // settle, repeat until done. Cancellation aborts every in-flight
  // executor; we still loop to commit `CancelPropagated` and the
  // terminal `RunCancelled`.
  // A step's terminal event can precede its runner's output publication and
  // cleanup, so a running or cancelling run also waits for its live runners.
  try {
    while (
      !isTerminalRunPhase(state.phase) &&
      (inFlight.size > 0 || !isRunDone(definition, state))
    ) {
      throwRememberedWriteFailure();
      // Once the host is stopping, schedule no further branches or steps;
      // active invocations observe env.hostStop directly and parked steps
      // detach cleanly while the catch waits for all in-flight promises.
      throwIfHostStopped(env);
      if (cancelController.signal.aborted && state.phase !== "cancelling") {
        state = await reloadState(env, runId);
      }

      // Drain observation point #1: main loop entry. If drain has
      // fired, abort every in-flight step whose declared behavior is
      // `"cancel"`. The supervisor's drainTimeout accumulator on the
      // host side ticks against these aborts; on expiry it commits a
      // signed `CancelRequested{origin: "supervisor-drain"}` which
      // the runtime body picks up via the existing cancel cascade.
      if (env.drain.signal.aborted) {
        for (const stepId of inFlight) {
          if (shouldAbortForDrain(env.drain, stepId)) {
            const ac = stepAborts.get(stepId);
            if (ac !== undefined && !ac.signal.aborted) ac.abort();
          }
        }
      }

      if (state.phase === "running") {
        try {
          state = await skipUnroutedHandlerBranches(
            definition,
            env,
            runId,
            state,
            inFlight,
            cancelController.signal,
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
        if (inFlight.size === 0 && isRunDone(definition, state)) break;
      }

      const ready = nextSchedulable(definition, state, inFlight);
      for (const primitive of ready) {
        inFlight.add(primitive.id);
        const ctx: SelectorContext = {
          trigger: { payload: triggerPayload },
          steps: Object.fromEntries(
            Object.entries(stepOutputs).map(([id, output]) => [id, { output }]),
          ),
        };
        const stepLocalAbort = createStepAbort(
          primitive.id,
          cancelController.signal,
          env.drain,
        );
        stepAborts.set(primitive.id, stepLocalAbort);
        const endStepWork = beginWork();
        const promise = runPrimitiveSafe(
          definition,
          env,
          runId,
          primitive,
          ctx,
          stepLocalAbort.signal,
          lineage,
          () => inFlight.size === 1,
        )
          .then((output) => {
            stepOutputs[primitive.id] = output;
          })
          .catch((cause: unknown) => {
            if (isHostStopped(cause) || env.hostStop?.aborted) {
              hostStoppedFailure ??= isHostStopped(cause)
                ? cause
                : new WorkflowHostStoppedError("workflow host stopped", {
                    cause,
                  });
              return;
            }
            if (isRunFlushFailure(runId, cause)) {
              if (repoWriteFailure === undefined) repoWriteFailure = cause;
              return;
            }
            // Errors are committed as StepFailed inside the primitive
            // runner; the main loop notices the failed phase on the
            // next state reload.
          })
          .finally(() => {
            inFlight.delete(primitive.id);
            justSettled.add(primitive.id);
            stepAborts.delete(primitive.id);
            resumeLoop();
            endStepWork();
          });
        stepPromises.set(primitive.id, promise);
      }

      if (state.phase === "cancelling") {
        state = await reloadState(env, runId);
        for (const [stepId, stepState] of state.steps) {
          if (
            stepState.phase !== "in-flight" &&
            stepState.phase !== "awaiting-signal" &&
            stepState.phase !== "awaiting-timer"
          ) {
            continue;
          }
          const propagate: WorkflowEvent = {
            kind: "CancelPropagated",
            seq: state.lastSeq + 1,
            at: env.clock().toISOString(),
            stepId,
          };
          state = await commit(env, runId, propagate);
        }
        state = await emitChildCancelCascade(env, runId, state);
        await Promise.allSettled(stepPromises.values());
        const cancelled: WorkflowEvent = {
          kind: "RunCancelled",
          seq: state.lastSeq + 1,
          at: env.clock().toISOString(),
        };
        state = await commitDurable(env, runId, cancelled);
        break;
      }

      if (stepPromises.size === 0) {
        throwRememberedWriteFailure();
        if (ready.length === 0) {
          throw new Error(
            `workflow ${definition.id} run ${runId} stalled with no schedulable primitives`,
          );
        }
        // Promises were scheduled this tick but already completed
        // synchronously; reload state and continue.
        state = await reloadState(env, runId);
        throwRememberedWriteFailure();
        continue;
      }

      // Wait for at least one in-flight primitive to settle. Step
      // failures are already `StepFailed`. A parked step never settles,
      // so the flush waiter is what wakes the loop when an external
      // writer drops the buffer. The loop only waits here: each step counts
      // as work on its own. A step that settled since the last wait, or a
      // flush that failed, ends this wait at once.
      await waitIdle((resume) => {
        resumeLoop = resume;
        if (justSettled.size > 0 || flushFailureCause(runId) !== undefined) {
          resume();
        }
        return Promise.race([
          ...Array.from(stepPromises.values()).map((p) =>
            p.catch(() => undefined),
          ),
          flushFailed,
        ]);
      });
      throwRememberedWriteFailure();
      state = await reloadState(env, runId);
      throwRememberedWriteFailure();
      for (const stepId of justSettled) {
        stepPromises.delete(stepId);
      }
      justSettled.clear();
    }
  } catch (cause) {
    // On hostStop, do not abort sibling step controllers -- parked siblings
    // observe env.hostStop directly and detach without writing StepFailed,
    // while active invocations observe env.hostStop on their own signal.
    if (!isHostStopped(cause) && !env.hostStop?.aborted) {
      // Nothing supervises a step once the error leaves the loop, so each one
      // still running is stopped before the run settles.
      for (const controller of stepAborts.values()) {
        if (!controller.signal.aborted) controller.abort();
      }
    }
    await Promise.allSettled(stepPromises.values());
    rethrowIfHostStopped(env, cause);
    throw cause;
  }

  // A runner whose completion also completed the run ends the loop as soon
  // as a reload sees RunCompleted, which can be before its write returns or
  // its output is published. It does so only once every other step is
  // terminal, so each runner left settles.
  if (state.phase === "completed") {
    await Promise.allSettled(stepPromises.values());
    throwRememberedWriteFailure();
  }

  // If we exited the loop without a terminal phase, settle it. The
  // `cancelling` branch also lands here when the cancel-vs-completion
  // race makes `isRunDone` return true via the all-steps-terminal
  // path before the cancellation block ran. The log invariant
  // requires every run reach a terminal event; the runtime body owns
  // emitting one.
  if (state.phase === "cancelling") {
    state = await settleCancelling(env, runId);
  } else if (state.phase === "running") {
    const terminal: WorkflowEvent = hasFailedStep(state)
      ? {
          kind: "RunFailed",
          seq: state.lastSeq + 1,
          at: env.clock().toISOString(),
          error: { message: "one or more steps failed" },
        }
      : {
          kind: "RunCompleted",
          seq: state.lastSeq + 1,
          at: env.clock().toISOString(),
        };
    try {
      state = await commitDurable(env, runId, terminal);
    } catch (cause) {
      // A `cancel()` racing the post-loop terminal commit can land
      // `CancelRequested` first (legal from `phase=running`). The
      // chain then reloads, sees phase=cancelling, and rejects the
      // RunCompleted/RunFailed commit with `code: "phase"`. The
      // structurally identical race for the initial RunStarted commit
      // is handled at the top of executeRunBody (C5); this is its
      // post-loop sibling (C-B). Reload, confirm the live phase is
      // cancelling (or already terminal), and route through the
      // cancelling cleanup branch so the run settles as `cancelled`.
      if (cause instanceof TransitionError && cause.code === "phase") {
        state = await reloadState(env, runId);
        if (state.phase === "cancelling") {
          state = await settleCancelling(env, runId);
        } else if (!isTerminalRunPhase(state.phase)) {
          throw cause;
        }
      } else {
        throw cause;
      }
    }
  }

  const events = await env.repoStore.read(runId);
  const terminalStatus = decideTerminalRunFlip(state.phase);
  return {
    runId,
    terminalStatus,
    outputs: stepOutputs,
    events,
  };
}

/**
 * Reconstruct the terminal `RunResult` for a run whose canonical log is
 * already terminal, without re-driving it. Used by the seedless-recovery
 * terminal short-circuit: a recovery call against an already-terminal durable
 * log must return the existing result rather than emit a fresh
 * `RunStarted` (which would throw `terminal-phase`).
 *
 * The shape matches the live terminal path at the tail of
 * `executeRunBody`: `terminalStatus` derived from the (already terminal)
 * `state.phase` through the shared `decideTerminalRunFlip` helper,
 * `events` read from the durable log
 * (so it carries the terminal event `emitTerminalEvent` and the child
 * entry point walk for), and `outputs` hydrated from the log's
 * `StepCompleted` refs (the live path threads in-process `stepOutputs`,
 * which for a run driven end to end holds exactly those completed-step
 * outputs).
 */
async function buildResultFromLog(
  env: WorkflowRuntimeEnv,
  runId: string,
  state: ReturnType<typeof resumeFromLog>,
): Promise<RunResult> {
  const events = await env.repoStore.read(runId);
  const outputs: Record<string, unknown> = {};
  for (const event of events) {
    if (event.kind !== "StepCompleted") continue;
    outputs[event.stepId] = await env.blobs.resolveRef(event.output.ref);
  }
  const terminalStatus = decideTerminalRunFlip(state.phase);
  return { runId, terminalStatus, outputs, events };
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
 * Run the post-loop cancellation cleanup: reload, cascade
 * `ChildCancelRequested` to any live children, and commit
 * `RunCancelled`. Shared between the natural cancelling exit and the
 * post-loop catch that absorbs a phase rejection on the terminal
 * commit when a concurrent cancel won the chain race.
 */
async function settleCancelling(
  env: WorkflowRuntimeEnv,
  runId: string,
): Promise<ReturnType<typeof resumeFromLog>> {
  let state = await reloadState(env, runId);
  state = await emitChildCancelCascade(env, runId, state);
  const cancelled: WorkflowEvent = {
    kind: "RunCancelled",
    seq: state.lastSeq + 1,
    at: env.clock().toISOString(),
  };
  return commitDurable(env, runId, cancelled);
}

/**
 * Emit `ChildCancelRequested` for every tracked child whose
 * cancellation has not been issued and which has not already
 * reached a terminal status. The state machine's resume invariant
 * documents the runtime's responsibility for this cascade: without
 * it, a resuming process cannot rebuild the cancel chain from the
 * log alone.
 */
async function emitChildCancelCascade(
  env: WorkflowRuntimeEnv,
  runId: string,
  state: ReturnType<typeof resumeFromLog>,
): Promise<ReturnType<typeof resumeFromLog>> {
  let current = state;
  for (const [childRunId, childState] of current.children) {
    if (childState.cancelRequested) continue;
    if (childState.terminalStatus !== undefined) continue;
    const event: WorkflowEvent = {
      kind: "ChildCancelRequested",
      seq: current.lastSeq + 1,
      at: env.clock().toISOString(),
      childRunId,
    };
    current = await commit(env, runId, event);
  }
  return current;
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
 * Build the per-step local AbortController used as the `abort`
 * argument to `runPrimitiveSafe`. Aborts when (a) the outer
 * cancelController.signal aborts, or (b) drain.signal aborts and the
 * step's declared drainBehavior is `"cancel"`. A `"wait"`-behavior
 * step ignores drain entirely; only the explicit cancel path can
 * abort it.
 */
function createStepAbort(
  stepId: string,
  outerSignal: AbortSignal,
  drain: import("./drain").DrainController,
): AbortController {
  const ac = new AbortController();
  if (outerSignal.aborted) {
    ac.abort();
    return ac;
  }
  if (shouldAbortForDrain(drain, stepId)) {
    ac.abort();
    return ac;
  }
  const onOuter = (): void => {
    ac.abort();
  };
  outerSignal.addEventListener("abort", onOuter, { once: true });
  const onDrain = (): void => {
    if (shouldAbortForDrain(drain, stepId)) {
      ac.abort();
    }
  };
  drain.signal.addEventListener("abort", onDrain, { once: true });
  return ac;
}

// =========================================================================
// Per-primitive execution
// =========================================================================

/**
 * The lineage of a run in its run tree, resolved once at the `runtimeRun`
 * edge and passed to each primitive that starts a child run or invokes a
 * step. `depth` is this run's depth in the childWorkflow spawn chain: a
 * `childWorkflow` child runs one deeper, and a loop or onTrigger body runs at
 * its container's depth. `maxChildSpawnDepth` is the same for the whole run
 * tree. `stepPathPrefix` is the start of the `StepPlace.stepPath` of each step
 * of this run: a loop, onTrigger or childWorkflow child's prefix is this
 * prefix plus the container step id.
 */
type RunLineage = {
  depth: number;
  maxChildSpawnDepth: number;
  stepPathPrefix: readonly string[];
};

async function runPrimitive(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: Primitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  lineage: RunLineage,
  canCoalesceRunCompleted: () => boolean,
): Promise<unknown> {
  switch (primitive.kind) {
    case "step":
      return runStep(
        definition,
        env,
        runId,
        primitive,
        { stepPath: [...lineage.stepPathPrefix, primitive.id] },
        selectorCtx,
        abort,
        { mode: "durable", canCoalesceRunCompleted },
      );
    case "action":
      return runAction(
        definition,
        env,
        runId,
        primitive,
        selectorCtx,
        abort,
        canCoalesceRunCompleted,
      );
    case "loop":
      return runLoop(
        definition,
        env,
        runId,
        primitive,
        selectorCtx,
        abort,
        lineage,
      );
    case "onTrigger":
      return runOnTrigger(env, runId, primitive, selectorCtx, abort, lineage);
    case "map":
      return runMap(
        definition,
        env,
        runId,
        primitive,
        selectorCtx,
        abort,
        lineage,
      );
    case "gate":
      return runGate(definition, env, runId, primitive, selectorCtx, abort);
    case "awaitSignal":
      return runAwaitSignal(definition, env, runId, primitive, abort);
    case "sleep":
      return runSleep(definition, env, runId, primitive, abort);
    case "childWorkflow":
      return runChildWorkflow(
        definition,
        env,
        runId,
        primitive,
        selectorCtx,
        abort,
        lineage,
      );
    case "escalation":
      return runEscalation(env, runId, primitive, selectorCtx);
  }
}

/**
 * Wrap the per-primitive runner so an uncaught throw always lands a
 * terminal step-phase event in the log. Each runner already commits
 * its own normal-path completion and most failure paths; this is the
 * safety net that catches awaited promises rejecting outside the
 * runner's own try/finally (e.g. signal abort during awaitSignal).
 */
async function runPrimitiveSafe(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: Primitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  lineage: RunLineage,
  canCoalesceRunCompleted: () => boolean,
): Promise<unknown> {
  try {
    return await runPrimitive(
      definition,
      env,
      runId,
      primitive,
      selectorCtx,
      abort,
      lineage,
      canCoalesceRunCompleted,
    );
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    // Only this run's failed flush. A nested run stamps the same
    // marker on its own append error, and that error rejects the
    // child. The parent still records this step's failure; rethrowing
    // the marker here would drop the buffered ChildCompleted and
    // leave the parent without a terminal event.
    if (isRunFlushFailure(runId, cause)) throw cause;
    let state = await reloadState(env, runId);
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
      const message = cause instanceof Error ? cause.message : String(cause);
      const syntheticStarted: WorkflowEvent = {
        kind: "StepStarted",
        seq: state.lastSeq + 1,
        at: env.clock().toISOString(),
        stepId: primitive.id,
        attempt: 1,
        input: { ref: "(error)" },
      };
      const syntheticFailed: WorkflowEvent = {
        kind: "StepFailed",
        seq: state.lastSeq + 1,
        at: env.clock().toISOString(),
        stepId: primitive.id,
        attempt: 1,
        error: { message },
        retriesExhausted: true,
      };
      await commitFrom(env, runId, () => [syntheticStarted, syntheticFailed]);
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
        const propagated: WorkflowEvent = {
          kind: "CancelPropagated",
          seq: state.lastSeq + 1,
          at: env.clock().toISOString(),
          stepId: primitive.id,
        };
        state = await commit(env, runId, propagated);
      } else {
        const message = cause instanceof Error ? cause.message : String(cause);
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
          state = await commitFailure(
            env,
            runId,
            await buildFailureTerminal(
              definition,
              env,
              runId,
              primitive.id,
              onFailure,
              stepState.currentAttempt,
              message,
            ),
            false,
          );
          await flushParkedChildWorkflowFailure(env, runId, primitive.kind);
          if (state.steps.get(primitive.id)?.phase !== "routed") throw cause;
          return { failed: true, stepId: primitive.id, error: { message } };
        }
        const failed: StepFailed = {
          kind: "StepFailed",
          seq: state.lastSeq + 1,
          at: env.clock().toISOString(),
          stepId: primitive.id,
          attempt: stepState.currentAttempt,
          error: { message },
          retriesExhausted: true,
        };
        state = await commitUnroutedFailure(
          env,
          runId,
          failed,
          isCrashedInvocationStep(definition, primitive.id, stepState.phase) &&
            onFailureOf(primitive) !== undefined,
        );
        await flushParkedChildWorkflowFailure(env, runId, primitive.kind);
      }
    }
    void state;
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
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  step: StepPrimitive,
  place: StepPlace,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  completion: InvocationCompletion,
): Promise<unknown> {
  let attempt = 1;
  const maxAttempts = step.retry?.maxAttempts ?? 1;
  // StepStarted is committed exactly once per step -- the entry to
  // the first attempt. Subsequent attempts re-enter via the
  // AttemptScheduled + TimerFired pair, which moves the step from
  // awaiting-timer back to in-flight without a fresh StepStarted.
  // The state machine's handleStepStarted rejects a re-emit, so the
  // runtime mirrors the invariant here.
  let stepStartedEmitted = false;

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
    // pending-op + turns under the ContextStore keyed by this
    // attempt (`stepStorageRoot({runId, stepId, attempt})`); the resume
    // re-invoke must reopen that SAME `attempt-N` store so `rehydrateGates`
    // finds the pending-op and the delivered decision correlates. A step
    // that suspended on its first attempt reduces `currentAttempt` to 1 (the
    // hardcoded default was correct only by coincidence there); a step that
    // RETRIED before suspending reduces to >=2, and leaving `attempt` at 1
    // would reopen the wrong `attempt-1` store, rehydrate no gate, and hang
    // on a decision that correlates nothing. Recovering it also continues
    // the outer retry lineage from the suspended attempt: a resumed step
    // that later fails schedules attempt N+1, not attempt 2.
    attempt = entryStepState.currentAttempt;
    // The durable log already carries this step's StepStarted, so the
    // fresh-attempt emit below must be skipped: re-emitting throws.
    stepStartedEmitted = true;
  }

  while (true) {
    // Materialize the input first so the StepStarted event carries
    // the substrate-resolvable ref the audit reader expects.
    // Selector throws propagate to runPrimitiveSafe; the safe-runner
    // detects the missing step state and emits a synthetic
    // StepStarted+StepFailed so the scheduler sees the step as
    // terminal instead of busy-looping.
    const rawInput =
      step.input !== undefined ? evaluate(step.input, selectorCtx) : null;
    // Canonicalize `undefined` to `null` once here so the audit blob
    // and the invoker see the same value. The substrate rejects
    // non-serializable values; an input that resolved to `undefined`
    // (e.g. the default-input convention's `trigger.payload` against
    // a caller that did not supply one) is stored as `null` so the
    // audit ref stays round-trippable, and the invoker observes the
    // same `null` so an audit reader cannot diverge from the agent's
    // actual input.
    const input = rawInput === undefined ? null : rawInput;
    const inference =
      step.inference !== undefined
        ? resolveStepInference(step.inference, selectorCtx)
        : undefined;
    if (!stepStartedEmitted) {
      const { ref: inputRef } = await env.blobs.recordOutput(
        `${step.id}.input`,
        attempt,
        input,
      );
      let state = await reloadState(env, runId);
      const started: WorkflowEvent = {
        kind: "StepStarted",
        seq: state.lastSeq + 1,
        at: env.clock().toISOString(),
        stepId: step.id,
        attempt,
        input: { ref: inputRef },
      };
      state = await commitDurable(env, runId, started);
      void state;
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
          env,
          runId,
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
        } finally {
          invocationAbort.dispose();
        }
        if ("output" in result) {
          output = result.output;
          break;
        }
        throwIfHostStopped(env);
        // The reactor parked. Park the step on the reserved signal channel
        // for this correlation. Unlike runAwaitSignal, the agent step
        // already emitted its own `StepStarted` on runStep entry, so the
        // reduced state passed to `parkOnSignal` reads the step as
        // `in-flight`, and its re-park guard emits a fresh `SignalAwaited`
        // rather than treating this as a re-park of an already-awaiting
        // gate.
        const parkState = await reloadState(env, runId);
        const decision = await parkOnSignal(
          env,
          runId,
          {
            stepId: step.id,
            signalName: signalName(result.suspend.correlationId),
            // An invoker can only suspend as an approval, and the approval
            // arm carries a mandatory snapshot.
            parkKind: result.suspend.kind,
            approvalSnapshot: result.suspend.approvalSnapshot,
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
          definition,
          env,
          runId,
          step.id,
          step.onFailure,
          attempt,
          outputRef,
          completion,
        );
      } catch (termCause) {
        throw new SuccessTerminalizationError(termCause);
      }
      return output;
    } catch (cause) {
      rethrowIfHostStopped(env, cause);
      const message = cause instanceof Error ? cause.message : String(cause);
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
      // run.
      if (after.phase === "cancelling") {
        const propagated: WorkflowEvent = {
          kind: "CancelPropagated",
          seq: after.lastSeq + 1,
          at: env.clock().toISOString(),
          stepId: step.id,
        };
        after = await commit(env, runId, propagated);
        void after;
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
        const failed: StepFailed = {
          kind: "StepFailed",
          seq: after.lastSeq + 1,
          at: env.clock().toISOString(),
          stepId: step.id,
          attempt,
          error: { message },
          retriesExhausted: true,
        };
        after = await commitUnroutedFailure(env, runId, failed, routedOnResume);
        void after;
        throw cause;
      }
      // A runner stopped by a drain or by an error leaving the run's loop
      // gets no next attempt, and its handler would run off a stop rather
      // than a failure, so its failure is final and does not route.
      const stopped = abort.aborted;
      if (exhausted && !stopped && step.onFailure !== undefined) {
        // Route the permanent failure to the handler instead of failing the
        // run. The route decision, normal-branch skips, and StepFailed land
        // together, so a handler skipped during preparation cannot leave the
        // normal branch pruned for a failure that never routed. The
        // returned sentinel becomes the unit's own output in the in-process
        // stepOutputs (via the drive loop's `.then`), so the handler reads
        // steps.<unit>.output.error.message. There is no StepCompleted for a
        // routed unit, so that output is live-path only.
        after = await commitFailure(
          env,
          runId,
          await buildFailureTerminal(
            definition,
            env,
            runId,
            step.id,
            step.onFailure,
            attempt,
            message,
          ),
          false,
        );
        if (after.steps.get(step.id)?.phase !== "routed") throw cause;
        return { failed: true, stepId: step.id, error: { message } };
      }
      const final = exhausted || stopped;
      const failed: StepFailed = {
        kind: "StepFailed",
        seq: after.lastSeq + 1,
        at: env.clock().toISOString(),
        stepId: step.id,
        attempt,
        error: { message },
        retriesExhausted: final,
      };
      if (final) {
        await commitUnroutedFailure(env, runId, failed, routedOnResume);
        throw cause;
      }
      // Publish the failed attempt with its retry. State readers include buffered
      // events, so separate commits could expose a terminal failure while this
      // runner is still scheduling the next attempt.
      const backoff = computeBackoff(step.retry, attempt);
      const timerId = env.newId("timer");
      const fireAtDate = new Date(env.clock().getTime() + backoff);
      const fireAt = fireAtDate.toISOString();
      const timerSet: WorkflowEvent = {
        kind: "TimerSet",
        seq: after.lastSeq + 1,
        at: env.clock().toISOString(),
        timerId,
        fireAt,
        stepId: step.id,
      };
      const nextAttempt = attempt + 1;
      const scheduled: WorkflowEvent = {
        kind: "AttemptScheduled",
        seq: after.lastSeq + 1,
        at: env.clock().toISOString(),
        stepId: step.id,
        nextAttempt,
        timerId,
        fireAt,
      };
      // A cancel that lands first wins: the step is cancelled rather than
      // given an attempt the run never makes.
      const retrying = await commitFrom(env, runId, (fresh) =>
        fresh.phase === "cancelling"
          ? [
              {
                kind: "CancelPropagated",
                seq: fresh.lastSeq + 1,
                at: env.clock().toISOString(),
                stepId: step.id,
              },
            ]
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
      await waitForTimer(
        definition,
        env,
        runId,
        timerId,
        fireAtDate,
        abort,
        env.drain,
        step.id,
      );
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
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: ActionPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  canCoalesceRunCompleted: () => boolean,
): Promise<unknown> {
  const invokeAction = env.invokeAction;
  if (invokeAction === undefined) {
    throw new Error(
      `action ${primitive.id} requires an invokeAction on the env; this host does not support action primitives`,
    );
  }
  const rawInput =
    primitive.input !== undefined
      ? evaluate(primitive.input, selectorCtx)
      : null;
  const input = rawInput === undefined ? null : rawInput;
  // Action-invoke durability barrier: flush `StepStarted` durably before
  // `invokeAction` runs, inline like `runStep` rather than through the
  // buffered `emitStepStartedWithValue` the coordination runners share.
  // An action is single-attempt, so `attempt` is 1.
  const { ref: inputRef } = await env.blobs.recordOutput(
    `${primitive.id}.input`,
    1,
    input,
  );
  let started = await reloadState(env, runId);
  const startedEvent: WorkflowEvent = {
    kind: "StepStarted",
    seq: started.lastSeq + 1,
    at: env.clock().toISOString(),
    stepId: primitive.id,
    attempt: 1,
    input: { ref: inputRef },
  };
  started = await commitDurable(env, runId, startedEvent);
  void started;

  // As in `runStep`: the durable commit above is an await, so check the outer
  // signal's level before subscribing to its edge, or an abort raised during
  // the commit never becomes observable to the handler at all.
  //
  // Observable is the whole of what this bridge promises. Whether a handler
  // stops once it can see the abort is the handler's own choice, and whether
  // the effect is started at all belongs to the invoker one layer down.
  const actionAbort = new AbortController();
  const onOuter = (): void => {
    if (!actionAbort.signal.aborted) actionAbort.abort();
  };
  const detachOuter = bridgeAbort(abort, onOuter);
  const detachHostStop =
    env.hostStop === undefined ? undefined : bridgeAbort(env.hostStop, onOuter);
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
        definition,
        env,
        runId,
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
    detachOuter();
    detachHostStop?.();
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
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: LoopPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  lineage: RunLineage,
): Promise<unknown> {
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
    await emitStepStartedWithValue(env, runId, primitive.id, {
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
  const iterationZeroInput =
    primitive.input !== undefined
      ? evaluate(primitive.input, selectorCtx)
      : null;
  let currentInput: unknown =
    iterationZeroInput === undefined ? null : iterationZeroInput;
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
    : await planLoopResume(
        env,
        primitive,
        runId,
        [...lineage.stepPathPrefix, primitive.id],
        state,
        log,
        iteration,
      );

  let iterations = iteration;
  for (let i = iteration; !terminated && i < primitive.maxIterations; i += 1) {
    throwIfHostStopped(env);
    iterations = i + 1;
    const stepId = scopedStepId(primitive.id, i);
    const childRunId = loopBodyRunId(runId, primitive.id, i);

    state = await reloadState(env, runId);
    if (!state.steps.has(stepId)) {
      await emitStepStartedWithValue(env, runId, stepId, currentInput);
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
    const driven = await driveSuspendableOccurrence(env, runId, primitive.id, {
      childRunId,
      bodyRef,
      input: currentInput,
      relays: occurrenceRelays,
      spawnSuspendableChild: spawnLoopIteration,
      lineage,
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
    const tolerated =
      terminalStatus === "failed" &&
      !abort.aborted &&
      !abortedTeardown &&
      policy === "tolerate";
    if (terminalStatus !== "completed" && !tolerated) {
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
    if (tolerated) {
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
    const output = await hydrateChildOutputs(env, childRunId);
    lastIteration = { output };

    const after = await reloadState(env, runId);
    if (after.steps.get(stepId)?.phase !== "completed") {
      await emitStepCompletedWithValue(env, runId, stepId, output);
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
  await routeLoopOutcome(definition, env, runId, primitive, outcome, abort);
  const output = {
    outcome,
    iterations,
    carry: currentInput,
    final: lastIteration === undefined ? null : lastIteration.output,
  };
  await emitStepCompletedWithValue(env, runId, primitive.id, output);
  return output;
}

type ChildRelayPull = "next" | "hold";

type ChildDriveResult =
  | Awaited<ReturnType<SuspendableChildHandle["next"]>>
  | { kind: "held" };

/**
 * How this container addresses a body `awaitSignal` it relays.
 * `"name"` keeps the name FIFO (a loop that is itself the addressable
 * run). `"correlation"` mints an id on each fresh relay park so a
 * delivery for one park cannot satisfy the next.
 */
type SignalRelayAddressing = "name" | "correlation";

/**
 * Drive one occurrence's suspendable-child body to terminal: commit
 * `ChildSpawned`, spawn the body, re-link a crash-recovered park, proxy each of
 * the body's parks up on THIS run's own park machinery over `containerStepId`
 * (approval -> `parkOnSignal`/`resume`; author `awaitSignal` -> signal-relay),
 * then buffer `ChildCompleted` for the caller's next durable write (an abort
 * teardown's `ChildCompleted` is flushed at once). Returns
 * only the terminal status; a body's step outputs live in the child log, so a
 * caller that needs them hydrates them from there and this seam stays free of
 * occurrence-divergent concerns.
 *
 * The drive is agnostic to where an occurrence's input comes from: `input` is
 * supplied by the caller, and everything occurrence-divergent stays there too --
 * the terminal-is-final vs tolerate policy and the re-arm that produces the next
 * occurrence's input. `runOnTrigger` is the caller, one occurrence per trigger
 * event. `containerStepId` is both the proxy-park step and the child's
 * `parentStepId`; a caller that proxy-parks on a step other than the child's
 * parent would need a second knob.
 */
async function driveSuspendableOccurrence(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  args: {
    childRunId: string;
    bodyRef: string;
    input: unknown;
    // A recovered body's relays, run before its queue is read.
    relays: readonly ChildRelay[];
    spawnSuspendableChild: SpawnSuspendableChild;
    lineage: RunLineage;
    abort: AbortSignal;
    signalRelayAddressing: SignalRelayAddressing;
  },
): Promise<{ terminalStatus: "completed" | "failed" | "cancelled" }> {
  const {
    childRunId,
    bodyRef,
    input,
    relays,
    spawnSuspendableChild,
    lineage,
    abort,
    signalRelayAddressing,
  } = args;

  let before = await reloadState(env, runId);
  if (!before.children.has(childRunId)) {
    const spawned: WorkflowEvent = {
      kind: "ChildSpawned",
      seq: before.lastSeq + 1,
      at: env.clock().toISOString(),
      stepId: containerStepId,
      childRunId,
      childDefinitionRef: bodyRef,
    };
    before = await commit(env, runId, spawned);
    void before;
  }
  // Flush the spawn record durable before the child runs so a resumed
  // parent log records the spawn ahead of any child-side work.
  await flush(env, runId);

  const bodyLog =
    relays.length > 0 ? await env.repoStore.read(childRunId) : undefined;
  const bodyTeardown = new AbortController();
  const child = await spawnSuspendableChild({
    definitionRef: bodyRef,
    childRunId,
    input,
    parentRunId: runId,
    parentStepId: containerStepId,
    signal: AbortSignal.any([abort, bodyTeardown.signal]),
    depth: lineage.depth,
    maxChildSpawnDepth: lineage.maxChildSpawnDepth,
    stepPathPrefix: [...lineage.stepPathPrefix, containerStepId],
    ...(bodyLog !== undefined ? { resumeFromEvents: bodyLog } : {}),
  });
  // A body whose log is gone starts over and surfaces its gates afresh, and
  // the relays below already carry out the first park on each name. A retired
  // relay carries none out, so the approval the body asks for again is relayed
  // afresh, under whichever id it comes back.
  const carriedOut =
    bodyLog?.length === 0
      ? relays.filter((relay) => relay.kind !== "signal-abandon").map(relayName)
      : [];

  let terminalStatus: "completed" | "failed" | "cancelled";
  // `pending` carries a body event already pulled by a signal-relay drive
  // below (its `next()` raced the signal), so the loop consumes it rather
  // than calling `next()` a second time and dropping it.
  let pending: ChildDriveResult | undefined;

  // A resumed body does not surface the parks already in its log, so each is
  // relayed here, one at a time, before the queue is read.
  let relayedTerminal: "completed" | "failed" | "cancelled" | undefined;
  try {
    for (const relay of relays) {
      let driven: ChildDriveResult;
      try {
        driven = await drivePlannedChildRelay(
          env,
          runId,
          containerStepId,
          child,
          relay,
          abort,
          signalRelayAddressing,
        );
      } catch (cause) {
        if (!(cause instanceof ChildRelayRetiredError)) throw cause;
        // The body left this approval and goes on, so the container does too.
        await abandonRelayIfOpen(env, runId, containerStepId, cause.parkName);
        continue;
      }
      if (driven.kind === "terminal") {
        relayedTerminal = driven.terminalStatus;
        break;
      }
      if (driven.kind !== "held") {
        throw new Error(
          `suspendable body ${childRunId} resume relay returned ${driven.kind}; a held relay does not read the queue`,
        );
      }
    }
  } catch (cause) {
    if (isHostStopped(cause) || env.hostStop?.aborted) {
      await waitChildDetached(child);
      rethrowIfHostStopped(env, cause);
    }
    // The run fails, so the body must not go on working. An abort stops it
    // already, and this close writes no `abortedTeardown`, so a resume under
    // `tolerate` would take the abort for a real failure.
    if (!abort.aborted) {
      await closeFailedChild(env, runId, childRunId, bodyTeardown, child);
    }
    throw cause;
  }

  try {
    for (;;) {
      if (relayedTerminal !== undefined) {
        terminalStatus = relayedTerminal;
        break;
      }
      const bodyEvent =
        pending ?? (await waitIdle((resume) => child.next(resume)));
      pending = undefined;
      if (bodyEvent.kind === "terminal") {
        terminalStatus = bodyEvent.terminalStatus;
        break;
      }
      if (bodyEvent.kind === "held") {
        throw new Error(
          `suspendable body ${childRunId} drive held a park; this drive reads the queue`,
        );
      }
      if (bodyEvent.kind === "park" || bodyEvent.kind === "signal-park") {
        const carried = carriedOut.indexOf(
          bodyEvent.kind === "park"
            ? signalName(bodyEvent.park.correlationId)
            : bodyEvent.name,
        );
        if (carried !== -1) {
          carriedOut.splice(carried, 1);
          continue;
        }
      }
      if (bodyEvent.kind === "park") {
        // A body step parked on an approval. Proxy it up on the SAME
        // correlation via THIS run's own park machinery, so the whole
        // deployment-runId approval path (registerSuspension/hub/deliver) is
        // reused unchanged and the approver sees the body step's real
        // snapshot; then relay the granted decision back into the child so the
        // body continues. A body that leaves the approval first, as a timed
        // step does, retires the container's wait so it can relay the next.
        try {
          pending = await awaitChildPark(
            env,
            runId,
            containerStepId,
            child,
            bodyEvent.park.correlationId,
            bodyEvent.park.approvalSnapshot,
            abort,
          );
        } catch (cause) {
          if (!(cause instanceof ChildRelayRetiredError)) throw cause;
          await abandonRelayIfOpen(env, runId, containerStepId, cause.parkName);
        }
        continue;
      }
      // A body step parked on an author `awaitSignal` gate. Proxy it up as a
      // signal-relay await on THIS container run over the SAME author name and
      // relay the resolved signal back into the body. The drive returns the
      // body's next event (its `next()` was consumed in the race), so continue
      // the loop with it.
      pending = await driveContainerSignalRelay(
        env,
        runId,
        containerStepId,
        child,
        bodyEvent.name,
        signalRelayAddressing,
        abort,
        "next",
        bodyEvent.timeout,
      );
    }
  } catch (cause) {
    if (isHostStopped(cause) || env.hostStop?.aborted) {
      await waitChildDetached(child);
      rethrowIfHostStopped(env, cause);
    }
    throw cause;
  }

  // A body can end under a relay of its approval, also before a crash that
  // leaves the await open with no relay to plan. Left open, the await would make
  // the container's next park read as a re-park of it, and no `SignalAwaited`
  // would name what the container then waits on.
  if (!abort.aborted) {
    const open = parentSignalAwait(
      await reloadState(env, runId),
      containerStepId,
    );
    if (open !== undefined && controlParkKindOf(open) === "approval") {
      await abandonRelayIfOpen(env, runId, containerStepId, open.name);
    }
  }

  let after = await reloadState(env, runId);
  if (after.children.get(childRunId)?.terminalStatus === undefined) {
    // Whether a `failed` terminal is a parent-cascade abort teardown (an
    // in-process body cannot self-cancel, so it settles `failed` locally when
    // the container aborts) rather than a genuine body failure.
    // `planOnTriggerResume` keys the section's end-vs-re-arm decision on the
    // durable record of this, the resume analog of the live `abort.aborted`
    // guard below.
    const abortedTeardown = terminalStatus === "failed" && abort.aborted;
    const completed: WorkflowEvent = {
      kind: "ChildCompleted",
      seq: after.lastSeq + 1,
      at: env.clock().toISOString(),
      childRunId,
      terminalStatus,
      ...(abortedTeardown ? { abortedTeardown: true } : {}),
    };
    after = await commit(env, runId, completed);
    void after;
    // The ChildCompleted stays buffered for the caller's next durable write;
    // an onTrigger section's re-arm park carries it in the same commit. Lost
    // to a crash, it is recovered: resume adopts the body again from its
    // terminal log, without running it a second time, and records the same
    // terminal. An abort teardown is the exception and is flushed at once.
    // Its record cannot be recovered that way: the resume's abort is not
    // aborted, so the new record would lack `abortedTeardown`, and a
    // `tolerate` section would re-arm rather than end. A drain can hold
    // back the section's settlement for its full timeout.
    if (abortedTeardown) {
      await flush(env, runId);
    }
  }

  return { terminalStatus };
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
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: OnTriggerPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  lineage: RunLineage,
): Promise<unknown> {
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
    await emitStepStartedWithValue(env, runId, primitive.id, {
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
    const plan = await planOnTriggerResume(
      env,
      primitive,
      [...lineage.stepPathPrefix, primitive.id],
      initial,
      log,
    );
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
          env,
          runId,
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
      env,
      runId,
      primitive.id,
      {
        childRunId,
        bodyRef,
        input: currentInput,
        relays: resumeRelays,
        spawnSuspendableChild,
        lineage,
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
      terminalStatus === "cancelled" ||
      (terminalStatus === "failed" &&
        (bodyFailurePolicyOf(primitive) !== "tolerate" || abort.aborted))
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
      env,
      runId,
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
 * Drive one body `signal-relay` await: proxy the body's author `awaitSignal`
 * gate up as a signal-relay await on the container over the SAME name, then
 * relay the resolved signal back into the body. Returns the body's next
 * event for the caller's loop to continue with.
 *
 * `bodyLeg` chooses how "the body moved on" is observed. `"next"` races
 * `child.next()` and is the leg of a live loop or onTrigger body: it is driven
 * one step at a time, so the next event is this gate moving on.
 * `"park-release"` is the leg of a childWorkflow and of every resume relay,
 * where the body can hold sibling parks at the same time, and `next` would
 * take a sibling off the queue and treat it as this park ending. That leg
 * watches the named park leave the await instead, and only then reads the
 * queue.
 *
 * BUFFER-FIFO (operator ruling): a signal is RELAYED, never dropped, on the
 * `"next"` leg. Emitting the container's `SignalAwaited` runs the reducer's
 * FIFO pairing:
 *   (a) the emit pre-consumes a signal queued before it (container reduces to
 *       in-flight) -- bind it from the log's pairing and relay, no await; or
 *   (b) the container is left awaiting -- race the signal's arrival against the
 *       body leg and against abort. Signal-first relays it directly; body-first
 *       retires the now-stale relay await (`SignalAwaitAbandoned`) unless a
 *       signal landed and was consumed during the race, in which case it is
 *       relayed idempotently. An untimed body gate has a single exit -- the
 *       signal always wins -- so this is byte-identical in shape to the
 *       approval proxy.
 *
 * The `"park-release"` leg reads the child park before it accepts a signal
 * that is already waiting. A gate that has moved on is not given that
 * signal. The parent's relay await is abandoned when it is still open, and
 * the signal already paired into the parent log is left there. A gate that
 * is still open takes that paired signal. The event is already committed,
 * so the relay does not append it again.
 */
function finishRelayPull(
  child: SuspendableChildHandle,
  pull: ChildRelayPull,
): Promise<ChildDriveResult> {
  if (pull === "hold") return Promise.resolve({ kind: "held" });
  return waitIdle((resume) => child.next(resume));
}

async function driveContainerSignalRelay(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  addressing: SignalRelayAddressing,
  abort: AbortSignal,
  bodyLeg: "next" | "park-release",
  timeout?: number,
  pull: ChildRelayPull = "next",
): Promise<ChildDriveResult> {
  const state = await reloadState(env, runId);

  // Name mode still assumes this container is the sole name-addressed
  // awaiter of `name`: the name replay is container-scoped, while the
  // reducer consumes by `state.steps` insertion order. A correlated park
  // is not on that queue. Correlation mode addresses by id, so another
  // step waiting on the same author name is not a conflict.
  if (addressing === "name") {
    for (const [otherStepId, otherStep] of state.steps) {
      if (
        otherStepId !== containerStepId &&
        otherStep.phase === "awaiting-signal" &&
        otherStep.awaitingSignal?.name === name &&
        otherStep.awaitingSignal.correlationId === undefined
      ) {
        throw new Error(
          `step ${containerStepId} signal-relay: step ${otherStepId} is ` +
            `already awaiting the same signal name ${name}; two steps ` +
            `awaiting the same signal name concurrently is not supported`,
        );
      }
    }
  }

  // A fresh correlated park mints once. Resume of a park that is still
  // open reuses the id already on that SignalAwaited and does not call
  // this path. The body gate stays the author name; the id is only the
  // address on this container's relay.
  const correlationId =
    addressing === "correlation" ? env.newId("corr") : undefined;
  const awaited: WorkflowEvent = {
    kind: "SignalAwaited",
    seq: state.lastSeq + 1,
    at: env.clock().toISOString(),
    stepId: containerStepId,
    signalName: name,
    parkKind: "signal-relay",
    ...(correlationId !== undefined ? { correlationId } : {}),
    // The deadline is part of the relay await. A parent that resumes before
    // it has recorded its own await reads this field and keeps a timed gate
    // timed. An untimed relay omits it.
    ...(timeout !== undefined
      ? {
          timeoutAt: new Date(env.clock().getTime() + timeout).toISOString(),
        }
      : {}),
  };
  // The chain gives the event its seq from the state it holds when the
  // commit's turn comes. A sibling step can commit after the read above,
  // so `awaited.seq` is only a guess. The returned state ends at the
  // `SignalAwaited`, which is the one event this commit appends.
  const awaitSeq = (await commit(env, runId, awaited)).lastSeq;
  await flush(env, runId);
  const afterEmit = await reloadState(env, runId);

  if (afterEmit.steps.get(containerStepId)?.phase === "in-flight") {
    // (a) PRE-CONSUME: the emit consumed a signal queued before it. Bind it
    // from the log's FIFO pairing and relay -- the body's gate is already
    // satisfiable, so there is nothing to await. The park-release leg
    // checks the child first: `next` can still be holding this park after
    // the gate left the await, and delivering then takes the signal path
    // or throws once the child channel has stopped.
    const log = await env.repoStore.read(runId);
    const bound = boundSignalForContainerAwait(
      log,
      name,
      containerStepId,
      awaitSeq,
    );
    if (bound === undefined) {
      throw new Error(
        `step ${containerStepId} signal-relay: the emit pre-consumed a ` +
          `queued ${name} signal but no paired SignalReceived is in the log`,
      );
    }
    if (bodyLeg === "park-release") {
      const snapshot = await child.readParkRelease(name);
      if (snapshot.kind !== "open") {
        return closeChildRelayWithoutDelivery(
          env,
          runId,
          containerStepId,
          child,
          name,
          snapshot,
          pull,
        );
      }
    }
    await child.deliverSignal(name, bound.payload, bound.signalId);
    return finishRelayPull(child, pull);
  }

  // (b) The container is awaiting. If THIS container is itself a suspendable
  // child (its env carries an `onSignalPark` sink), surface the relay await up
  // to its parent so the parent relays a delivery down into this container's
  // owned channel -- the same way the body's leaf gate surfaced up to here.
  // Nesting composes: a loop inside a loop, an onTrigger section, or a
  // `childWorkflow` proxies the park one layer at a time until it reaches the
  // addressable run. An unset sink means this run owns that outermost channel.
  // A loop or onTrigger body inherits this run's flag, so its untimed gate
  // fails in `parkOnSignalResult` before it is surfaced. A `childWorkflow`
  // forces the child's flag true. The spawn step refuses an untimed relay
  // before calling this drive when this run's own flag is false, and this
  // run writes no suspension for that relay. A timed gate still reaches
  // this drive, and its timer can win the race, so the notify below carries
  // that timeout for the next layer. A parked `childWorkflow` survives a
  // process restart. Resume re-enters this drive for a park the parent never
  // recorded, on the park-release leg. A relay the parent already recorded
  // is raced from that record and does not emit a second `SignalAwaited`.
  // Fired on the fresh drive only, after the durable relay await above. Each
  // level re-establishes from its own durable await, so a re-established
  // relay reports `onSignalAwaiter` instead of a second park.
  if (env.onSignalPark !== undefined) {
    env.onSignalPark({
      runId,
      name,
      ...(timeout !== undefined ? { timeout } : {}),
    });
  }

  // Race the signal's arrival against the body advancing on its own.
  return raceContainerSignalRelay(
    env,
    runId,
    containerStepId,
    child,
    name,
    awaitSeq,
    correlationId,
    abort,
    bodyLeg,
    pull,
  );
}

/**
 * The container's relay await is stale: the body left the park, or the child
 * run ended, before the signal arrived. Retire it when it is still open,
 * naming its correlation so a reader retires that park and not another.
 * A signal that landed and was consumed during the race is relayed
 * idempotently instead, and the await is not abandoned.
 */
async function abandonRelayIfOpen(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  name: string,
): Promise<boolean> {
  const afterRace = await reloadState(env, runId);
  const container = afterRace.steps.get(containerStepId);
  if (
    container?.phase !== "awaiting-signal" ||
    container.awaitingSignal?.name !== name
  ) {
    return false;
  }
  const correlationId = container.awaitingSignal.correlationId;
  const retire = await reloadState(env, runId);
  const abandoned: WorkflowEvent = {
    kind: "SignalAwaitAbandoned",
    seq: retire.lastSeq + 1,
    at: env.clock().toISOString(),
    stepId: containerStepId,
    signalName: name,
    ...(correlationId !== undefined ? { correlationId } : {}),
  };
  await commit(env, runId, abandoned);
  await flush(env, runId);
  return true;
}

async function settleStaleSignalRelay(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  awaitSeq: number,
): Promise<void> {
  if (await abandonRelayIfOpen(env, runId, containerStepId, name)) {
    return;
  }
  const log = await env.repoStore.read(runId);
  const bound = boundSignalForContainerAwait(
    log,
    name,
    containerStepId,
    awaitSeq,
  );
  if (bound !== undefined) {
    await child.deliverSignal(name, bound.payload, bound.signalId);
  }
}

type ChildParkSnapshot = Awaited<
  ReturnType<SuspendableChildHandle["readParkRelease"]>
>;

/**
 * The named child gate is no longer open. Retire the parent's relay await
 * when it is still open, and do not deliver. A `SignalReceived` already in
 * the parent log stays there: unwriting it is not this layer's job, and
 * delivering it would take a path the gate has left.
 */
async function closeChildRelayWithoutDelivery(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  read: Exclude<ChildParkSnapshot, { kind: "open" }>,
  pull: ChildRelayPull,
): Promise<ChildDriveResult> {
  await abandonRelayIfOpen(env, runId, containerStepId, name);
  if (read.kind === "terminal") {
    return { kind: "terminal", terminalStatus: read.terminalStatus };
  }
  return finishRelayPull(child, pull);
}

type ChildParkRelease = Awaited<
  ReturnType<SuspendableChildHandle["waitForParkRelease"]>
>;

/**
 * Watched arm of a container signal-relay, for a container whose body can
 * hold sibling parks: a childWorkflow, and any container on resume. Racing
 * `next` would consume a sibling and retire this relay while the body gate is
 * still parked. Watch the named park instead. A sibling does not resolve the
 * watch. The queue is read only after this park has a decision, has left the
 * await, or the body run has ended. A correlated await takes only a signal
 * for its id. `onWaiting` runs as in `awaitSignalFor`: once both waits exist
 * and the log holds no signal for this await.
 */
async function raceChildSignalRelease(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  awaitSeq: number,
  correlationId: string | undefined,
  abort: AbortSignal,
  pull: ChildRelayPull,
  onWaiting?: () => void,
): Promise<ChildDriveResult> {
  // A signal already on the channel resolves before the watch's first
  // read. Snapshot first, and do not start the wait when the gate has
  // already moved on, so that signal stays queued instead of being recorded
  // as relayed.
  const before = await child.readParkRelease(name);
  if (before.kind !== "open") {
    return closeChildRelayWithoutDelivery(
      env,
      runId,
      containerStepId,
      child,
      name,
      before,
      pull,
    );
  }
  throwIfHostStopped(env);
  const raceAbort = new AbortController();
  const detachRaceAbort = bridgeAbort(abort, () => {
    raceAbort.abort();
  });
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, () => {
          raceAbort.abort();
        });
  const idle = createIdleWait();
  const onSignal = idle.waker();
  const onRelease = idle.waker();
  const signalWait = env.signalChannel
    .awaitNext(name, onSignal, raceAbort.signal, correlationId)
    .then((r) => ({ tag: "signal" as const, r }));
  const releaseWait = child
    .waitForParkRelease(name, raceAbort.signal, onRelease)
    .then((rel) => ({ tag: "release" as const, rel }));
  // An abort during the read below rejects both waits before anything else
  // handles them.
  void signalWait.catch(() => undefined);
  void releaseWait.catch(() => undefined);
  // The channel tails from the moment `awaitNext` is called, so a signal
  // committed before that wait is only in the log. Both waits are already
  // started: a signal or a release during this read is still observed, and
  // a signal that arrived earlier is taken here. That event is already
  // committed. Relay it while the child gate is open, and do not append a
  // second `SignalReceived`. A gate that has left the park is not given it.
  let logged: { payload: unknown; signalId: string } | undefined;
  try {
    if (correlationId === undefined) {
      logged = await findBoundSignalForAwait(env, runId, containerStepId, name);
    } else {
      const log = await env.repoStore.read(runId);
      throwIfHostStopped(env);
      logged = boundSignalForContainerAwait(
        log,
        name,
        containerStepId,
        awaitSeq,
      );
    }
  } catch (cause) {
    raceAbort.abort();
    detachRaceAbort();
    detachHostStop?.();
    await signalWait.catch(() => undefined);
    await releaseWait.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  }
  if (logged !== undefined) {
    // Stop the watch before the delivery. The child's own SignalReceived
    // would otherwise look like the gate timing out.
    raceAbort.abort();
    detachRaceAbort();
    detachHostStop?.();
    await signalWait.catch(() => undefined);
    await releaseWait.catch(() => undefined);
    const again = await child.readParkRelease(name);
    if (again.kind !== "open") {
      return closeChildRelayWithoutDelivery(
        env,
        runId,
        containerStepId,
        child,
        name,
        again,
        pull,
      );
    }
    await child.deliverSignal(name, logged.payload, logged.signalId);
    return finishRelayPull(child, pull);
  }
  let outcome:
    | { tag: "signal"; r: { payload: unknown; signalId: string } }
    | { tag: "release"; rel: ChildParkRelease };
  onWaiting?.();
  try {
    outcome = await idle.wait(Promise.race([signalWait, releaseWait]), [
      onSignal,
      onRelease,
    ]);
  } catch (cause) {
    raceAbort.abort();
    await signalWait.catch(() => undefined);
    await releaseWait.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachRaceAbort();
    detachHostStop?.();
  }

  if (outcome.tag === "signal") {
    // Stop the watch before the delivery. The child's own SignalReceived
    // would otherwise look like the gate timing out. Re-read before the
    // commit: the gate can leave the await in the window after a snapshot
    // that said it was open, and the channel has already taken the signal.
    raceAbort.abort();
    await releaseWait.catch(() => undefined);
    const again = await child.readParkRelease(name);
    if (again.kind !== "open") {
      return closeChildRelayWithoutDelivery(
        env,
        runId,
        containerStepId,
        child,
        name,
        again,
        pull,
      );
    }
    const beforeCommit = await reloadState(env, runId);
    const received: WorkflowEvent = {
      kind: "SignalReceived",
      seq: beforeCommit.lastSeq + 1,
      at: env.clock().toISOString(),
      signalName: name,
      signalId: outcome.r.signalId,
      payload: outcome.r.payload,
      ...(correlationId !== undefined ? { correlationId } : {}),
    };
    await commit(env, runId, received);
    await flush(env, runId);
    await child.deliverSignal(name, outcome.r.payload, outcome.r.signalId);
    return finishRelayPull(child, pull);
  }

  raceAbort.abort();
  await signalWait.catch(() => undefined);
  // The watch won, so this gate has left the await. A host delivery can
  // already have paired `SignalReceived` into the parent log while
  // `awaitNext` is still pending. Relaying that signal takes the path
  // the gate has left, and a settled child channel throws on delivery.
  return closeChildRelayWithoutDelivery(
    env,
    runId,
    containerStepId,
    child,
    name,
    outcome.rel,
    pull,
  );
}

/**
 * The awaiting arm of a container signal-relay: the container's
 * `SignalAwaited(name, "signal-relay")` at `awaitSeq` is durable and the body
 * is parked on `name`; race the signal's live arrival against the body
 * leg and against abort, then relay or retire. The fresh drive
 * ({@link driveContainerSignalRelay}, which just emitted the await) enters
 * here. A `signal-reestablish` relay on resume, whose re-spawned body re-parks
 * on `name` silently, re-drives its durable await on the park-release leg
 * directly, without a re-emit. `"next"` is the live loop and onTrigger leg and
 * returns the body's next event. `"park-release"` is the leg of every resume
 * relay and of a live childWorkflow.
 */
async function raceContainerSignalRelay(
  env: WorkflowRuntimeEnv,
  runId: string,
  containerStepId: string,
  child: SuspendableChildHandle,
  name: string,
  awaitSeq: number,
  correlationId: string | undefined,
  abort: AbortSignal,
  bodyLeg: "next" | "park-release",
  pull: ChildRelayPull = "next",
): Promise<ChildDriveResult> {
  if (bodyLeg === "park-release") {
    return raceChildSignalRelease(
      env,
      runId,
      containerStepId,
      child,
      name,
      awaitSeq,
      correlationId,
      abort,
      pull,
    );
  }
  if (pull === "hold") {
    throw new Error(
      `step ${containerStepId} signal-relay on ${name} cannot hold the queue on the next leg`,
    );
  }
  // `awaitNext` rejects on `raceAbort`; `next()` returns a terminal when the
  // body is cancelled, so abort is threaded through the awaitNext leg.
  throwIfHostStopped(env);
  const raceAbort = new AbortController();
  const onOuterAbort = (): void => {
    raceAbort.abort();
  };
  const detachOuterAbort = bridgeAbort(abort, onOuterAbort);
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, onOuterAbort);
  const idle = createIdleWait();
  const onNext = idle.waker();
  const race = { idle, waker: onNext };
  const waited =
    correlationId === undefined
      ? awaitSignalFor(env, runId, containerStepId, name, raceAbort.signal, {
          race,
        })
      : awaitSignalFor(env, runId, containerStepId, name, raceAbort.signal, {
          correlationId,
          race,
        });
  const pSignal = waited.then((r) => ({ tag: "signal" as const, r }));
  const pNext = child.next(onNext).then((ev) => ({ tag: "next" as const, ev }));
  let outcome:
    | {
        tag: "signal";
        r: { payload: unknown; signalId: string; correlationId?: string };
      }
    | { tag: "next"; ev: Awaited<ReturnType<SuspendableChildHandle["next"]>> };
  try {
    outcome = await Promise.race([pSignal, pNext]);
  } catch (cause) {
    // awaitNext rejected: the outer abort fired (the run is tearing down).
    // Drain the still-pending next() so it does not leak, then propagate.
    raceAbort.abort();
    await pSignal.catch(() => undefined);
    await pNext.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachOuterAbort();
    detachHostStop?.();
  }

  if (outcome.tag === "signal") {
    // The awaited signal arrived live. Commit its SignalReceived so a
    // channel that did not write the blob still records it. A host
    // delivery already in the log is not appended again. Then relay it
    // into the body and take the body's next event.
    const before = await reloadState(env, runId);
    const received: WorkflowEvent = {
      kind: "SignalReceived",
      seq: before.lastSeq + 1,
      at: env.clock().toISOString(),
      signalName: name,
      signalId: outcome.r.signalId,
      payload: outcome.r.payload,
      ...(outcome.r.correlationId !== undefined
        ? { correlationId: outcome.r.correlationId }
        : {}),
    };
    await commit(env, runId, received);
    await flush(env, runId);
    await child.deliverSignal(name, outcome.r.payload, outcome.r.signalId);
    return (await idle.wait(pNext, [onNext])).ev;
  }

  // The body produced its next event before the signal arrived: its gate timed
  // out and it moved on, so the container's relay await is stale. Stop the
  // outstanding awaitNext, then disambiguate whether a signal landed and was
  // consumed during the race.
  raceAbort.abort();
  await pSignal.catch(() => undefined);
  await settleStaleSignalRelay(
    env,
    runId,
    containerStepId,
    child,
    name,
    awaitSeq,
  );
  return outcome.ev;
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
  env: WorkflowRuntimeEnv,
  primitive: OnTriggerPrimitive,
  bodyStepPathPrefix: readonly string[],
  state: RunState,
  log: readonly WorkflowEvent[],
): Promise<OnTriggerResumePlan<ChildRelay>> {
  const plan = await finishOnTriggerResume(
    primitive,
    state,
    log,
    (childRunId) => bodyLogForRelays(env, childRunId, bodyStepPathPrefix),
    env.clock().getTime(),
  );
  if (plan.kind !== "relink-body") return plan;
  const childRunId = recordedSectionBodyRunId(
    state.runId,
    primitive.id,
    plan.eventIndex,
    state.children,
  );
  const childLog = await bodyLogForRelays(env, childRunId, bodyStepPathPrefix);
  return {
    ...plan,
    relays: await loadPlannedRelays(
      env,
      `onTrigger ${primitive.id}`,
      childRunId,
      bodyStepPathPrefix,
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
  if (
    child.terminalStatus === "cancelled" ||
    (child.terminalStatus === "failed" &&
      (bodyFailurePolicyOf(primitive) !== "tolerate" ||
        child.abortedTeardown === true))
  ) {
    return {
      kind: "terminal-is-final",
      eventIndex,
      terminalStatus: child.terminalStatus,
    };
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
    if (
      container !== undefined &&
      container.phase === "awaiting-signal" &&
      container.awaitingSignal !== undefined &&
      controlParkKindOf(container.awaitingSignal) === "input"
    ) {
      return {
        kind: "reawait-input",
        eventIndex,
        existingSignalName: container.awaitingSignal.name,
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
  if (container === undefined) {
    throw new Error(
      `onTrigger ${primitive.id} resume: body child ${childRunId} is in flight but the container step has no reduced state`,
    );
  }
  if (
    container.phase === "awaiting-signal" &&
    container.awaitingSignal !== undefined &&
    controlParkKindOf(container.awaitingSignal) === "input"
  ) {
    throw new Error(
      `onTrigger ${primitive.id} resume: container is parked on an input channel while body child ${childRunId} is still in flight`,
    );
  }
  // Re-link the body: re-establish the relay the section awaits, hand on input
  // delivered to it but not to the body, and relay every park the body holds
  // that the section never relayed. A body that holds none re-adopts from its
  // own log, and its own resume classifier decides its terminal: a `sleep`
  // resumes via `isResumableSleepStep`, a mid-flight `childWorkflow`
  // reattaches, a mid-flight `map` records `RunFailed`, and a crashed agent step
  // settles a terminal `StepFailed`. A `tolerate` section absorbs either of the
  // last two before it re-arms.
  const childLog = [...(await loadChild(childRunId))];
  const sinceSeq = childSpawnSeq(log, childRunId);
  if (childLog.length === 0) {
    return {
      kind: "relink-body",
      eventIndex,
      relays: containerRelays(primitive.id, log, state, sinceSeq),
      startsOverWith: onTriggerEventInput(
        primitive.id,
        log,
        eventIndex,
        sinceSeq,
      ),
    };
  }
  const relays = planChildRelays(
    `onTrigger ${primitive.id}`,
    primitive.id,
    childRunId,
    log,
    state,
    childLog,
    resumeFromLog(childRunId, childLog),
    nowMs,
    sinceSeq,
    "retire",
  );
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
  env: WorkflowRuntimeEnv,
  primitive: LoopPrimitive,
  runId: string,
  bodyStepPathPrefix: readonly string[],
  state: RunState,
  log: readonly WorkflowEvent[],
  iteration: number,
): Promise<ChildRelay[]> {
  const childRunId = loopBodyRunId(runId, primitive.id, iteration);
  const childLog = await bodyLogForRelays(env, childRunId, bodyStepPathPrefix);
  return loadPlannedRelays(
    env,
    `loop ${primitive.id}`,
    childRunId,
    bodyStepPathPrefix,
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
  const container = state.steps.get(primitive.id);
  if (container === undefined) {
    throw new Error(
      `loop ${primitive.id} resume: body child ${childRunId} is in flight but the container step has no reduced state`,
    );
  }
  if (
    container.phase === "awaiting-signal" &&
    container.awaitingSignal !== undefined &&
    controlParkKindOf(container.awaitingSignal) === "input"
  ) {
    throw new Error(
      `loop ${primitive.id} resume: container is parked on an input channel while body child ${childRunId} is still in flight`,
    );
  }
  // On an inconsistent store the body's log is gone: the forward drive re-runs
  // the body, and the container re-links what it held itself.
  if (childLog.length === 0) {
    return containerRelays(
      primitive.id,
      log,
      state,
      childSpawnSeq(log, childRunId),
    );
  }
  return planChildRelays(
    `loop ${primitive.id}`,
    primitive.id,
    childRunId,
    log,
    state,
    childLog,
    resumeFromLog(childRunId, childLog),
    nowMs,
    childSpawnSeq(log, childRunId),
    "retire",
  );
}

// Only a top-level onTrigger section parks on an input channel, and the live
// drive of a child or body run refuses one. No current run writes an open
// input park to a child log, so a resume of a child log that holds one fails
// here and the container does not relay the park.
function refuseInputRelays(
  container: string,
  childRunId: string,
  parks: readonly OpenChildPark[],
): RelayableChildPark[] {
  const relayable: RelayableChildPark[] = [];
  for (const park of parks) {
    if (park.kind === "input") {
      throw new Error(
        `${container} resume: child run ${childRunId} is parked on an input channel; a child or body run cannot re-arm an input park`,
      );
    }
    relayable.push(park);
  }
  return relayable;
}

/**
 * A body whose log is gone starts over and asks again for every input delivered
 * since its spawn at `sinceSeq`, except the open await at `keepSeq`. It fails
 * here rather than waiting forever for input that is not coming again: the host
 * channel writes a hand-down to the body's log, where one that beats the body's
 * `RunStarted` is rejected.
 */
function refuseHandedOnInput(
  stepId: string,
  log: readonly WorkflowEvent[],
  sinceSeq: number,
  keepSeq: number | undefined,
): void {
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      event.seq > sinceSeq &&
      event.seq !== keepSeq &&
      boundSignalForContainerAwait(log, event.signalName, stepId, event.seq) !==
        undefined
    ) {
      throw new Error(
        `step ${stepId} resume: its body lost its log after ${event.signalName} was delivered, which cannot be handed to it again`,
      );
    }
  }
}

/**
 * What a container does about the relay it awaits for a body whose log is
 * gone. Only its awaits after `sinceSeq`, the body's spawn, are this body's.
 */
function containerRelays(
  stepId: string,
  log: readonly WorkflowEvent[],
  state: RunState,
  sinceSeq: number,
): PlannedChildRelay[] {
  const awaiting = parentSignalAwait(state, stepId);
  if (awaiting !== undefined) {
    const awaitSeq = lastAwaitSeq(log, stepId, awaiting.name, sinceSeq);
    refuseHandedOnInput(stepId, log, sinceSeq, awaitSeq);
    if (controlParkKindOf(awaiting) === "signal-relay") {
      return awaitSeq === undefined
        ? []
        : [{ kind: "signal-reestablish", name: awaiting.name, awaitSeq }];
    }
    // The body asks for its approval again, so this await is retired and the
    // new ask is relayed afresh.
    return [{ kind: "signal-abandon", name: awaiting.name }];
  }
  refuseHandedOnInput(stepId, log, sinceSeq, undefined);
  return [];
}

/**
 * Whether a crash-recovered container can be re-attached, judged by the same
 * planners the runtime drives. `rejected` is a planner throw (caught here so
 * a caller can release instead of letting it escape). `reenter` is a child
 * the forward drive re-adopts that is not itself a park.
 */
export type OccurrenceReattach =
  | { readonly kind: "parked"; readonly childRunId?: string }
  | { readonly kind: "reenter"; readonly childRunId: string }
  | { readonly kind: "open" }
  | { readonly kind: "rejected" };

// Retiring a relay the body has left gives the run nothing to wait on.
function holdsPark(relays: readonly PlannedChildRelay[]): boolean {
  return relays.some((relay) => relay.kind !== "signal-abandon");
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
 * Bind the signal a container `signal-relay` await consumed, by REPLAYING the
 * reducer's FIFO signal pairing over the container's durable log. The reducer
 * owns the queue -- `handleSignalReceived` queues a signal with no awaiter and
 * `handleSignalAwaited` consumes the queue head -- so recovering WHICH signal
 * paired with the await at `awaitSeq` means replaying that exact pairing, not
 * re-heuristicking it. A newest-observed heuristic will not do here: it returns the
 * NEWEST observed `SignalReceived` for the name, whereas the reducer consumes
 * the OLDEST queued one, so under multiple queued signals for a name it binds
 * the wrong payload.
 *
 * Two reducer behaviors the pairing depends on, both replayed here:
 *   - dedup by `signalId`: the reducer skips an id already in
 *     `observedSignalIds`. Replay does the same. A second blob is not
 *     required; a log that already has one still skips that id.
 *   - retire an abandoned awaiter: `SignalAwaitAbandoned` drops the awaiter, so
 *     a later signal queues rather than pairing with the retired await; the
 *     replay pops the container's active waiter on abandon to match. The
 *     container awaits a given name single-file, so at most one unpaired waiter
 *     exists at any point.
 *
 * PRECONDITION: `log` is the COMPLETE parent-run log from seq 1. The replay
 * reconstructs the reducer's queue/waiters from `emptyState`, so a windowed
 * suffix would start mid-stream and mis-pair; a non-full log fails loud below.
 *
 * ASSUMPTION for a name-addressed await: a UNIQUE container awaiter per name
 * in the parent run. The name replay filters `SignalAwaited` /
 * `SignalAwaitAbandoned` to `containerStepId` and ignores events that carry
 * `correlationId`, which matches the reducer only while this container is the
 * sole name-addressed step awaiting the name. A correlated park is not on
 * that queue. An await that itself carries `correlationId` binds by that id
 * instead, and a name mismatch against the park holding the id dedups without
 * queueing, matching `handleSignalReceived`.
 */
// Exported for direct unit tests: the reducer-FIFO-replay binding is the
// correctness crux of the signal-relay pass, and its correction cases (dedup,
// FIFO-oldest, abandon-retire) are only reachable on the pre-consume/race-landed
// log-read paths, so they are proven against constructed logs rather than only
// through the runtime driver.
export function boundSignalForContainerAwait(
  log: readonly WorkflowEvent[],
  name: string,
  containerStepId: string,
  awaitSeq: number,
): { payload: unknown; signalId: string } | undefined {
  if (log.length > 0 && log[0]?.seq !== 1) {
    throw new Error(
      `boundSignalForContainerAwait requires the full run log from seq 1; got ` +
        `a log starting at seq ${String(log[0]?.seq)} (a windowed suffix would ` +
        `mis-pair the reducer's FIFO)`,
    );
  }
  const correlationId = correlationIdAt(log, awaitSeq);
  if (correlationId !== undefined) {
    return bindCorrelatedContainerAwait(
      log,
      name,
      containerStepId,
      awaitSeq,
      correlationId,
    );
  }
  const queue: { payload: unknown; signalId: string }[] = [];
  const waiters: number[] = [];
  const pairing = new Map<number, { payload: unknown; signalId: string }>();
  const observed = new Set<string>();
  for (const event of log) {
    if (event.kind === "SignalReceived") {
      if (observed.has(event.signalId)) continue;
      observed.add(event.signalId);
      if (event.correlationId !== undefined || event.signalName !== name) {
        continue;
      }
      const waiter = waiters.shift();
      if (waiter !== undefined) {
        pairing.set(waiter, {
          payload: event.payload,
          signalId: event.signalId,
        });
      } else {
        queue.push({ payload: event.payload, signalId: event.signalId });
      }
    } else if (
      event.kind === "SignalAwaited" &&
      event.correlationId === undefined &&
      event.signalName === name &&
      event.stepId === containerStepId
    ) {
      const head = queue.shift();
      if (head !== undefined) {
        pairing.set(event.seq, head);
      } else {
        waiters.push(event.seq);
      }
    } else if (
      event.kind === "SignalAwaitAbandoned" &&
      event.correlationId === undefined &&
      event.signalName === name &&
      event.stepId === containerStepId
    ) {
      waiters.pop();
    }
  }
  return pairing.get(awaitSeq);
}

function correlationIdAt(
  log: readonly WorkflowEvent[],
  awaitSeq: number,
): string | undefined {
  for (const event of log) {
    if (event.kind === "SignalAwaited" && event.seq === awaitSeq) {
      return event.correlationId;
    }
  }
  return undefined;
}

/**
 * Bind a container await that carries `correlationId`. Dedup is still
 * run-wide. A delivery for this id pairs only when `signalName` matches;
 * a delivery for this id against a park held under a different name is
 * deduped and not queued. Events for other ids do not enter this queue.
 */
function bindCorrelatedContainerAwait(
  log: readonly WorkflowEvent[],
  name: string,
  containerStepId: string,
  awaitSeq: number,
  correlationId: string,
): { payload: unknown; signalId: string } | undefined {
  const queue: { payload: unknown; signalId: string; signalName: string }[] =
    [];
  const waiters: { seq: number; signalName: string; stepId: string }[] = [];
  const pairing = new Map<number, { payload: unknown; signalId: string }>();
  const observed = new Set<string>();
  for (const event of log) {
    if (event.kind === "SignalReceived") {
      if (observed.has(event.signalId)) continue;
      observed.add(event.signalId);
      if (event.correlationId !== correlationId) continue;
      const waiterIndex = waiters.findIndex(
        (waiter) => waiter.signalName === event.signalName,
      );
      const waiter = waiterIndex >= 0 ? waiters[waiterIndex] : undefined;
      if (waiter !== undefined) {
        waiters.splice(waiterIndex, 1);
        pairing.set(waiter.seq, {
          payload: event.payload,
          signalId: event.signalId,
        });
      } else if (waiters.length === 0) {
        queue.push({
          payload: event.payload,
          signalId: event.signalId,
          signalName: event.signalName,
        });
      }
    } else if (
      event.kind === "SignalAwaited" &&
      event.correlationId === correlationId
    ) {
      const headIndex = queue.findIndex(
        (item) => item.signalName === event.signalName,
      );
      const head = headIndex >= 0 ? queue[headIndex] : undefined;
      if (head !== undefined) {
        queue.splice(headIndex, 1);
        if (event.stepId === containerStepId && event.signalName === name) {
          pairing.set(event.seq, {
            payload: head.payload,
            signalId: head.signalId,
          });
        }
      } else {
        waiters.push({
          seq: event.seq,
          signalName: event.signalName,
          stepId: event.stepId,
        });
      }
    } else if (
      event.kind === "SignalAwaitAbandoned" &&
      (event.correlationId === undefined ||
        event.correlationId === correlationId)
    ) {
      const waiterIndex = waiters.findIndex(
        (waiter) =>
          waiter.stepId === event.stepId &&
          waiter.signalName === event.signalName,
      );
      if (waiterIndex >= 0) waiters.splice(waiterIndex, 1);
    }
  }
  return pairing.get(awaitSeq);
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
  const terminalStatus = child?.terminalStatus;
  if (
    terminalStatus === "cancelled" ||
    (terminalStatus === "failed" &&
      (child?.abortedTeardown === true || policy !== "tolerate"))
  ) {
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
 * Resolve every `StepCompleted` output in a loop iteration's child log to a
 * value, keyed by the body step id. The suspendable-child drive returns only a
 * terminal status, so the loop reads the iteration's own (durable) child run to
 * rebuild the step-output record its scoped `StepCompleted` records and its
 * `while`/`carry` functions consume -- the same shape the former in-process
 * iteration returned directly.
 */
async function hydrateChildOutputs(
  env: WorkflowRuntimeEnv,
  childRunId: string,
): Promise<Record<string, unknown>> {
  const outputs: Record<string, unknown> = {};
  const log = await env.repoStore.read(childRunId);
  for (const event of log) {
    if (event.kind === "StepCompleted") {
      outputs[event.stepId] = await env.blobs.resolveRef(event.output.ref);
    }
  }
  return outputs;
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
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: LoopPrimitive,
  outcome: "converged" | "exhausted",
  abort: AbortSignal,
): Promise<void> {
  const normalDependents = Object.entries(definition.steps)
    .filter(
      ([id, p]) =>
        id !== primitive.onExhausted &&
        (p.after?.includes(primitive.id) ?? false),
    )
    .map(([id]) => id);
  const onExhausted = [primitive.onExhausted];
  const notSelected = outcome === "converged" ? onExhausted : normalDependents;
  const selected = outcome === "converged" ? normalDependents : onExhausted;

  const toSkip = collectBranchClosure(definition, notSelected, selected);
  const sentinel = { skipped: true, loopId: primitive.id, outcome };
  await emitSkipClosure(env, runId, definition, toSkip, sentinel, abort);
}

/**
 * Prune around an onFailure unit whose terminal is already written, the mirror
 * of `routeLoopOutcome`. A routed failure prunes the unit's normal
 * after-dependents and spares the handler branch; a failure that did not route
 * prunes the handler branch and spares the normal dependents. A diamond-join
 * reachable from the spared side stays live (the `collectBranchClosure` guard).
 * A live outcome writes the same skips with its terminal instead
 * (`recordHandlerSkips`). This covers the resume pass, which completes a routed
 * unit's prune before it schedules anything, and a failure that did not route,
 * which is safe to prune after its terminal because the scheduler never offers
 * a handler off such a unit.
 */
async function pruneAroundRoute(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  unitId: string,
  handlerId: string,
  settled: "routed" | "failed",
  abort: AbortSignal,
): Promise<void> {
  const { toSkip, sentinel } = onFailurePrune(
    definition,
    unitId,
    handlerId,
    settled,
  );
  await emitSkipClosure(env, runId, definition, toSkip, sentinel, abort);
}

// The closure an onFailure unit's outcome prunes, and the sentinel each
// skipped member records.
function onFailurePrune(
  definition: WorkflowDefinition,
  unitId: string,
  handlerId: string,
  settled: "routed" | "completed" | "failed",
): { toSkip: readonly string[]; sentinel: unknown } {
  const normalDependents = Object.entries(definition.steps)
    .filter(
      ([id, p]) => id !== handlerId && (p.after?.includes(unitId) ?? false),
    )
    .map(([id]) => id);
  const handler = [handlerId];
  const notSelected = settled === "routed" ? normalDependents : handler;
  const selected = settled === "routed" ? handler : normalDependents;
  return {
    toSkip: collectBranchClosure(definition, notSelected, selected),
    sentinel: { skipped: true, onFailureStepId: unitId, settled },
  };
}

/**
 * Skip the handler branch of each onFailure unit whose failure did not route:
 * one whose work succeeded but whose terminal could not land, that the run
 * stopped, whose child was cancelled, or that failed before it started. The
 * scheduler never offers the handler off such a unit, so the run cannot finish
 * until the branch is skipped. A failure a resume would route were it lost is
 * already durable (`commitUnroutedFailure`), so a skip that cannot be written
 * does not turn it into a route. A unit whose runner is still in flight may
 * yet retry, so it waits for the runner to return.
 */
async function skipUnroutedHandlerBranches(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  state: RunState,
  inFlight: ReadonlySet<string>,
  abort: AbortSignal,
): Promise<RunState> {
  let skipped = false;
  for (const [unitId, unit] of Object.entries(definition.steps)) {
    const onFailure = onFailureOf(unit);
    if (onFailure === undefined || inFlight.has(unitId)) continue;
    if (state.steps.get(unitId)?.phase !== "failed") continue;
    const handlerPhase = state.steps.get(onFailure)?.phase;
    if (handlerPhase !== undefined && isTerminalStepPhase(handlerPhase)) {
      continue;
    }
    skipped = true;
    await pruneAroundRoute(
      definition,
      env,
      runId,
      unitId,
      onFailure,
      "failed",
      abort,
    );
  }
  return skipped ? reloadState(env, runId) : state;
}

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
async function waitForTimer(
  definition: StepKindLookup,
  env: WorkflowRuntimeEnv,
  runId: string,
  timerId: string,
  fireAt: Date,
  abort: AbortSignal,
  drain: import("./drain").DrainController,
  stepId: string,
): Promise<void> {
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
  if (shouldAbortForDrain(drain, stepId)) {
    throw new Error("aborted: drain requested");
  }
  // The flush queues behind every commit already on the run's chain, so a
  // `TimerFired` the scheduler committed in the meantime is in `settled`
  // and before `subscribeFromSeq`. A restored child's scheduler fires a
  // due timer this way before its resumed run waits on it.
  if (!settled.pendingTimers.has(timerId)) return;
  abort.addEventListener("abort", onOuterAbort, { once: true });
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, onOuterAbort);
  // Listen for drain transitions that land mid-wait. A drain that
  // fires after the subscription has armed must abort the local
  // controller so the `for await` ends cleanly.
  const onDrain = (): void => {
    if (shouldAbortForDrain(drain, stepId)) {
      wake();
      ac.abort();
    }
  };
  drain.signal.addEventListener("abort", onDrain, { once: true });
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
    if (shouldAbortForDrain(drain, stepId)) {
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
    abort.removeEventListener("abort", onOuterAbort);
    detachHostStop?.();
    drain.signal.removeEventListener("abort", onDrain);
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

async function runMap(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: MapPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  lineage: RunLineage,
): Promise<unknown> {
  const over = evaluate(primitive.over, selectorCtx);
  if (!Array.isArray(over)) {
    throw new Error(`map.over for ${primitive.id} did not resolve to an array`);
  }
  // Resume cannot continue a map in flight, so the map counts as working
  // while an item waits: stopping the process would fail its run.
  const endMapWork = beginWork();
  try {
    await emitStepStartedWithValue(env, runId, primitive.id, over);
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
      // stays buffered: writing it durably would buy nothing.
      const output = await runStep(
        definition,
        env,
        runId,
        scopedStep,
        { stepPath: [...lineage.stepPathPrefix, primitive.id], mapIndex: i },
        itemCtx,
        abort,
        { mode: "buffered" },
      );
      outputs.push(output);
    }
    await emitStepCompletedWithValue(env, runId, primitive.id, outputs);
    return outputs;
  } finally {
    endMapWork();
  }
}

async function runGate(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: GatePrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
): Promise<unknown> {
  const value = evaluate(primitive.when, selectorCtx);
  const selected = value ? primitive.then : primitive.else;
  const notSelected = value ? primitive.else : primitive.then;
  await emitStepStartedWithValue(env, runId, primitive.id, {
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
  await emitSkipClosure(env, runId, definition, toSkip, sentinel, abort);
  const output = { branch: selected, value };
  await emitStepCompletedWithValue(env, runId, primitive.id, output);
  return output;
}

/**
 * Compute the set of steps to skip when the `notSelected` branch roots
 * are suppressed in favor of the `selected` roots.
 *
 * The skip set is the transitive downstream closure of the not-selected
 * roots, MINUS any step also reachable from the selected roots. A
 * diamond-join step that lists both a selected and a not-selected root
 * in its `after` is reachable from the selected side and must stay live.
 * Both sides are sets: a `gate` calls this with singleton roots
 * (`then`/`else`), while a `loop` calls it with `onExhausted` against the
 * set of the loop's normal dependents. Computing `reachableFromSelected`
 * as one union closure over all selected roots keeps the diamond guard a
 * plain set-membership test regardless of how many roots each side has.
 */
function collectBranchClosure(
  definition: WorkflowDefinition,
  notSelected: readonly string[],
  selected: readonly string[],
): readonly string[] {
  const selectedSet = new Set(selected);
  const reachableFromSelected = downstreamClosure(definition.steps, selected);
  const skip = new Set<string>();
  const queue: string[] = notSelected.filter((id) => id in definition.steps);
  while (queue.length > 0) {
    const id = queue.shift();
    if (id === undefined) break;
    if (skip.has(id)) continue;
    if (selectedSet.has(id)) continue;
    if (reachableFromSelected.has(id)) continue;
    skip.add(id);
    for (const [otherId, primitive] of Object.entries(definition.steps)) {
      const after = primitive.after;
      if (after === undefined) continue;
      if (
        after.includes(id) &&
        !skip.has(otherId) &&
        !selectedSet.has(otherId) &&
        !reachableFromSelected.has(otherId)
      ) {
        queue.push(otherId);
      }
    }
  }
  return [...skip];
}

/**
 * Order the members of a skip closure so a member is completed before any
 * member it `after`-depends on -- leaf-first over the induced subgraph (edges
 * = `after` restricted to closure members). `collectBranchClosure` returns
 * BFS-from-roots order, which is not topological across a diamond, so this
 * recomputes the order rather than reversing that output.
 */
function leafFirstOrder(
  definition: WorkflowDefinition,
  closure: readonly string[],
): readonly string[] {
  const members = new Set(closure);
  const visited = new Set<string>();
  const depsFirst: string[] = [];
  const visit = (node: string): void => {
    if (visited.has(node)) return;
    visited.add(node);
    for (const dep of definition.steps[node]?.after ?? []) {
      if (members.has(dep)) visit(dep);
    }
    depsFirst.push(node);
  };
  for (const node of closure) visit(node);
  // depsFirst puts a dependency before its dependents; reverse so a dependent
  // is completed first.
  return depsFirst.reverse();
}

/**
 * Emit the skip sentinels for a branch-prune closure, the shared body of
 * every route-to-handler prune (gate, loop, await-signal timeout, onFailure).
 * Completes the closure LEAF-FIRST: a skipped step is completed only after
 * every skipped step that depends on it. This closes a scheduling race --
 * while the container/unit is in-flight the scheduler offers none of its
 * direct dependents, but a skipped INTERMEDIATE that completed before its
 * skipped dependent was settled would unblock that dependent, and the drive
 * loop (woken by an unrelated sibling settling) could schedule it. Leaf-first
 * means a skipped step's dependents are already terminal when it completes,
 * and while a step is briefly in-flight its dependencies are not yet terminal,
 * so `areDepsResolved` never offers it -- this holds even for the resumable
 * kinds (sleep/loop/onTrigger/awaitSignal) that `nextSchedulable` offers while
 * in-flight.
 *
 * A step already in the log is left alone, whatever its phase: a skip lands in
 * one commit, so a step the prune finds in flight is running, not half
 * skipped. That check is made in the same chain commit as the write, so a step
 * two prunes share -- a join below two skipped handlers -- is skipped by
 * whichever prune reaches it first and left alone by the other. The prune
 * bails only for a run that is no longer `running` (a cancelling/terminal run,
 * whose cancel sweep settles the closure via CancelPropagated); it MUST
 * complete for a drained-but-still-running run, since a half-pruned branch
 * would leave the not-taken side live once the unit is terminal, whether the
 * caller commits that terminal right after or, as an onFailure prune does,
 * already has. A cancel that lands mid-prune makes the next
 * StepStarted throw and propagate; a skipped step's StepStarted and
 * StepCompleted land in one commit, so no step is left half-emitted.
 */
async function emitSkipClosure(
  env: WorkflowRuntimeEnv,
  runId: string,
  definition: WorkflowDefinition,
  toSkip: readonly string[],
  sentinel: unknown,
  abort: AbortSignal,
): Promise<void> {
  const snapshot = await reloadState(env, runId);
  // Bail only when an abort coincides with the run no longer being `running`:
  // then the cancel sweep owns settling the closure and a skip StepStarted
  // would throw anyway. A DRAIN abort leaves the run `running`, and the prune
  // -- DAG bookkeeping -- MUST complete, or the caller commits the unit's
  // terminal over a half-pruned branch and the not-taken side runs. `abort`
  // fires on drain too, so `abort.aborted` alone cannot make this call.
  if (abort.aborted && snapshot.phase !== "running") return;
  for (const skipId of leafFirstOrder(definition, toSkip)) {
    // No per-iteration abort bail: if the run turns cancelling mid-prune the
    // next StepStarted throws (the reducer requires `running`) and propagates
    // to the cancel sweep.
    const skip = await recordSkipSentinels(env, snapshot, skipId, sentinel);
    if (skip === null) continue;
    await commitFrom(env, runId, (fresh) =>
      skipEvents(env, definition, fresh, skip),
    );
  }
}

type SkipWrite = {
  stepId: string;
  inputRef: string;
  outputRef: string;
};

// Record the sentinel blobs a skip of `stepId` commits, or return null when
// `snapshot` shows the step already started.
async function recordSkipSentinels(
  env: WorkflowRuntimeEnv,
  snapshot: RunState,
  stepId: string,
  sentinel: unknown,
): Promise<SkipWrite | null> {
  if (snapshot.steps.has(stepId)) return null;
  const inputRef = (
    await env.blobs.recordOutput(`${stepId}.input`, 1, sentinel)
  ).ref;
  const outputRef = (await env.blobs.recordOutput(stepId, 1, sentinel)).ref;
  return { stepId, inputRef, outputRef };
}

// The unit that routed its failure to `handlerId`, if one has.
function unitRoutedTo(
  definition: WorkflowDefinition,
  state: RunState,
  handlerId: string,
): string | undefined {
  for (const [unitId, unit] of Object.entries(definition.steps)) {
    if (
      onFailureOf(unit) === handlerId &&
      state.steps.get(unitId)?.phase === "routed"
    ) {
      return unitId;
    }
  }
  return undefined;
}

// A unit routes its failure only to a handler that has not settled. A branch
// that does not hold the unit can skip the handler before the unit fails, and
// a failure routed there would go unhandled while the run completes, so it
// lands unrouted and fails the run instead.
function canRouteTo(state: RunState, handlerId: string): boolean {
  return state.steps.get(handlerId) === undefined;
}

// The events that skip one closure member, built from the state its commit
// sees. The step is written only while it has still not started: a prune that
// shares the step may have skipped it since, and then it is left alone.
// A branch that does not hold a unit can also reach the unit's handler after
// the unit routed there. Nothing else would handle that failure, so the
// handler fails instead of being skipped, and the run fails with it.
function skipEvents(
  env: WorkflowRuntimeEnv,
  definition: WorkflowDefinition,
  fresh: RunState,
  skip: SkipWrite,
): WorkflowEvent[] {
  const current = fresh.steps.get(skip.stepId)?.phase;
  const at = env.clock().toISOString();
  const routedUnit = unitRoutedTo(definition, fresh, skip.stepId);
  const completion = (seq: number): WorkflowEvent =>
    routedUnit === undefined
      ? {
          kind: "StepCompleted",
          seq,
          at,
          stepId: skip.stepId,
          attempt: 1,
          output: { ref: skip.outputRef },
        }
      : {
          kind: "StepFailed",
          seq,
          at,
          stepId: skip.stepId,
          attempt: 1,
          error: {
            message: `${routedUnit} routed its failure to ${skip.stepId}, but a branch skipped ${skip.stepId} before it ran, so nothing handled the failure`,
          },
          retriesExhausted: true,
        };
  if (current !== undefined) return [];
  return [
    {
      kind: "StepStarted",
      seq: fresh.lastSeq + 1,
      at,
      stepId: skip.stepId,
      attempt: 1,
      input: { ref: skip.inputRef },
    },
    completion(fresh.lastSeq + 2),
  ];
}

async function recordHandlerSkips(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  unitId: string,
  handlerId: string,
  settled: "routed" | "completed",
): Promise<SkipWrite[]> {
  const snapshot = await reloadState(env, runId);
  if (
    snapshot.phase !== "running" ||
    (settled === "routed" && !canRouteTo(snapshot, handlerId))
  ) {
    return [];
  }
  const { toSkip, sentinel } = onFailurePrune(
    definition,
    unitId,
    handlerId,
    settled,
  );
  const skips: SkipWrite[] = [];
  for (const skipId of leafFirstOrder(definition, toSkip)) {
    const skip = await recordSkipSentinels(env, snapshot, skipId, sentinel);
    if (skip !== null) skips.push(skip);
  }
  return skips;
}

/**
 * The retire of the approval `stepId` waits on, if it waits on one. A step
 * that fails while it waits leaves that approval with no one to take the
 * decision, and the run can go on without it: to a retry, to a handler, or on
 * its other branches. The failure names only the step, so the retire names
 * the approval for whoever offers it for a decision. It lands in the batch
 * that fails the step.
 */
function retireOpenApproval(
  env: WorkflowRuntimeEnv,
  fresh: RunState,
  stepId: string,
): WorkflowEvent[] {
  const step = fresh.steps.get(stepId);
  const awaiting =
    step?.phase === "awaiting-signal" ? step.awaitingSignal : undefined;
  if (awaiting === undefined || !isApprovalPark(awaiting)) return [];
  return [
    {
      kind: "SignalAwaitAbandoned",
      seq: fresh.lastSeq + 1,
      at: env.clock().toISOString(),
      stepId,
      signalName: awaiting.name,
      ...(awaiting.correlationId !== undefined
        ? { correlationId: awaiting.correlationId }
        : {}),
    },
  ];
}

// Blob recording can yield to another branch's skip or to cancellation.
// Decide the route under the commit lock, and only include its skips if the
// handler is still available. No partially pruned route becomes observable.
async function buildFailureTerminal(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  unitId: string,
  handlerId: string,
  attempt: number,
  message: string,
): Promise<(fresh: RunState) => WorkflowEvent[]> {
  const skips = await recordHandlerSkips(
    definition,
    env,
    runId,
    unitId,
    handlerId,
    "routed",
  );
  return (fresh) => {
    const at = env.clock().toISOString();
    if (fresh.phase === "cancelling") {
      return [
        {
          kind: "CancelPropagated",
          seq: fresh.lastSeq + 1,
          at,
          stepId: unitId,
        },
      ];
    }
    const routed = canRouteTo(fresh, handlerId);
    return [
      ...retireOpenApproval(env, fresh, unitId),
      ...(routed
        ? skips.flatMap((skip) => skipEvents(env, definition, fresh, skip))
        : []),
      {
        kind: "StepFailed",
        seq: fresh.lastSeq + 1,
        at,
        stepId: unitId,
        attempt,
        error: { message },
        retriesExhausted: true,
        ...(routed ? { routedTo: handlerId } : {}),
      },
    ];
  };
}

/**
 * Build a unit's success terminal: its StepCompleted, preceded by the skips
 * that prune its handler branch when it carries `onFailure`. The caller
 * commits them as one batch. Written apart, another writer's flush could land
 * the skips without the completion, and resume would settle the unit as a
 * crash mid-invocation and route it to a handler already skipped, so neither
 * branch would run. When `canCoalesceRunCompleted` holds and these events
 * finish the run with no failed step, RunCompleted follows in the same batch.
 * A run that is no longer `running` gets the completion alone, with its
 * output: its cancel sweep settles the branch, and the reducer refuses a
 * skip's StepStarted.
 */
async function buildSuccessTerminal(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  unitId: string,
  onFailure: string | undefined,
  attempt: number,
  outputRef: string,
  canCoalesceRunCompleted: () => boolean,
): Promise<(fresh: RunState) => WorkflowEvent[]> {
  const skips =
    onFailure === undefined
      ? []
      : await recordHandlerSkips(
          definition,
          env,
          runId,
          unitId,
          onFailure,
          "completed",
        );
  return (fresh) => {
    const completed: WorkflowEvent = {
      kind: "StepCompleted",
      seq: fresh.lastSeq + 1,
      at: env.clock().toISOString(),
      stepId: unitId,
      attempt,
      output: { ref: outputRef },
    };
    if (fresh.phase !== "running") return [completed];
    const events: WorkflowEvent[] = [
      ...skips.flatMap((skip) => skipEvents(env, definition, fresh, skip)),
      completed,
    ];
    if (canCoalesceRunCompleted()) {
      let after = fresh;
      for (const event of events) {
        after = applyEvent(after, { ...event, seq: after.lastSeq + 1 });
      }
      if (isRunDone(definition, after) && !hasFailedStep(after)) {
        events.push({
          kind: "RunCompleted",
          seq: after.lastSeq + 1,
          at: env.clock().toISOString(),
        });
      }
    }
    return events;
  };
}

/**
 * Symmetric to `emitStepCompletedWithValue`: route a primitive's
 * semantic input through the substrate so the committed
 * `StepStarted.input.ref` is round-trippable through
 * `env.blobs.resolveRef`. Audit consumers can read the actual input
 * the primitive saw rather than a literal marker.
 */
async function emitStepStartedWithValue(
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  value: unknown,
): Promise<void> {
  const { ref } = await env.blobs.recordOutput(`${stepId}.input`, 1, value);
  await emitStepStarted(env, runId, stepId, ref);
}

async function emitStepStarted(
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  ref: string,
): Promise<void> {
  let state = await reloadState(env, runId);
  const started: WorkflowEvent = {
    kind: "StepStarted",
    seq: state.lastSeq + 1,
    at: env.clock().toISOString(),
    stepId,
    attempt: 1,
    input: { ref },
  };
  state = await commit(env, runId, started);
  void state;
}

async function emitStepCompleted(
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  ref: string,
): Promise<void> {
  let state = await reloadState(env, runId);
  const completed: WorkflowEvent = {
    kind: "StepCompleted",
    seq: state.lastSeq + 1,
    at: env.clock().toISOString(),
    stepId,
    attempt: 1,
    output: { ref },
  };
  state = await commit(env, runId, completed);
  void state;
}

// How an agent step's or action's success terminal is written. Only a
// durable completion can share its commit with RunCompleted.
type InvocationCompletion =
  | { mode: "durable"; canCoalesceRunCompleted: () => boolean }
  | { mode: "buffered" };

// The success terminal of an agent step or action. Durable unless the caller
// buffers it: a buffered completion lost to a crash leaves the step in-flight,
// and resume settles work that already ran as a crash mid-invocation, routing
// it to its onFailure handler.
async function commitInvocationCompleted(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  onFailure: string | undefined,
  attempt: number,
  ref: string,
  completion: InvocationCompletion,
): Promise<void> {
  const build = await buildSuccessTerminal(
    definition,
    env,
    runId,
    stepId,
    onFailure,
    attempt,
    ref,
    completion.mode === "durable"
      ? completion.canCoalesceRunCompleted
      : () => false,
  );
  await (completion.mode === "durable"
    ? commitDurableFrom(env, runId, build)
    : commitFrom(env, runId, build));
}

// Commit the batch that fails a unit. One that retires an approval lands
// durably whatever the caller asked: the run's other steps can stay parked
// and write nothing more, and the retire is read from the durable log.
async function commitFailure(
  env: WorkflowRuntimeEnv,
  runId: string,
  build: (fresh: RunState) => readonly WorkflowEvent[],
  durable: boolean,
): Promise<ReturnType<typeof resumeFromLog>> {
  let retires = false;
  const tracked = (fresh: RunState): readonly WorkflowEvent[] => {
    const events = build(fresh);
    retires = events.some((event) => event.kind === "SignalAwaitAbandoned");
    return events;
  };
  if (durable) return commitDurableFrom(env, runId, tracked);
  const state = await commitFrom(env, runId, tracked);
  if (retires) await flush(env, runId);
  return state;
}

// A failure that does not route, of a unit a resume would route were it left
// in flight, lands durably: lost to a crash, the failure would become a route.
// Other branches can keep the run going past it, so the retire of an approval
// the unit waits on lands with it.
function commitUnroutedFailure(
  env: WorkflowRuntimeEnv,
  runId: string,
  failed: StepFailed,
  routedOnResume: boolean,
): Promise<ReturnType<typeof resumeFromLog>> {
  return commitFailure(
    env,
    runId,
    (fresh) => [...retireOpenApproval(env, fresh, failed.stepId), failed],
    routedOnResume,
  );
}

/**
 * Commit a `StepCompleted` event whose output is a real value the
 * runtime materialized (`runMap`, `runGate`, `runChildWorkflow`,
 * `runAwaitSignal`, `runEscalation`). Routing through
 * `env.blobs.recordOutput` lets resume rehydrate the output via the
 * standard substrate path -- without this, downstream selectors that
 * target a non-`step` primitive's output crash on resume because the
 * hydration loop only resolves substrate-readable refs.
 */
async function emitStepCompletedWithValue(
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  value: unknown,
): Promise<void> {
  const { ref } = await env.blobs.recordOutput(stepId, 1, value);
  await emitStepCompleted(env, runId, stepId, ref);
}

type GateOutcome =
  | { timedOut: false; payload: unknown; signalId: string }
  | { timedOut: true };

/**
 * Reconstruct how a single admitted `awaitSignal` gate left `awaiting-signal`,
 * by replaying the reducer's signal FIFO over the full run log and folding the
 * gate's own `TimerFired` as a competing mover. Returns whether a delivered
 * signal moved the gate (with the bound payload and its `signalId`) or the
 * gate's timer fired first, or `undefined` when the log shows nothing moved it
 * (a corrupt in-flight residual the caller surfaces loudly).
 *
 * The caller guarantees, via {@link hasForeignSameNameAwaiter}, that
 * `selfStepId` is the SOLE awaiter of `signalName`, so the reducer's global
 * "first awaiting step for this name" scan can only ever resolve to this gate;
 * a per-gate replay therefore reproduces the reduction faithfully. It mirrors
 * the two reducer rules that decide the binding: a delivery arriving with no
 * awaiter present queues, and the gate's `SignalAwaited` drains the queue HEAD
 * (oldest-first), while a redelivered `signalId` is a dedup no-op. When
 * `selfTimerId` is given, a `TimerFired` for it moves the gate off
 * `awaiting-signal` exactly as `handleTimerFired` does, so whichever of the
 * delivered signal or the fired timer moves the gate first wins the race.
 *
 * Deliberately NOT merged with {@link boundSignalForContainerAwait}: that
 * binder is byte-frozen (the container-relay correctness crux), pairs a
 * container awaiting single-file by `SignalAwaited` seq, honors
 * `SignalAwaitAbandoned`, and returns a bound `signalId`; this one folds a
 * timer mover and returns a timeout-vs-payload discriminant for a plain gate.
 * Unifying them would require editing the frozen binder.
 */
export function reconstructGateOutcome(
  log: readonly WorkflowEvent[],
  signalName: string,
  selfStepId: string,
  selfTimerId?: string,
): GateOutcome | undefined {
  const queue: { payload: unknown; signalId: string }[] = [];
  const observed = new Set<string>();
  let awaiting = false;
  for (const event of log) {
    if (event.kind === "SignalReceived") {
      if (observed.has(event.signalId)) continue;
      observed.add(event.signalId);
      if (
        event.correlationId !== undefined ||
        event.signalName !== signalName
      ) {
        continue;
      }
      if (awaiting) {
        return {
          timedOut: false,
          payload: event.payload,
          signalId: event.signalId,
        };
      }
      queue.push({ payload: event.payload, signalId: event.signalId });
    } else if (
      event.kind === "SignalAwaited" &&
      event.correlationId === undefined &&
      event.signalName === signalName &&
      event.stepId === selfStepId
    ) {
      const head = queue.shift();
      if (head !== undefined) {
        return {
          timedOut: false,
          payload: head.payload,
          signalId: head.signalId,
        };
      }
      awaiting = true;
    } else if (
      selfTimerId !== undefined &&
      event.kind === "TimerFired" &&
      event.timerId === selfTimerId &&
      awaiting
    ) {
      return { timedOut: true };
    }
  }
  return undefined;
}

/**
 * The timer id a timed `awaitSignal` gate armed, read from its durable
 * `TimerSet`. `reconstructGateOutcome` folds a `TimerFired` for this id as the
 * mover that competes with a delivered signal; a no-timeout gate has no
 * `TimerSet`, so this returns `undefined`.
 */
function gateTimerId(
  log: readonly WorkflowEvent[],
  stepId: string,
): string | undefined {
  for (const event of log) {
    if (event.kind === "TimerSet" && event.stepId === stepId) {
      return event.timerId;
    }
  }
  return undefined;
}

/**
 * Whether any name-addressed `awaitSignal` gate OTHER than `selfStepId`
 * awaited `signalName` anywhere in the run. A `SignalAwaited` that carries
 * `correlationId` is not on the name queue, so it is not a foreign awaiter.
 * `reconstructGateOutcome` replays the reducer name FIFO scoped to a SINGLE
 * name-addressed awaiter of the name, so a second same-name awaiter -- even
 * one that already COMPLETED -- breaks that assumption: the log can no longer
 * say which gate consumed which delivery. The in-flight short-circuit refuses
 * a signal in that topology rather than risk binding a payload to the wrong
 * gate; only a run where `selfStepId` is the sole name-addressed awaiter of the
 * name is provably unambiguous. A completed same-name sibling is the case a
 * phase-scoped in-flight count would miss, so the predicate keys on the
 * durable `SignalAwaited` marker, which outlives the sibling's completion.
 */
export function hasForeignSameNameAwaiter(
  log: readonly WorkflowEvent[],
  signalName: string,
  selfStepId: string,
): boolean {
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.correlationId === undefined &&
      event.signalName === signalName &&
      event.stepId !== selfStepId
    ) {
      return true;
    }
  }
  return false;
}

/**
 * Whether the gate's timer took it off `awaiting-signal`, read from the reducer
 * itself, so same-name gates earlier in the log cannot confuse it. A gate that
 * drained a queued signal never waited, so no timer moved it.
 */
function timerMovedGate(
  log: readonly WorkflowEvent[],
  runId: string,
  stepId: string,
): boolean {
  let state = emptyState(runId);
  for (const event of log) {
    const waited = state.steps.get(stepId)?.phase === "awaiting-signal";
    state = applyEvent(state, event);
    if (waited && state.steps.get(stepId)?.phase === "in-flight") {
      return event.kind === "TimerFired";
    }
  }
  return false;
}

/**
 * Find an unfired pending timer bound to `stepId` in the reduced state.
 * On a re-park resume of an awaiting-signal step with a timeout, its
 * original `TimerSet` is still pending (a fired timeout would have moved
 * the step to `in-flight`); re-arming re-adopts it rather than minting a
 * duplicate.
 */
function findUnfiredTimerForStep(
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

/**
 * Recover the signal name a step is parked on from the reduced state. A
 * step in `awaiting-signal` carries its channel in `awaitingSignal.name`,
 * reduced from the step's durable `SignalAwaited`. On a crash-resume the
 * agent `step`-suspend arm re-enters `runStep` with only the definition's
 * `StepPrimitive`, which does NOT carry the runtime-minted
 * `signalName(correlationId)` channel (that name lives only on the log);
 * this recovers it so the resume can re-park on the same channel. Mirrors
 * `findUnfiredTimerForStep`: a per-step lookup from reduced state.
 */
function findAwaitedSignalNameForStep(
  state: RunState,
  stepId: string,
): string | undefined {
  const step = state.steps.get(stepId);
  if (step?.phase !== "awaiting-signal") return undefined;
  return step.awaitingSignal?.name;
}

/**
 * The signal the reducer gave `stepId`'s latest await on `signalName`, or
 * `undefined` while that await is unanswered. Folds the log through the reducer
 * itself, so the binding cannot drift from the run's own state.
 */
function signalBoundToAwait(
  runId: string,
  log: readonly WorkflowEvent[],
  stepId: string,
  signalName: string,
): { payload: unknown; signalId: string } | undefined {
  let state = emptyState(runId);
  let bound: { payload: unknown; signalId: string } | undefined;
  for (const event of log) {
    const queued = state.unconsumedSignals.get(signalName)?.[0];
    const wasAwaiting =
      findAwaitedSignalNameForStep(state, stepId) === signalName;
    state = applyEvent(state, event);
    const awaiting = findAwaitedSignalNameForStep(state, stepId) === signalName;
    if (
      event.kind === "SignalAwaited" &&
      event.stepId === stepId &&
      event.signalName === signalName
    ) {
      bound =
        awaiting || queued === undefined
          ? undefined
          : { payload: queued.payload, signalId: queued.id };
    } else if (event.kind === "SignalReceived" && wasAwaiting && !awaiting) {
      bound = { payload: event.payload, signalId: event.signalId };
    }
  }
  return bound;
}

async function findBoundSignalForAwait(
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  signalName: string,
): Promise<{ payload: unknown; signalId: string } | undefined> {
  const state = await reloadState(env, runId);
  throwIfHostStopped(env);
  if (findAwaitedSignalNameForStep(state, stepId) === signalName) {
    return undefined;
  }
  const log = await env.repoStore.read(runId);
  throwIfHostStopped(env);
  return signalBoundToAwait(runId, log, stepId, signalName);
}

/**
 * Wait on the signal channel for the signal answering `stepId`'s await. The
 * channel only sees signals delivered after `awaitNext` is called, but the
 * caller read the step as awaiting before that; a signal delivered in between
 * is already in the log, so it is taken from there. `onWaiting` runs only
 * when the log has no such signal, after the subscriber exists and before
 * the wait blocks. `race` is an input the caller races with this signal;
 * its waker ends this wait too.
 */
async function awaitSignalFor(
  env: WorkflowRuntimeEnv,
  runId: string,
  stepId: string,
  signalName: string,
  abort: AbortSignal,
  opts?: {
    correlationId?: string;
    onWaiting?: () => void;
    race?: { idle: IdleWait; waker: () => void };
  },
): Promise<{ payload: unknown; signalId: string; correlationId?: string }> {
  throwIfHostStopped(env);
  const correlationId = opts?.correlationId;
  const idle = opts?.race?.idle ?? createIdleWait();
  const onSignal = idle.waker();
  const wakers =
    opts?.race === undefined ? [onSignal] : [onSignal, opts.race.waker];
  const wait = new AbortController();
  const detach = bridgeAbort(abort, () => {
    wait.abort();
  });
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, () => {
          wait.abort();
        });
  const waiting =
    correlationId === undefined
      ? env.signalChannel.awaitNext(signalName, onSignal, wait.signal)
      : env.signalChannel.awaitNext(
          signalName,
          onSignal,
          wait.signal,
          correlationId,
        );
  const waitSettled = waiting.then(
    () => undefined,
    () => undefined,
  );
  try {
    const bound = await findBoundSignalForAwait(env, runId, stepId, signalName);
    if (bound !== undefined) {
      return correlationId === undefined ? bound : { ...bound, correlationId };
    }
    opts?.onWaiting?.();
    return await idle.wait(waiting, wakers);
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detach();
    detachHostStop?.();
    wait.abort();
    await waitSettled;
  }
}

/**
 * Signal-park core, shared by `runAwaitSignal` and the step-suspend arm
 * in `runStep`. Given a step already marked started, it emits the
 * `SignalAwaited` marker (unless the step is already `awaiting-signal` on
 * a re-park resume), arms the optional timeout timer, flushes the
 * segment, parks on the signal channel via `awaitNext`, and on a received
 * signal commits `SignalReceived` and returns the payload WITHOUT
 * completing the step.
 *
 * The completion seam stays with the caller: `runAwaitSignal` completes
 * the gate with the raw payload, whereas the `runStep` step-suspend arm
 * re-invokes the agent against the payload and completes with the reply.
 *
 * The seam: this helper owns only the park/flush/awaitNext/resolve block.
 * The two pieces of resume idempotency that sit ABOVE it stay with the
 * caller, because the `step`-origin caller diverges there:
 *
 *   - The in-flight-with-logged-`SignalReceived` short-circuit (the
 *     crash-after-signal-before-`StepCompleted` window) recovers a payload
 *     bound to an `awaitSignal` gate by signal name, which is not how a
 *     step-suspend caller would recover.
 *   - The `StepStarted` emit is owned by the caller: `runAwaitSignal` owns
 *     its gate's `StepStarted`, whereas an agent step emits its own via
 *     the normal `runStep` entry.
 *
 * `state` is the reduced state as of the `SignalAwaited` decision point;
 * the caller has already emitted `StepStarted` (and reloaded) when
 * starting fresh. The re-park guard here reads `state` to skip re-emitting
 * `SignalAwaited` when the step is already `awaiting-signal`.
 *
 * Returns a discriminated result rather than throwing on timeout: a park with
 * a `timeout` may resolve either with the delivered signal (`timedOut: false`)
 * or because its timer fired (`timedOut: true`), and only the caller knows
 * whether a fired timer routes onward (`awaitSignal.onTimeout`) or fails the
 * step. A park with no `timeout` never yields `timedOut: true`.
 */
type ParkResult = { timedOut: false; payload: unknown } | { timedOut: true };

/**
 * Unwrap a park that the caller KNOWS cannot time out (every control-plane
 * park -- approval, input, signal-relay -- carries no `timeout`). A timeout
 * here is a wiring bug, so surface it loudly rather than mis-route a control
 * decision.
 */
function unanswerableParkMessage(stepId: string, name: string): string {
  return (
    `step ${stepId} waits on ${name} with no timeout, but ` +
    `nothing outside this run can deliver it. This run has no upstream ` +
    `resolver, so an untimed wait cannot be answered. Give the gate a ` +
    `timeout, or run it where a parent relays the park`
  );
}

function requireSignalPayload(result: ParkResult): unknown {
  if (result.timedOut) {
    throw new Error(
      "parkOnSignal: a control-plane park reported a timeout, but only a " +
        "timed awaitSignal gate sets a timeout",
    );
  }
  return result.payload;
}

async function parkOnSignalResult(
  env: WorkflowRuntimeEnv,
  runId: string,
  opts: {
    stepId: string;
    signalName: string;
    timeout?: number;
    approvalSnapshot?: ApprovalSnapshot;
    /**
     * The control-plane park kind for a reserved-channel suspend. `"approval"`
     * requires a snapshot and notifies the host; `"input"` is snapshot-less
     * and does not notify (the run's owner delivers the next input on this
     * channel). Absent for a plain `awaitSignal` gate on an author-chosen name
     * (not a control-plane suspension) and on a re-park resume, which re-adopts
     * the durable `SignalAwaited` without re-deriving the kind.
     */
    parkKind?: ControlParkKind;
    /** An input the caller races with this park; its waker ends the wait too. */
    race?: { idle: IdleWait; waker: () => void };
  },
  state: ReturnType<typeof resumeFromLog>,
  abort: AbortSignal,
): Promise<ParkResult> {
  // An untimed park waits for a signal from outside this run, so it can only
  // be answered where something upstream can deliver one. This env has no
  // upstream resolver, so the wait would never end. The flag is the sole
  // reason: a child whose parent relays sets it true, and a run that sets it
  // false refuses here whether or not a parent exists.
  //
  // Refuse before anything durable is written, so the run fails at the step
  // that asked for the impossible and no suspension is recorded for a
  // correlation nobody will hear about. A timed gate is exempt -- its own
  // timer resolves it in process, needing nothing upstream.
  if (!env.hasUpstreamSignalResolver && opts.timeout === undefined) {
    throw new Error(unanswerableParkMessage(opts.stepId, opts.signalName));
  }
  // Re-emit `SignalAwaited` only when the gate is not already awaiting it.
  // On a re-park resume the gate is already `awaiting-signal` (StepStarted
  // + SignalAwaited durable), so this is skipped and the tail re-parks on
  // the signal channel for a signal that has not yet arrived.
  //
  // A fresh control-plane suspension also notifies the host so the hub can
  // co-write the approval/correlation rows, but that notify is DEFERRED to
  // after the durable flush below (see the `env.onPark` call past the
  // flush). The correlationId must be recorded in the workflow log (this
  // `SignalAwaited` event) before it is transmitted to the hub: a crash
  // between the notify and the flush would otherwise strand a hub row for a
  // correlation the log cannot reconstruct on resume. Capturing the park
  // here but transmitting after the flush keeps identity durable-before-
  // transmit. The park is captured only on the fresh-emit branch, so a
  // re-park resume (which skips the SignalAwaited re-emit) does not
  // re-notify on every scheduler pass; the initial park notifies exactly
  // once, and the host's idempotent register absorbs the re-emit driven
  // from durable state on a later re-establishment.
  let parkToNotify: WorkflowPark | undefined;
  // Author `awaitSignal` gate (non-reserved name) captured on the fresh park
  // so the suspendable-child seam's `onSignalPark` sink fires after the flush,
  // mirroring the `parkToNotify` deferral below. Set only on the author branch.
  let signalParkToNotify: string | undefined;
  const repark = state.steps.get(opts.stepId)?.phase === "awaiting-signal";
  if (!repark) {
    const awaited: WorkflowEvent = {
      kind: "SignalAwaited",
      seq: state.lastSeq + 1,
      at: env.clock().toISOString(),
      stepId: opts.stepId,
      signalName: opts.signalName,
      ...(opts.timeout !== undefined
        ? {
            timeoutAt: new Date(
              env.clock().getTime() + opts.timeout,
            ).toISOString(),
          }
        : {}),
      // Record the park kind so recovery can distinguish an input park from an
      // approval one after a crash/reconnect (see parked-correlations).
      ...(opts.parkKind !== undefined ? { parkKind: opts.parkKind } : {}),
    };
    state = await commit(env, runId, awaited);
    // Only a park on a reserved `signalName(correlationId)` channel (the
    // agent-step suspend arm) carries a correlation the resolver routes a
    // decision back on; a plain `awaitSignal` gate parked on an
    // author-chosen name is not a control-plane suspension, so
    // `correlationIdFromSignalName` returns `undefined` and no notify fires.
    const correlationId = correlationIdFromSignalName(opts.signalName);
    if (correlationId !== undefined) {
      if (opts.parkKind === "input") {
        // An input park carries no snapshot and does NOT notify the hub.
        // The supervisor (not the hub) owns the next input delivery, so
        // the child forwards the correlationId upstream so the supervisor
        // can cache it for signal delivery.
        parkToNotify = {
          runId,
          correlationId,
          parkKind: "input",
        };
      } else {
        // A reserved control-plane channel is an APPROVAL park (a legacy
        // reserved-channel park with no recorded kind is an approval by
        // construction and falls here too).
        //
        // An approval park REQUIRES its snapshot (the sidecar->hub co-write
        // treats it as mandatory). This is the layer that owns the park, so it
        // is where the invariant is enforced: a correlated suspend that carries
        // no snapshot -- e.g. a director `caps.suspend` -- fails loud here rather
        // than mislabelling a snapshot-less park and crashing the co-write three
        // hops downstream. Failing before the flush is correct: nothing has been
        // transmitted yet, so a snapshot-less park leaves no durable or hub trace.
        if (opts.approvalSnapshot === undefined) {
          throw new Error(
            `control-plane approval park for ${correlationId} carries no ` +
              `approval snapshot; a snapshot-less correlated suspend (e.g. a ` +
              `director caps.suspend) is not a supported approval`,
          );
        }
        parkToNotify = {
          runId,
          correlationId,
          parkKind: "approval",
          approvalSnapshot: opts.approvalSnapshot,
        };
      }
    } else {
      // A plain author `awaitSignal` gate. Not a control-plane suspension the
      // hub registers, but a suspendable-child body surfaces it up so the
      // section proxies + relays it; capture it to fire after the flush.
      signalParkToNotify = opts.signalName;
    }
  }
  // The per-step timeout commits TimerSet before asking the scheduler
  // to fire, so the pairing with the scheduler-committed `TimerFired`
  // is explicit in the log. Without TimerSet, a production scheduler
  // that reads logs at startup to re-arm unfired timers cannot see
  // signal-await timeouts -- the deadline would be silently lost
  // across a crash. The scheduler is the single writer of TimerFired
  // to the log; the runtime body only commits TimerSet here and then
  // tails the log for TimerFired via `repoStore.subscribe`.
  let timerId: string | undefined;
  let fireAtDate: Date | undefined;
  let subscribeFromSeq: number | undefined;
  if (opts.timeout !== undefined) {
    // On a re-park resume the durable log already carries this step's
    // TimerSet with its original id in `pendingTimers` (unfired -- a fired
    // timeout would have moved the step to `in-flight` and been refused).
    // Re-adopt that timer rather than minting a second one: a duplicate
    // TimerSet would double-count the deadline and leave two scheduler
    // entries racing to fire. It comes from the read that found the step
    // awaiting: a later read can show it fired, which the subscription below
    // replays.
    const existing = findUnfiredTimerForStep(state, opts.stepId);
    if (existing !== undefined) {
      timerId = existing.timerId;
      fireAtDate = new Date(existing.fireAt);
      subscribeFromSeq = state.lastSeq + 1;
    } else {
      let beforeTimer = await reloadState(env, runId);
      timerId = env.newId("timer");
      fireAtDate = new Date(env.clock().getTime() + opts.timeout);
      const timerSet: WorkflowEvent = {
        kind: "TimerSet",
        seq: beforeTimer.lastSeq + 1,
        at: env.clock().toISOString(),
        timerId,
        fireAt: fireAtDate.toISOString(),
        stepId: opts.stepId,
      };
      beforeTimer = await commit(env, runId, timerSet);
      subscribeFromSeq = beforeTimer.lastSeq + 1;
    }
  }
  void state;

  // Segment boundary: the run is about to park on the signal channel
  // (and, when a timeout is set, tail the durable log for the
  // scheduler-committed `TimerFired`). Flush the buffered
  // `SignalAwaited` (+ `TimerSet`) to durable storage BEFORE parking so
  // (a) the scheduler can tail the durable `TimerSet` and arm the
  // timeout, (b) a crash-while-suspended leaves a complete
  // pre-suspension log that resume reconstructs the awaiting-signal
  // state from, and (c) the control-plane suspension is durable in
  // the log before the host is notified below, so the hub is
  // never told about a correlation the log cannot reconstruct on resume.
  // `subscribeFromSeq` above is past the flushed markers on a fresh park. On a
  // re-park it comes from the read that found the step awaiting, so the
  // timer-watch subscription replays whatever landed since.
  await flush(env, runId);

  // Notify the host of the fresh control-plane suspension only now that it
  // is durable in the log. Transmitting the correlationId after the flush
  // is the invariant that closes the crash-across-park boundary: a crash
  // before this point leaves no hub row (the notify never fired) and the
  // log has no `SignalAwaited`, so resume re-parks cleanly; a crash after
  // it leaves both the durable `SignalAwaited` and (possibly) the hub row,
  // which the re-emit driven from durable state reconciles idempotently.
  if (parkToNotify !== undefined) {
    env.onPark?.(parkToNotify);
  }
  // The author-signal sibling notify: a suspendable-child body's `awaitSignal`
  // gate is surfaced up so the section can proxy it. Fired after the flush like
  // `onPark` so the `SignalAwaited` is durable before the section observes it.
  if (signalParkToNotify !== undefined) {
    env.onSignalPark?.({
      runId,
      name: signalParkToNotify,
      ...(opts.timeout !== undefined ? { timeout: opts.timeout } : {}),
    });
  }

  // Drain observation point #4: signal-park entry. If drain has
  // fired and the step's behavior is `"cancel"` (an awaitSignal whose
  // author explicitly opted in to cancel-on-drain), abort
  // immediately. `awaitSignal` defaults to `"wait"` so the typical
  // human-in-the-loop pause sits through drain untouched -- the
  // supervisor's drainTimeout accumulator pauses while this step is
  // the in-flight work.
  throwIfHostStopped(env);
  if (shouldAbortForDrain(env.drain, opts.stepId)) {
    throw new Error("aborted: drain requested");
  }
  const combinedAbort = new AbortController();
  const onOuterAbort = (): void => {
    combinedAbort.abort();
  };
  // The durable flush above is an await, so the outer signal may already have
  // aborted by the time this bridge is built. An abort is an edge, not a
  // level: a listener attached after the fact never fires, and the park below
  // would then wait on a signal nothing will send.
  //
  // Abort the combined controller rather than throwing, which is what
  // `waitForTimer` does from the same position. `awaitNext` consults its
  // pre-delivery queue before the abort signal, so a signal that arrived
  // before the park is still consumed as durable progress; throwing would
  // discard it.
  const detachOuterAbort = bridgeAbort(abort, onOuterAbort);
  // Listen for drain transitions that land mid-await.
  const onDrain = (): void => {
    if (shouldAbortForDrain(env.drain, opts.stepId)) {
      combinedAbort.abort();
    }
  };
  env.drain.signal.addEventListener("abort", onDrain, { once: true });
  let timerDispose: (() => void) | undefined;
  let timerFired = false;
  const timerWatchFailure: { cause?: unknown } = {};
  let timerWaitAbort: AbortController | undefined;
  let timerWatch: Promise<void> | undefined;
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, () => {
          combinedAbort.abort();
          timerWaitAbort?.abort();
        });
  if (
    opts.timeout !== undefined &&
    timerId !== undefined &&
    fireAtDate !== undefined &&
    subscribeFromSeq !== undefined
  ) {
    timerDispose = env.scheduler.scheduleIn(runId, timerId, fireAtDate);
    timerWaitAbort = new AbortController();
    const watchedTimerId = timerId;
    const watchedFromSeq = subscribeFromSeq;
    const watchAbort = timerWaitAbort;
    timerWatch = (async (): Promise<void> => {
      for await (const { event } of env.repoStore.subscribe(runId, {
        signal: watchAbort.signal,
        from: { seq: watchedFromSeq },
      })) {
        if (event.kind === "TimerFired" && event.timerId === watchedTimerId) {
          timerFired = true;
          combinedAbort.abort();
          return;
        }
      }
    })().catch((cause: unknown) => {
      // A gate that lost its watch would never see its timer fire.
      timerWatchFailure.cause = cause;
      combinedAbort.abort();
    });
  }
  try {
    // `awaitNext` registers its subscriber before this returns. A host
    // channel tails from head and does not replay a blob that landed
    // earlier. A signal already in the log is taken from there. Otherwise
    // a re-park notifies `onSignalAwaiter` and then waits: the re-park does
    // not re-fire `onSignalPark`, so the caller delivers on that
    // notification while the wait is outstanding. A fresh park omits the
    // notify; its delivery arrives later, once this subscription exists.
    const received = await awaitSignalFor(
      env,
      runId,
      opts.stepId,
      opts.signalName,
      combinedAbort.signal,
      {
        ...(repark
          ? {
              onWaiting: () => {
                env.onSignalAwaiter?.({ runId, name: opts.signalName });
              },
            }
          : {}),
        ...(opts.race !== undefined ? { race: opts.race } : {}),
      },
    );
    let next = await reloadState(env, runId);
    const signalReceived: WorkflowEvent = {
      kind: "SignalReceived",
      seq: next.lastSeq + 1,
      at: env.clock().toISOString(),
      signalName: opts.signalName,
      signalId: received.signalId,
      payload: received.payload,
    };
    next = await commit(env, runId, signalReceived);
    void next;
    return { timedOut: false, payload: received.payload };
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    // Distinguish timeout from outer cancellation: the safe-runner's
    // catch treats `cancelling` phase specially, but a timeout that
    // fires while the run is still `running` is not a failure here -- it
    // is a routing decision the caller owns (route onward via onTimeout,
    // or fail the step). Return the discriminated timeout rather than
    // throwing. The scheduler has already committed TimerFired by the time
    // the watch loop set `timerFired = true`; the runtime body MUST NOT
    // commit a second TimerFired here -- single-writer is the invariant.
    if (timerFired) {
      return { timedOut: true };
    }
    if ("cause" in timerWatchFailure) throw timerWatchFailure.cause;
    throw cause;
  } finally {
    detachOuterAbort();
    detachHostStop?.();
    env.drain.signal.removeEventListener("abort", onDrain);
    if (timerDispose !== undefined) timerDispose();
    if (timerWaitAbort !== undefined) timerWaitAbort.abort();
    if (timerWatch !== undefined) await timerWatch;
  }
}

/**
 * Park on a signal that CANNOT time out and return the delivered payload
 * directly. Every control-plane park (approval, input, signal-relay) carries no
 * `timeout`, so it never yields the discriminated timeout; a timeout here is a
 * wiring bug that {@link requireSignalPayload} surfaces loudly. Only the
 * `awaitSignal` gate, which owns the fail-vs-route decision, calls
 * `parkOnSignalResult` directly.
 */
async function parkOnSignal(
  env: WorkflowRuntimeEnv,
  runId: string,
  opts: Parameters<typeof parkOnSignalResult>[2],
  state: ReturnType<typeof resumeFromLog>,
  abort: AbortSignal,
): Promise<unknown> {
  return requireSignalPayload(
    await parkOnSignalResult(env, runId, opts, state, abort),
  );
}

async function runAwaitSignal(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: AwaitSignalPrimitive,
  abort: AbortSignal,
): Promise<unknown> {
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
          definition,
          env,
          runId,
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
    return completeAwaitSignalOutcome(
      definition,
      env,
      runId,
      primitive,
      outcome,
      abort,
    );
  }

  if (!resumed) {
    await emitStepStartedWithValue(env, runId, primitive.id, {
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
    env,
    runId,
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

  return completeAwaitSignalOutcome(
    definition,
    env,
    runId,
    primitive,
    result,
    abort,
  );
}

/**
 * Settle an `awaitSignal` gate from its resolved {@link ParkResult}.
 */
async function completeAwaitSignalOutcome(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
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
    await emitStepCompletedWithValue(env, runId, primitive.id, result.payload);
    return result.payload;
  }

  // onTimeout set: route conditionally via the gate mechanism (prune the
  // not-taken branch with skip-sentinels, complete the gate, let the taken
  // branch schedule off its `after`), exactly as `routeLoopOutcome` does for a
  // loop's onExhausted. A fired timer routes to the onTimeout target and prunes
  // the normal successors; a delivered signal takes the normal successors and
  // prunes the onTimeout branch. The gate completes either way -- a long-lived
  // section keeps working through a timed-out body gate instead of failing.
  const onTimeoutTarget = primitive.onTimeout;
  const normalDependents = Object.entries(definition.steps)
    .filter(
      ([id, p]) =>
        id !== onTimeoutTarget && (p.after?.includes(primitive.id) ?? false),
    )
    .map(([id]) => id);
  const notSelected = result.timedOut ? normalDependents : [onTimeoutTarget];
  const selected = result.timedOut ? [onTimeoutTarget] : normalDependents;
  const toSkip = collectBranchClosure(definition, notSelected, selected);
  const sentinel = {
    skipped: true,
    gateId: primitive.id,
    timedOut: result.timedOut,
  };
  await emitSkipClosure(env, runId, definition, toSkip, sentinel, abort);
  const output = result.timedOut ? { timedOut: true } : result.payload;
  await emitStepCompletedWithValue(env, runId, primitive.id, output);
  return output;
}

async function runSleep(
  definition: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: SleepPrimitive,
  abort: AbortSignal,
): Promise<unknown> {
  // Read the log once for resume idempotency. A fresh sleep has no state
  // entry and mints its `StepStarted`/`TimerSet`; a re-driving run re-adopts
  // the durable timer instead (mirroring runAwaitSignal / parkOnSignalResult).
  let state = await reloadState(env, runId);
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
    await emitStepCompletedWithValue(env, runId, primitive.id, null);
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
    await emitStepStartedWithValue(env, runId, primitive.id, {
      ...(primitive.duration !== undefined
        ? { duration: primitive.duration }
        : {}),
      ...(primitive.until !== undefined ? { until: primitive.until } : {}),
      ...(primitive.drainBehavior !== undefined
        ? { drainBehavior: primitive.drainBehavior }
        : {}),
    });
    state = await reloadState(env, runId);
    timerId = env.newId("timer");
    fireAtDate = new Date(env.clock().getTime() + delay);
    const timerSet: WorkflowEvent = {
      kind: "TimerSet",
      seq: state.lastSeq + 1,
      at: env.clock().toISOString(),
      timerId,
      fireAt: fireAtDate.toISOString(),
      stepId: primitive.id,
    };
    state = await commit(env, runId, timerSet);
  }
  void state;
  await waitForTimer(
    definition,
    env,
    runId,
    timerId,
    fireAtDate,
    abort,
    env.drain,
    primitive.id,
  );
  await emitStepCompletedWithValue(env, runId, primitive.id, null);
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

/**
 * Close a child whose drive threw while the child was still parked.
 * Abort the controller passed into the spawner, then drain `next` until
 * the child reports a terminal or the drain itself throws. Commit
 * `ChildCompleted` from that terminal, or `failed` when none arrived.
 * A child the parent log already closed is left as it is.
 */
async function closeFailedChild(
  env: WorkflowRuntimeEnv,
  parentRunId: string,
  childRunId: string,
  childAbort: AbortController,
  handle: SuspendableChildHandle | undefined,
): Promise<void> {
  if (!childAbort.signal.aborted) childAbort.abort();
  let drained: "completed" | "failed" | "cancelled" | undefined;
  if (handle !== undefined) {
    try {
      for (;;) {
        const event = await waitIdle((resume) => handle.next(resume));
        if (event.kind === "terminal") {
          drained = event.terminalStatus;
          break;
        }
      }
    } catch {
      // The child did not settle. The parent record still has to close.
    }
  }
  const afterThrow = await reloadState(env, parentRunId);
  if (afterThrow.children.get(childRunId)?.terminalStatus !== undefined) {
    return;
  }
  const childFailed: WorkflowEvent = {
    kind: "ChildCompleted",
    seq: afterThrow.lastSeq + 1,
    at: env.clock().toISOString(),
    childRunId,
    terminalStatus: drained ?? "failed",
  };
  await commit(env, parentRunId, childFailed);
}

/**
 * Publish a childWorkflow step failure that landed while a sibling may
 * still be parked. Those commits are buffered, and the parked sibling
 * has already passed its segment boundary, so nothing later flushes
 * them. The supervisor reads the durable log.
 */
async function flushParkedChildWorkflowFailure(
  env: WorkflowRuntimeEnv,
  runId: string,
  kind: Primitive["kind"],
): Promise<void> {
  if (kind !== "childWorkflow") return;
  await flush(env, runId);
}

/**
 * Park the parent on a relay of a child's approval and race that wait against
 * the named park leaving the child. A sibling park stays queued. `next` would
 * treat it as this park ending, and the spawn step can await only one signal. A
 * child that ends while the parent is parked wins the race, and the caller
 * continues from that terminal without reading the queue. A release while the
 * child run is still going throws `ChildRelayRetiredError`, since parking the
 * next signal on a step that is still awaiting this one would wait on the old
 * name. It fails a spawn step; a loop or onTrigger drive retires the approval.
 * A failure of the park itself (nothing upstream can answer it) is not a body
 * event. `next` is not started on that path: the child is still parked, and the
 * failure path's later `next` takes the one wake slot.
 */
async function awaitChildPark(
  env: WorkflowRuntimeEnv,
  parentRunId: string,
  stepId: string,
  handle: SuspendableChildHandle,
  correlationId: string,
  approvalSnapshot: ApprovalSnapshot | undefined,
  abort: AbortSignal,
  pull: ChildRelayPull = "next",
  handDown: "at-once" | "after-rearm" = "at-once",
): Promise<ChildDriveResult> {
  const name = signalName(correlationId);
  const before = await handle.readParkRelease(name);
  if (before.kind === "terminal") {
    return { kind: "terminal", terminalStatus: before.terminalStatus };
  }
  if (before.kind === "released") {
    throw new ChildRelayRetiredError(stepId, name);
  }
  throwIfHostStopped(env);
  const parkAbort = new AbortController();
  const detachParkAbort = bridgeAbort(abort, () => {
    parkAbort.abort();
  });
  const watchAbort = new AbortController();
  const detachWatchAbort = bridgeAbort(abort, () => {
    watchAbort.abort();
  });
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, () => {
          parkAbort.abort();
          watchAbort.abort();
        });
  const parkRearm = await reloadState(env, parentRunId);
  const idle = createIdleWait();
  const onRelease = idle.waker();
  const decision = parkOnSignal(
    env,
    parentRunId,
    {
      stepId,
      signalName: name,
      parkKind: "approval",
      ...(approvalSnapshot !== undefined ? { approvalSnapshot } : {}),
      race: { idle, waker: onRelease },
    },
    parkRearm,
    parkAbort.signal,
  );
  const release = handle.waitForParkRelease(name, watchAbort.signal, onRelease);
  let outcome:
    | { tag: "decision"; payload: unknown }
    | { tag: "release"; rel: ChildParkRelease };
  try {
    outcome = await Promise.race([
      decision.then((payload) => ({ tag: "decision" as const, payload })),
      release.then((rel) => ({ tag: "release" as const, rel })),
    ]);
  } catch (cause) {
    parkAbort.abort();
    watchAbort.abort();
    await decision.catch(() => undefined);
    await release.catch(() => undefined);
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachParkAbort();
    detachWatchAbort();
    detachHostStop?.();
  }
  if (outcome.tag === "release") {
    parkAbort.abort();
    await decision.catch(() => undefined);
    if (outcome.rel.kind === "terminal") {
      return {
        kind: "terminal",
        terminalStatus: outcome.rel.terminalStatus,
      };
    }
    throw new ChildRelayRetiredError(stepId, name);
  }
  // Stop the watch before resume. The child's own receipt would otherwise
  // look like the park ending without a decision. Re-read before resume:
  // a decision already waiting can win the race after the gate has left
  // the await.
  watchAbort.abort();
  await release.catch(() => undefined);
  const again = await handle.readParkRelease(name);
  if (again.kind === "terminal") {
    return { kind: "terminal", terminalStatus: again.terminalStatus };
  }
  if (again.kind === "released") {
    throw new ChildRelayRetiredError(stepId, name);
  }
  // A body still resuming acts on a park it read before this decision lands,
  // so the decision waits until the body waits on it again.
  const whenAwaiter = handle.whenSignalAwaiter;
  if (handDown === "after-rearm" && whenAwaiter !== undefined) {
    const rearm = await awaitChildRearm(env, handle, name, whenAwaiter, abort);
    if (rearm.kind === "terminal") {
      return { kind: "terminal", terminalStatus: rearm.terminalStatus };
    }
    if (rearm.kind === "released") {
      throw new ChildRelayRetiredError(stepId, name);
    }
  }
  await handle.resume(correlationId, outcome.payload);
  return finishRelayPull(handle, pull);
}

class ChildRelayRetiredError extends Error {
  constructor(
    stepId: string,
    readonly parkName: string,
  ) {
    super(
      `step ${stepId} approval relay on ${parkName} ended while the child ` +
        `run was still going; a control-plane relay cannot be retired`,
    );
    this.name = "ChildRelayRetiredError";
  }
}

/**
 * One park the child log still holds, in child-log order. An author name is
 * anything that is not a reserved correlation. A reserved name is an
 * approval or an input park. A signal-relay recorded on a reserved name is
 * corrupt: a relay uses the author's name, and the outer spawn step climbs
 * that name one level.
 */
type OpenChildPark =
  | {
      kind: "author";
      name: string;
      awaitSeq: number;
      timeoutAt?: string;
    }
  | ({ kind: "approval" } & ReservedChildPark)
  | ({ kind: "input" } & ReservedChildPark);

type ReservedChildPark = {
  name: string;
  correlationId: string;
  awaitSeq: number;
  stepId: string;
  attempt: number;
};

/** An open child park that a container can relay. */
type RelayableChildPark = Exclude<OpenChildPark, { kind: "input" }>;

/**
 * What the parent still has to do for one child park, or for a relay the
 * parent is holding that the child has left. `hold` drives return when the
 * relay is parked or already satisfied; they do not read the child's queue.
 * A resumed child does not surface parks that are already in its log, so
 * reading the queue after the first of two open parks would wait forever.
 */
type ChildRelay =
  | { kind: "signal-abandon"; name: string }
  | { kind: "signal-reestablish"; name: string; awaitSeq: number }
  | {
      kind: "signal-deliver";
      name: string;
      payload: unknown;
      signalId: string;
    }
  | { kind: "signal-fresh"; name: string; timeout?: number }
  | { kind: "control-reestablish"; correlationId: string }
  | { kind: "control-deliver"; correlationId: string; decision: unknown }
  | {
      kind: "approval-fresh";
      correlationId: string;
      approvalSnapshot: ApprovalSnapshot;
    };

/**
 * A relay as the resume planner sees it. A fresh approval names the step that
 * parked on it; its snapshot is read from that step's stored state before the
 * drive, so planning needs only the logs.
 */
type PlannedChildRelay =
  | Exclude<ChildRelay, { kind: "approval-fresh" }>
  | {
      kind: "approval-fresh";
      correlationId: string;
      stepId: string;
      attempt: number;
    };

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
      terminalStatus: "completed" | "failed" | "cancelled";
    };

function recordedChildSpawn(
  parentLog: readonly WorkflowEvent[],
  state: RunState,
  stepId: string,
  definitionRef: string,
):
  | {
      childRunId: string;
      terminalStatus: "completed" | "failed" | "cancelled" | undefined;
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
    terminalStatus: "completed" | "failed" | "cancelled" | undefined;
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

/**
 * The last `SignalAwaited` per child step, in seq order, kept only while
 * that step is still `awaiting-signal` on the same name. An earlier await
 * the step has left does not match, so an abandoned park is not relayed.
 */
function openChildParks(
  childLog: readonly WorkflowEvent[],
  childState: RunState,
): OpenChildPark[] {
  const lastByStep = new Map<
    string,
    Extract<WorkflowEvent, { kind: "SignalAwaited" }>
  >();
  for (const event of childLog) {
    if (event.kind !== "SignalAwaited") continue;
    lastByStep.set(event.stepId, event);
  }
  const ordered = [...lastByStep.values()].sort((a, b) => a.seq - b.seq);
  const parks: OpenChildPark[] = [];
  for (const event of ordered) {
    const step = childState.steps.get(event.stepId);
    if (step?.phase !== "awaiting-signal") continue;
    const awaiting = step.awaitingSignal;
    if (awaiting === undefined || awaiting.name !== event.signalName) {
      continue;
    }
    const correlationId = correlationIdFromSignalName(event.signalName);
    if (correlationId === undefined) {
      parks.push({
        kind: "author",
        name: event.signalName,
        awaitSeq: event.seq,
        ...(awaiting.timeoutAt !== undefined
          ? { timeoutAt: awaiting.timeoutAt }
          : {}),
      });
      continue;
    }
    // Absent parkKind on an author name means a plain gate, not an
    // approval. Only a reserved name is classified through the legacy
    // default, and a signal-relay never belongs on one.
    const parkKind = controlParkKindOf(awaiting);
    if (parkKind === "signal-relay") {
      throw new Error(
        `child step ${event.stepId} awaits reserved name ${event.signalName} as a signal-relay`,
      );
    }
    parks.push({
      kind: parkKind,
      name: event.signalName,
      correlationId,
      awaitSeq: event.seq,
      stepId: event.stepId,
      attempt: step.currentAttempt,
    });
  }
  return parks;
}

function childSawSignal(
  childLog: readonly WorkflowEvent[],
  awaitSeq: number,
  signalId: string,
): boolean {
  for (const event of childLog) {
    if (
      event.kind === "SignalReceived" &&
      event.signalId === signalId &&
      event.seq < awaitSeq
    ) {
      return true;
    }
  }
  return false;
}

/**
 * Milliseconds left until `timeoutAt`. A deadline that has already passed
 * is still a timed gate: zero lets the in-process timer finish it. An
 * absent or unreadable deadline is an untimed park.
 */
function remainingSignalTimeout(
  timeoutAt: string | undefined,
  nowMs: number,
): number | undefined {
  if (timeoutAt === undefined) return undefined;
  const deadline = Date.parse(timeoutAt);
  if (!Number.isFinite(deadline)) return undefined;
  const remaining = deadline - nowMs;
  if (!(remaining > 0)) return 0;
  return remaining;
}

function lastAwaitSeq(
  log: readonly WorkflowEvent[],
  stepId: string,
  name: string,
  sinceSeq: number,
): number | undefined {
  let seq: number | undefined;
  for (const event of log) {
    if (
      event.kind === "SignalAwaited" &&
      event.seq > sinceSeq &&
      event.stepId === stepId &&
      event.signalName === name
    ) {
      seq = event.seq;
    }
  }
  return seq;
}

/**
 * The signal paired with the parent's last await of `name` since `sinceSeq`,
 * if that await already consumed one. The full parent log is required: the
 * pairing replays the reducer's queue from seq 1.
 */
function deliveredForAwait(
  parentLog: readonly WorkflowEvent[],
  stepId: string,
  name: string,
  sinceSeq: number,
): { payload: unknown; signalId: string } | undefined {
  const awaitSeq = lastAwaitSeq(parentLog, stepId, name, sinceSeq);
  if (awaitSeq === undefined) return undefined;
  return boundSignalForContainerAwait(parentLog, name, stepId, awaitSeq);
}

function relayName(relay: ChildRelay | PlannedChildRelay): string {
  switch (relay.kind) {
    case "signal-abandon":
    case "signal-reestablish":
    case "signal-deliver":
    case "signal-fresh":
      return relay.name;
    case "control-reestablish":
    case "control-deliver":
    case "approval-fresh":
      return signalName(relay.correlationId);
    default: {
      const unexpected: never = relay;
      throw new Error(`unexpected child relay ${String(unexpected)}`);
    }
  }
}

function orderChildRelays(
  relays: readonly PlannedChildRelay[],
  parentAwaitName: string | undefined,
): PlannedChildRelay[] {
  const abandon: PlannedChildRelay[] = [];
  const current: PlannedChildRelay[] = [];
  const rest: PlannedChildRelay[] = [];
  for (const relay of relays) {
    if (relay.kind === "signal-abandon") {
      abandon.push(relay);
      continue;
    }
    if (parentAwaitName !== undefined && relayName(relay) === parentAwaitName) {
      current.push(relay);
      continue;
    }
    rest.push(relay);
  }
  return [...abandon, ...current, ...rest];
}

function parentSignalAwait(
  state: RunState,
  stepId: string,
): { name: string; parkKind?: ControlParkKind } | undefined {
  const step = state.steps.get(stepId);
  if (step?.phase !== "awaiting-signal") return undefined;
  const awaiting = step.awaitingSignal;
  if (awaiting === undefined) {
    throw new Error(
      `childWorkflow ${stepId} is awaiting a signal with no signal name`,
    );
  }
  return awaiting;
}

/**
 * What a container still has to do for the parks of one body run it relays:
 * re-establish the relay it awaits, hand on input delivered to it but not yet
 * to the body, and relay every park the body holds that it never relayed, of
 * which a restart can leave several. Only the container's awaits after
 * `sinceSeq`, the body's spawn, are this body's. A loop or onTrigger body can
 * leave an approval and go on, as a timed step does, so `approvalLeft` retires
 * that relay; a spawn step fails on it, with or without a restart. An open
 * input park in the child log fails the plan (see `refuseInputRelays`).
 */
function planChildRelays(
  container: string,
  stepId: string,
  childRunId: string,
  parentLog: readonly WorkflowEvent[],
  parentState: RunState,
  childLog: readonly WorkflowEvent[],
  childState: RunState,
  nowMs: number,
  sinceSeq: number,
  approvalLeft: "retire" | "fail",
): PlannedChildRelay[] {
  const parks = refuseInputRelays(
    container,
    childRunId,
    openChildParks(childLog, childState),
  );
  const parentAwait = parentSignalAwait(parentState, stepId);
  const childTerminal = isTerminalRunPhase(childState.phase);
  const relays: PlannedChildRelay[] = [];
  for (const park of parks) {
    if (parentAwait !== undefined && parentAwait.name === park.name) {
      const parentKind = controlParkKindOf(parentAwait);
      if (park.kind === "author") {
        if (parentKind !== "signal-relay") {
          throw new Error(
            `${container} author park ${park.name} is awaited as ${parentKind}`,
          );
        }
        const awaitSeq = lastAwaitSeq(parentLog, stepId, park.name, sinceSeq);
        if (awaitSeq === undefined) {
          throw new Error(
            `${container} is awaiting ${park.name} with no SignalAwaited in the log`,
          );
        }
        relays.push({ kind: "signal-reestablish", name: park.name, awaitSeq });
        continue;
      }
      if (parentKind !== park.kind) {
        throw new Error(
          `${container} ${park.kind} park ${park.name} is awaited as ${parentKind}`,
        );
      }
      relays.push({
        kind: "control-reestablish",
        correlationId: park.correlationId,
      });
      continue;
    }
    const delivered = deliveredForAwait(parentLog, stepId, park.name, sinceSeq);
    if (
      delivered !== undefined &&
      !childSawSignal(childLog, park.awaitSeq, delivered.signalId)
    ) {
      if (park.kind === "author") {
        relays.push({
          kind: "signal-deliver",
          name: park.name,
          payload: delivered.payload,
          signalId: delivered.signalId,
        });
      } else {
        relays.push({
          kind: "control-deliver",
          correlationId: park.correlationId,
          decision: delivered.payload,
        });
      }
      continue;
    }
    if (park.kind === "author") {
      const timeout = remainingSignalTimeout(park.timeoutAt, nowMs);
      relays.push({
        kind: "signal-fresh",
        name: park.name,
        ...(timeout !== undefined ? { timeout } : {}),
      });
      continue;
    }
    relays.push({
      kind: "approval-fresh",
      correlationId: park.correlationId,
      stepId: park.stepId,
      attempt: park.attempt,
    });
  }
  if (parentAwait !== undefined) {
    const awaiting = parentAwait;
    const stillOpen = parks.some((park) => park.name === awaiting.name);
    if (!stillOpen) {
      const parentKind = controlParkKindOf(awaiting);
      if (
        parentKind === "signal-relay" ||
        (parentKind === "approval" &&
          approvalLeft === "retire" &&
          !childTerminal)
      ) {
        relays.push({ kind: "signal-abandon", name: awaiting.name });
      } else if (!childTerminal) {
        throw new Error(
          `step ${stepId} ${parentKind} relay on ${awaiting.name} ended while child run ${childRunId} was still going; a control-plane relay cannot be retired`,
        );
      }
    }
  }
  return orderChildRelays(relays, parentAwait?.name);
}

/**
 * Read the snapshot of each approval the plan relays fresh from the stored
 * state of the step that parked on it, before anything is driven.
 */
async function loadPlannedRelays(
  env: WorkflowRuntimeEnv,
  container: string,
  childRunId: string,
  childStepPathPrefix: readonly string[],
  childState: RunState,
  planned: readonly PlannedChildRelay[],
): Promise<ChildRelay[]> {
  const relays: ChildRelay[] = [];
  for (const relay of planned) {
    if (relay.kind !== "approval-fresh") {
      relays.push(relay);
      continue;
    }
    const load = env.loadParkedApproval;
    const approvalSnapshot =
      load === undefined
        ? undefined
        : await findParkedApprovalSnapshot({
            // A relaying body's own body can hold a lost park too.
            readLog: (id, stepPathPrefix) =>
              bodyLogForRelays(env, id, stepPathPrefix),
            load,
            runId: childRunId,
            stepPathPrefix: childStepPathPrefix,
            state: childState,
            stepId: relay.stepId,
            attempt: relay.attempt,
            correlationId: relay.correlationId,
          });
    if (approvalSnapshot === undefined) {
      throw new Error(
        `${container} cannot resume approval park ${relay.correlationId} of child run ${childRunId}: no step state holds its approval snapshot`,
      );
    }
    relays.push({
      kind: "approval-fresh",
      correlationId: relay.correlationId,
      approvalSnapshot,
    });
  }
  return relays;
}

// The seq of the parent's record that it spawned `childRunId`, or 0.
function childSpawnSeq(
  parentLog: readonly WorkflowEvent[],
  childRunId: string,
): number {
  for (const event of parentLog) {
    if (event.kind === "ChildSpawned" && event.childRunId === childRunId) {
      return event.seq;
    }
  }
  return 0;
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
  const childLog = await bodyLogForRelays(
    env,
    recorded.childRunId,
    childStepPathPrefix,
  );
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

/**
 * Wait until the body's park on `name` waits again, so a signal or decision
 * this container took before the restart can go down. The park can instead
 * end without waiting again, as a nested relay does when its gate timed out
 * meanwhile; that read is returned and nothing goes down, as for a park
 * already gone before the wait.
 */
async function awaitChildRearm(
  env: Pick<WorkflowRuntimeEnv, "hostStop">,
  handle: SuspendableChildHandle,
  name: string,
  whenAwaiter: NonNullable<SuspendableChildHandle["whenSignalAwaiter"]>,
  abort: AbortSignal,
): Promise<{ kind: "rearmed" } | ChildParkRelease> {
  throwIfHostStopped(env);
  const watchAbort = new AbortController();
  const detachWatchAbort = bridgeAbort(abort, () => {
    watchAbort.abort();
  });
  const detachHostStop =
    env.hostStop === undefined
      ? undefined
      : bridgeAbort(env.hostStop, () => {
          watchAbort.abort();
        });
  const idle = createIdleWait();
  const onRearm = idle.waker();
  const onRelease = idle.waker();
  const released = handle.waitForParkRelease(
    name,
    watchAbort.signal,
    onRelease,
  );
  // The awaiter rejects once the body ends, and the watch then reads how.
  const rearmed = whenAwaiter(name, onRearm).then(
    () => ({ kind: "rearmed" as const }),
    () => released,
  );
  try {
    return await idle.wait(Promise.race([rearmed, released]), [
      onRearm,
      onRelease,
    ]);
  } catch (cause) {
    rethrowIfHostStopped(env, cause);
    throw cause;
  } finally {
    detachWatchAbort();
    detachHostStop?.();
    watchAbort.abort();
    await released.catch(() => undefined);
    // The awaiter takes no abort. It settles when the park waits again or
    // the body ends.
    void rearmed.catch(() => undefined);
  }
}

async function drivePlannedChildRelay(
  env: WorkflowRuntimeEnv,
  parentRunId: string,
  stepId: string,
  handle: SuspendableChildHandle,
  relay: ChildRelay,
  abort: AbortSignal,
  addressing: SignalRelayAddressing,
): Promise<ChildDriveResult> {
  switch (relay.kind) {
    case "signal-abandon": {
      await abandonRelayIfOpen(env, parentRunId, stepId, relay.name);
      return { kind: "held" };
    }
    case "signal-reestablish": {
      const relayLog = await env.repoStore.read(parentRunId);
      // This run's own parent can hold a signal for this relay that it hands
      // down only once the relay waits again, as it would for a re-parked gate.
      return raceChildSignalRelease(
        env,
        parentRunId,
        stepId,
        handle,
        relay.name,
        relay.awaitSeq,
        correlationIdAt(relayLog, relay.awaitSeq),
        abort,
        "hold",
        () => {
          env.onSignalAwaiter?.({ runId: parentRunId, name: relay.name });
        },
      );
    }
    case "signal-deliver": {
      const snapshot = await handle.readParkRelease(relay.name);
      if (snapshot.kind === "terminal") {
        return { kind: "terminal", terminalStatus: snapshot.terminalStatus };
      }
      if (snapshot.kind === "released") return { kind: "held" };
      const whenAwaiter = handle.whenSignalAwaiter;
      if (whenAwaiter !== undefined) {
        const rearm = await awaitChildRearm(
          env,
          handle,
          relay.name,
          whenAwaiter,
          abort,
        );
        if (rearm.kind === "terminal") {
          return { kind: "terminal", terminalStatus: rearm.terminalStatus };
        }
        if (rearm.kind === "released") return { kind: "held" };
      }
      await handle.deliverSignal(relay.name, relay.payload, relay.signalId);
      return { kind: "held" };
    }
    case "signal-fresh": {
      if (relay.timeout === undefined && !env.hasUpstreamSignalResolver) {
        throw new Error(unanswerableParkMessage(stepId, relay.name));
      }
      const snapshot = await handle.readParkRelease(relay.name);
      if (snapshot.kind === "terminal") {
        return { kind: "terminal", terminalStatus: snapshot.terminalStatus };
      }
      if (snapshot.kind === "released") return { kind: "held" };
      return driveContainerSignalRelay(
        env,
        parentRunId,
        stepId,
        handle,
        relay.name,
        addressing,
        abort,
        "park-release",
        relay.timeout,
        "hold",
      );
    }
    case "control-reestablish":
      return awaitChildPark(
        env,
        parentRunId,
        stepId,
        handle,
        relay.correlationId,
        undefined,
        abort,
        "hold",
        "after-rearm",
      );
    case "control-deliver": {
      const name = signalName(relay.correlationId);
      const snapshot = await handle.readParkRelease(name);
      if (snapshot.kind === "terminal") {
        return { kind: "terminal", terminalStatus: snapshot.terminalStatus };
      }
      if (snapshot.kind === "released") return { kind: "held" };
      const whenAwaiter = handle.whenSignalAwaiter;
      if (whenAwaiter !== undefined) {
        const rearm = await awaitChildRearm(
          env,
          handle,
          name,
          whenAwaiter,
          abort,
        );
        if (rearm.kind === "terminal") {
          return { kind: "terminal", terminalStatus: rearm.terminalStatus };
        }
        if (rearm.kind === "released") return { kind: "held" };
      }
      await handle.resume(relay.correlationId, relay.decision);
      return { kind: "held" };
    }
    case "approval-fresh": {
      const name = signalName(relay.correlationId);
      const snapshot = await handle.readParkRelease(name);
      if (snapshot.kind === "terminal") {
        return { kind: "terminal", terminalStatus: snapshot.terminalStatus };
      }
      if (snapshot.kind === "released") return { kind: "held" };
      return awaitChildPark(
        env,
        parentRunId,
        stepId,
        handle,
        relay.correlationId,
        relay.approvalSnapshot,
        abort,
        "hold",
        "after-rearm",
      );
    }
    default: {
      const unexpected: never = relay;
      throw new Error(`unexpected child relay ${String(unexpected)}`);
    }
  }
}

async function runChildWorkflow(
  parent: WorkflowDefinition,
  env: WorkflowRuntimeEnv,
  parentRunId: string,
  primitive: ChildWorkflowPrimitive,
  selectorCtx: SelectorContext,
  abort: AbortSignal,
  lineage: RunLineage,
): Promise<unknown> {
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
  let child:
    | { terminalStatus: "completed" | "failed" | "cancelled" }
    | undefined;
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
        await emitStepStartedWithValue(env, parentRunId, primitive.id, {
          definitionRef,
          input: childInput,
          ...(primitive.drainBehavior !== undefined
            ? { drainBehavior: primitive.drainBehavior }
            : {}),
        });
      }
      childRunId = env.newId("run");
      const spawnedState = await reloadState(env, parentRunId);
      const spawned: WorkflowEvent = {
        kind: "ChildSpawned",
        seq: spawnedState.lastSeq + 1,
        at: env.clock().toISOString(),
        stepId: primitive.id,
        childRunId,
        childDefinitionRef: definitionRef,
      };
      await commit(env, parentRunId, spawned);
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
        let terminalStatus: "completed" | "failed" | "cancelled" | undefined;
        if (plan.kind === "reattach") {
          for (const relay of plan.relays) {
            const driven = await drivePlannedChildRelay(
              env,
              parentRunId,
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
                env,
                parentRunId,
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
              env,
              parentRunId,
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
        await closeFailedChild(
          env,
          parentRunId,
          childRunId,
          childAbort,
          handle,
        );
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
  const settled = await reloadState(env, parentRunId);
  if (settled.children.get(childRunId)?.terminalStatus === undefined) {
    const childCompleted: WorkflowEvent = {
      kind: "ChildCompleted",
      seq: settled.lastSeq + 1,
      at: env.clock().toISOString(),
      childRunId,
      terminalStatus: child.terminalStatus,
    };
    await commit(env, parentRunId, childCompleted);
  }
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
    await commitFrom(
      env,
      parentRunId,
      await buildSuccessTerminal(
        parent,
        env,
        parentRunId,
        primitive.id,
        primitive.onFailure,
        1,
        ref,
        () => false,
      ),
    );
  } catch (termCause) {
    throw new SuccessTerminalizationError(termCause);
  }
  return output;
}

/**
 * Sentinel error type the `childWorkflow` primitive throws when the
 * spawned child run ends in a non-success terminal phase. The runtime
 * body's safe-runner catches it and commits `StepFailed` on the
 * parent's spawn step; downstream parent steps then see the parent
 * step as failed rather than `completed` with a hidden
 * `terminalStatus` payload.
 */
class ChildWorkflowFailedError extends Error {
  readonly childTerminalStatus: "failed" | "cancelled";
  constructor(message: string, childTerminalStatus: "failed" | "cancelled") {
    super(message);
    this.name = "ChildWorkflowFailedError";
    this.childTerminalStatus = childTerminalStatus;
  }
}

/**
 * The approval park a step that crashed mid-invocation stored with its pending
 * operation but never committed to its run's log, if any. The run re-commits
 * it on resume, and a container relaying the run plans from it. `readLog` is
 * called only when the step stored one.
 */
async function lostApprovalPark(
  env: Pick<WorkflowRuntimeEnv, "readParkedApprovalOps">,
  runId: string,
  stepId: string,
  attempt: number,
  place: StepPlace,
  readLog: () => Promise<readonly WorkflowEvent[]>,
): Promise<ParkedApprovalOp | undefined> {
  const parkedOps =
    env.readParkedApprovalOps !== undefined
      ? await env.readParkedApprovalOps({ runId, stepId, attempt, place })
      : [];
  // A step-attempt parks on at most one control-plane suspension. More than
  // one durable pending approval op is a corrupt store, not a state the
  // runtime can reconcile by picking one -- fail loud.
  if (parkedOps.length > 1) {
    throw new Error(
      `crashed step ${stepId} (attempt ${String(attempt)}) of run ${runId} has ${String(parkedOps.length)} durable pending approval operations; a step-attempt parks on at most one control-plane suspension`,
    );
  }
  const parked = parkedOps[0];
  if (parked === undefined) return undefined;
  // A durable op whose channel this step already awaited in the log is stale,
  // not a lost park: that park flushed and a delivery resumed the step, whose
  // reactor consumed the op before the store holding it caught up (the
  // committed copy of a step that crashed mid-turn trails its local store).
  // Re-parking would wait on a decision already spent, so the step is a
  // genuine crash mid-turn.
  const name = signalName(parked.correlationId);
  const awaited = (await readLog()).some(
    (e) =>
      e.kind === "SignalAwaited" &&
      e.stepId === stepId &&
      e.signalName === name,
  );
  return awaited ? undefined : parked;
}

// The `SignalAwaited` a run re-commits for a lost approval park. The
// reactor stores `timeoutAt` as epoch ms; the event carries it as an ISO
// string, and omits it for the indefinite-hold parks that are the norm.
function lostParkAwaited(
  seq: number,
  at: string,
  stepId: string,
  park: { correlationId: string; timeoutAtMs?: number },
): WorkflowEvent {
  return {
    kind: "SignalAwaited",
    seq,
    at,
    stepId,
    signalName: signalName(park.correlationId),
    ...(park.timeoutAtMs !== undefined
      ? { timeoutAt: new Date(park.timeoutAtMs).toISOString() }
      : {}),
  };
}

/**
 * The body log a container plans its relays from: the run's log with the
 * `SignalAwaited` the body re-commits on resume for each lost approval park.
 * The plan then relays such a park as it does any other, and finds it again
 * after a crash that came after the container relayed it but before the body
 * re-committed it. Whatever re-registers a container's parks reads its bodies
 * through this too, so it finds the same parks. `stepPathPrefix` is the body
 * run's step path prefix.
 */
export async function bodyLogForRelays(
  env: Pick<
    WorkflowRuntimeEnv,
    "repoStore" | "readParkedApprovalOps" | "clock"
  >,
  childRunId: string,
  stepPathPrefix: readonly string[],
): Promise<WorkflowEvent[]> {
  const log = [...(await env.repoStore.read(childRunId))];
  if (log.length === 0) return log;
  const state = resumeFromLog(childRunId, log);
  if (isTerminalRunPhase(state.phase)) return log;
  const committed = [...log];
  let seq = state.lastSeq;
  for (const step of state.steps.values()) {
    if (step.phase !== "in-flight") continue;
    // A loop iteration's scoped step is in flight while its body runs, and
    // its id decodes as a map item's would. That step never invokes an agent,
    // so no park is stored for it, and the loop records its proxy park on the
    // loop's own id, never on the scoped id. The read finds no park for it.
    const parked = await lostApprovalPark(
      env,
      childRunId,
      step.stepId,
      step.currentAttempt,
      parkedStepPlace(stepPathPrefix, step.stepId),
      async () => committed,
    );
    if (parked === undefined) continue;
    seq += 1;
    log.push(
      lostParkAwaited(seq, env.clock().toISOString(), step.stepId, parked),
    );
  }
  return log;
}

// A unit's work succeeded but landing its terminal -- pruning the handler
// branch or committing StepCompleted -- threw (e.g. a transient durable-store
// failure). Distinct from an invocation failure so the runner catches land a
// bare failure rather than routing to the onFailure handler or retrying: the
// work is already done, so a route would invert a success into a fired handler
// and a retry would re-invoke it.
class SuccessTerminalizationError extends Error {
  constructor(cause: unknown) {
    super(cause instanceof Error ? cause.message : String(cause), { cause });
    this.name = "SuccessTerminalizationError";
  }
}

async function runEscalation(
  env: WorkflowRuntimeEnv,
  runId: string,
  primitive: EscalationPrimitive,
  selectorCtx: SelectorContext,
): Promise<unknown> {
  const payload =
    primitive.data !== undefined ? evaluate(primitive.data, selectorCtx) : null;
  await emitStepStartedWithValue(env, runId, primitive.id, {
    to: primitive.to,
    data: payload,
  });
  const output = { escalatedTo: primitive.to, payload };
  await emitStepCompletedWithValue(env, runId, primitive.id, output);
  return output;
}
