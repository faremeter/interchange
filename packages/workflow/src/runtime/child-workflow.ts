// The childWorkflow primitive: spawning a child run, relaying its parks and
// recording how it ended.

import type { ChildWorkflowPrimitive, Primitive } from "../definition/index";
import { evaluate, type SelectorContext } from "./selectors";
import {
  commitBuffered,
  commitBufferedFrom,
  type EventDraft,
  flushChain as flush,
  reloadState,
} from "./commit-chain";
import type { SuspendableChildHandle, WorkflowRuntimeEnv } from "./env";
import { bridgeAbort } from "./abort-bridge";
import { waitIdle } from "./activity";
import { assertSpawnDepthWithinLimit } from "./child-depth";
import {
  ChildWorkflowFailedError,
  isHostStopped,
  rethrowIfHostStopped,
  SuccessTerminalizationError,
} from "./errors";
import {
  resumeFromLog,
  type RunState,
  type TerminalRunPhase,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import {
  type ChildRelay,
  childSpawnSeq,
  loadPlannedRelays,
  planChildRelays,
} from "./child-relay-plan";
import { buildSuccessTerminal, emitStepStarted } from "./step-commit";
import { unanswerableParkMessage } from "./signal-park";
import {
  awaitChildPark,
  type ChildDriveResult,
  closeFailedChild,
  driveContainerSignalRelay,
  drivePlannedChildRelay,
  emitChildCompleted,
  waitChildDetached,
} from "./child-relay";

/**
 * Publish a childWorkflow step failure that landed while a sibling may
 * still be parked. Those commits are buffered, and the parked sibling
 * has already passed its segment boundary, so nothing later flushes
 * them. The supervisor reads the durable log.
 */
export async function flushParkedChildWorkflowFailure(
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

export async function runChildWorkflow(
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
