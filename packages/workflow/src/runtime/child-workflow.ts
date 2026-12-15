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
 * Flush a childWorkflow step's failure. A parked sibling has already passed
 * its flush, so nothing later would make the buffered failure durable, and
 * the supervisor reads only the durable log.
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

/**
 * The child run a spawn step recorded, checked to agree between the log and
 * the state.
 */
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

/**
 * How a spawn step resumes: spawn fresh, reattach to its child with the
 * relays to re-drive, or finish from the child's terminal.
 */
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
  // Check the depth before anything is committed: a refusal fails this step
  // and writes no child log.
  const childDepth = lineage.depth + 1;
  const childStepPathPrefix = [...lineage.stepPathPrefix, primitive.id];
  assertSpawnDepthWithinLimit(
    childDepth,
    primitive.id,
    lineage.maxChildSpawnDepth,
  );
  // The deploy step lifts an inline child to a definition the host resolves
  // by ref, so an inline one here is a deploy bug.
  if (!("ref" in primitive.definition)) {
    throw new Error(
      `childWorkflow ${primitive.id} reached the runtime with an inline ` +
        `definition; the deploy step must lift the child to an internal ref`,
    );
  }
  const definitionRef = primitive.definition.ref;
  // Plan before spawn: an approval the parent never proxied has no snapshot
  // in the log, and emitting a fresh one would throw after the child was
  // reattached. A child the parent already closed is not spawned again.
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
      // Flush before the child runs, so the spawn is durable ahead of any
      // child work and a cancel sweep over `state.children` finds the child.
      await flush(env, parentRunId);
    } else {
      childRunId = plan.childRunId;
    }
    const childEvents =
      plan.kind === "reattach" && plan.seed
        ? [...(await env.repoStore.read(childRunId))]
        : [];
    // The child gets its own controller, so this drive can abort it without
    // aborting the parent; the step abort is bridged onto it. A throw while
    // the child is parked drains it before ChildCompleted records it, since a
    // record written at once would say failed while its steps still run.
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
    // A child that did not complete fails this step, so no downstream gate
    // has to remember to check its status.
    throw new ChildWorkflowFailedError(
      `child run ${childRunId} (${definitionRef}) ended ${child.terminalStatus}`,
      child.terminalStatus,
    );
  }
  const output = { childRunId, terminalStatus: child.terminalStatus };
  // The child already completed, so a store failure from here must land a
  // bare failure, not route or retry. The prune and the StepCompleted are
  // buffered together, so whichever flush lands one lands both.
  try {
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
