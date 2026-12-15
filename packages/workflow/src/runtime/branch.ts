// Branch pruning: the steps a unit's outcome rules out, and the skips that
// settle them.

import {
  downstreamClosure,
  onFailureOf,
  type WorkflowDefinition,
} from "../definition/index";
import {
  commitBufferedFrom,
  type EventDraft,
  reloadState,
} from "./commit-chain";
import type { WorkflowRuntimeEnv } from "./env";
import { isTerminalStepPhase, type RunState } from "../state-machine/index";
import type { RunContext } from "./run-context";

/**
 * Prune around an onFailure unit whose terminal is already written. A routed
 * failure prunes the unit's normal dependents; an unrouted one prunes the
 * handler branch. A live outcome writes the same skips with its terminal
 * instead (`recordHandlerSkips`). This serves the resume pass, which finishes
 * a routed unit's prune before scheduling, and an unrouted failure, safe to
 * prune late because the scheduler never offers a handler off it.
 */
export async function pruneAroundRoute(
  run: RunContext,
  unitId: string,
  handlerId: string,
  settled: "routed" | "failed",
  abort: AbortSignal,
): Promise<void> {
  const { definition } = run;
  const { toSkip, sentinel } = onFailurePrune(
    definition,
    unitId,
    handlerId,
    settled,
  );
  await emitSkipClosure(run, toSkip, sentinel, abort);
}

/** The closure an onFailure unit's outcome prunes, and its skip sentinel. */
function onFailurePrune(
  definition: WorkflowDefinition,
  unitId: string,
  handlerId: string,
  settled: "routed" | "completed" | "failed",
): { toSkip: readonly string[]; sentinel: unknown } {
  return {
    toSkip: outcomeBranchClosure(
      definition,
      unitId,
      handlerId,
      settled === "routed",
    ),
    sentinel: { skipped: true, onFailureStepId: unitId, settled },
  };
}

/**
 * Skip the handler branch of each onFailure unit whose failure did not route.
 * The scheduler never offers the handler off such a unit, so the run cannot
 * finish until the branch is skipped. A failure a resume would route were it
 * lost is already durable (`commitUnroutedFailure`), so a skip that cannot be
 * written does not turn it into a route. A unit whose runner is still in
 * flight may yet retry, so it waits for the runner to return.
 */
export async function skipUnroutedHandlerBranches(
  run: RunContext,
  state: RunState,
  inFlight: Pick<ReadonlySet<string>, "has">,
  abort: AbortSignal,
): Promise<RunState> {
  const { definition, env, runId } = run;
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
    await pruneAroundRoute(run, unitId, onFailure, "failed", abort);
  }
  return skipped ? reloadState(env, runId) : state;
}

/**
 * The steps to skip when the `notSelected` roots lose to the `selected` ones:
 * the downstream closure of `notSelected`, minus every step also reachable
 * from `selected`, so a diamond join below both sides stays live.
 */
export function collectBranchClosure(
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
 * The skip closure of a unit whose outcome picks either its normal dependents
 * or the alternate branch rooted at `alternateId`. The alternate names the
 * unit in its own `after`, so it is not one of the normal dependents.
 */
export function outcomeBranchClosure(
  definition: WorkflowDefinition,
  unitId: string,
  alternateId: string,
  takeAlternate: boolean,
): readonly string[] {
  const normalDependents = Object.entries(definition.steps)
    .filter(
      ([id, p]) => id !== alternateId && (p.after?.includes(unitId) ?? false),
    )
    .map(([id]) => id);
  return takeAlternate
    ? collectBranchClosure(definition, normalDependents, [alternateId])
    : collectBranchClosure(definition, [alternateId], normalDependents);
}

/**
 * Order a skip closure leaf-first: each member before the members it
 * `after`-depends on. `collectBranchClosure` returns BFS order, which is not
 * topological across a diamond.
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
  return depsFirst.reverse();
}

/**
 * Commit the skips of a prune closure leaf-first: completing an intermediate
 * first would unblock its skipped dependent, and the scheduler could run it.
 *
 * A step already in the log is left alone. The check is made in the commit
 * that writes the skip, so a step two prunes share is skipped once. The prune
 * stops only for a run that is no longer `running`, whose cancel sweep
 * settles the closure; it must finish for a drained run, or the branch not
 * taken stays live. A cancel mid-prune makes the next StepStarted throw, and
 * each skip's StepStarted and StepCompleted land in one commit.
 */
export async function emitSkipClosure(
  run: RunContext,
  toSkip: readonly string[],
  sentinel: unknown,
  abort: AbortSignal,
): Promise<void> {
  const { definition, env, runId } = run;
  const snapshot = await reloadState(env, runId);
  if (abort.aborted && snapshot.phase !== "running") return;
  for (const skipId of leafFirstOrder(definition, toSkip)) {
    const skip = await recordSkipSentinels(env, snapshot, skipId, sentinel);
    if (skip === null) continue;
    await commitBufferedFrom(env, runId, (fresh) =>
      skipEvents(run, fresh, skip),
    );
  }
}

type SkipWrite = {
  stepId: string;
  inputRef: string;
  outputRef: string;
};

/**
 * Record the sentinel blobs a skip of `stepId` commits, or return null when
 * `snapshot` shows the step already started.
 */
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

/** The unit that routed its failure to `handlerId`, if one has. */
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

/**
 * A unit routes its failure only to a handler that has not started. A branch
 * that does not hold the unit can skip the handler first, and a failure
 * routed there would go unhandled, so it lands unrouted and fails the run.
 */
export function canRouteTo(state: RunState, handlerId: string): boolean {
  return state.steps.get(handlerId) === undefined;
}

/**
 * The events that skip one closure member, built from the state its commit
 * sees: none if another prune skipped it since. A handler a unit already
 * routed to fails instead of being skipped, since nothing else would handle
 * that failure.
 */
export function skipEvents(
  run: RunContext,
  fresh: RunState,
  skip: SkipWrite,
): EventDraft[] {
  const { definition, env } = run;
  if (fresh.steps.has(skip.stepId)) return [];
  const at = env.clock().toISOString();
  const routedUnit = unitRoutedTo(definition, fresh, skip.stepId);
  const completion: EventDraft =
    routedUnit === undefined
      ? {
          kind: "StepCompleted",
          at,
          stepId: skip.stepId,
          attempt: 1,
          output: { ref: skip.outputRef },
        }
      : {
          kind: "StepFailed",
          at,
          stepId: skip.stepId,
          attempt: 1,
          error: {
            message: `${routedUnit} routed its failure to ${skip.stepId}, but a branch skipped ${skip.stepId} before it ran, so nothing handled the failure`,
          },
          retriesExhausted: true,
        };
  return [
    {
      kind: "StepStarted",
      at,
      stepId: skip.stepId,
      attempt: 1,
      input: { ref: skip.inputRef },
    },
    completion,
  ];
}

/**
 * Record the skips of the branch a live onFailure outcome prunes, for the
 * unit's terminal batch to commit.
 */
export async function recordHandlerSkips(
  run: RunContext,
  unitId: string,
  handlerId: string,
  settled: "routed" | "completed",
): Promise<SkipWrite[]> {
  const { definition, env, runId } = run;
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
