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

// The closure an onFailure unit's outcome prunes, and the sentinel each
// skipped member records.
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
 * Skip the handler branch of each onFailure unit whose failure did not route:
 * one whose work succeeded but whose terminal could not land, that the run
 * stopped, whose child was cancelled, or that failed before it started. The
 * scheduler never offers the handler off such a unit, so the run cannot finish
 * until the branch is skipped. A failure a resume would route were it lost is
 * already durable (`commitUnroutedFailure`), so a skip that cannot be written
 * does not turn it into a route. A unit whose runner is still in flight may
 * yet retry, so it waits for the runner to return.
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
export async function emitSkipClosure(
  run: RunContext,
  toSkip: readonly string[],
  sentinel: unknown,
  abort: AbortSignal,
): Promise<void> {
  const { definition, env, runId } = run;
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
export function canRouteTo(state: RunState, handlerId: string): boolean {
  return state.steps.get(handlerId) === undefined;
}

// The events that skip one closure member, built from the state its commit
// sees. The step is written only while it has still not started: a prune that
// shares the step may have skipped it since, and then it is left alone.
// A branch that does not hold a unit can also reach the unit's handler after
// the unit routed there. Nothing else would handle that failure, so the
// handler fails instead of being skipped, and the run fails with it.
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
