// The loop primitive: iterations run as suspendable child bodies, resumed
// from the container's log.

import type { BodyFailurePolicy, LoopPrimitive } from "../definition/index";
import { evaluateInput, type SelectorContext } from "./selectors";
import { flushChain as flush, reloadState } from "./commit-chain";
import type { WorkflowRuntimeEnv } from "./env";
import { throwIfHostStopped } from "./errors";
import { loopBodyRunId, scopedStepId } from "./step-scope";
import { inlineBodyRef } from "../inline-body-ref";
import {
  resumeFromLog,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import {
  assertBodyInFlight,
  type ChildRelay,
  loadPlannedRelays,
  planBodyRelays,
  type PlannedChildRelay,
} from "./child-relay-plan";
import { emitSkipClosure, outcomeBranchClosure } from "./branch";
import { emitStepCompleted, emitStepStarted } from "./step-commit";
import { readStepOutputs } from "./run-terminal";
import {
  driveSuspendableOccurrence,
  endingBodyStatus,
  holdsPark,
  type OccurrenceReattach,
} from "./occurrence";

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
export async function runLoop(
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
