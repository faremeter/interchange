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
 * Bounded rework loop. Each iteration runs the body as a child run through
 * `env.spawnLoopIteration`, scoped `<loopId>[<index>]` with the child run id
 * from `loopBodyRunId`. The registered `while` decides whether to continue on
 * an iteration's output, and `carry` threads the next input. A converged loop
 * routes to its `after` dependents and an exhausted one to `onExhausted`.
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

  // The state goes first: input landing between the reads would otherwise
  // read as taken in the state and be missing from the log a plan hands it
  // on from.
  let state = await reloadState(env, runId);
  const log = await env.repoStore.read(runId);

  // A resumed loop already has its StepStarted, and a re-emit throws.
  if (!state.steps.has(primitive.id)) {
    await emitStepStarted(run, primitive.id, {
      while: primitive.while,
      carry: primitive.carry,
      maxIterations: primitive.maxIterations,
    });
  }

  // Replay finished attempts to rebuild the cursor and the threaded input;
  // `while` and `carry` are pure. A tolerated failure keeps the input and
  // counts the attempt, so the frontier is the attempt planLoopResume must
  // re-link. A terminal attempt the policy does not continue throws before
  // any drive: planLoopResume plans no relays for a terminal child, so a
  // later park would have nothing to re-link it.
  let currentInput = evaluateInput(primitive.input, selectorCtx);
  let iteration = 0;
  let terminated = false;
  let outcome: "converged" | "exhausted" = "exhausted";
  // The last completed attempt's output, boxed so an `undefined` output stays
  // distinct from no completed attempt. `final` is `null` when every attempt
  // was tolerated.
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
      // The record alone decides: this process's abort is no reason to read
      // a recorded failure as a teardown.
      throw new Error(
        `loop ${primitive.id} iteration ${String(iteration)} ended ${cursor.terminalStatus}`,
      );
    }
    break;
  }

  // An in-flight iteration's recorded input wins over the carry
  // recomputation.
  if (!terminated) {
    const resumeInputRef = findStepInputRef(
      log,
      scopedStepId(primitive.id, iteration),
    );
    if (resumeInputRef !== undefined) {
      currentInput = await env.blobs.resolveRef(resumeInputRef);
    }
  }

  // A recovered iteration whose body was parked or mid-relay is re-linked on
  // its first drive. Later iterations spawn fresh.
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
    // The drive buffers ChildCompleted, which the flush below makes durable.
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

    // Trust the recorded child over the drive's return: a missing child log
    // is re-executed, and its fresh terminal can disagree with a recorded
    // ChildCompleted. `abort.aborted` covers an abort during the drive's
    // commit that has no durable `abortedTeardown` yet.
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
      // A real failure, not an exhaustion. The throw skips routeLoopOutcome,
      // so neither branch is pruned and both run before the run settles
      // failed, as after a failed gate.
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

    // The iteration's outputs live in the child log. The scoped
    // StepCompleted records them for the replay walk.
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
    // maxIterations. Checked before the route, so the throw cannot leave one
    // branch of the loop's dependents pruned.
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
 * The relays a crash-recovered iteration needs on its next drive. An empty
 * list means the forward drive re-adopts the iteration from the child's own
 * log. Unlike `planOnTriggerResume` there is no fresh or terminal arm:
 * `runLoop` owns the iteration cursor, and its replay walk handles those.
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
 * The loop's iteration-failure policy, `"end"` when absent. One read for the
 * replay walk and the post-drive check, so they cannot drift.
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
 * Prune the branch a loop's outcome did not take before the loop's
 * StepCompleted lands, so the scheduler only hands back the live side. A
 * converged loop prunes `onExhausted`, an exhausted one its other dependents.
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
