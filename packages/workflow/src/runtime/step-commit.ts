// The events that record a step starting, completing or failing, and the
// commits that land them.

import { hasFailedStep, isRunDone } from "./dag";
import {
  commitBuffered,
  commitBufferedFrom,
  commitFrom as commitDurableFrom,
  commitFromWithStepState,
  type EventDraft,
  type FinishBatch,
  flushChain as flush,
} from "./commit-chain";
import type { StepStateDelta, WorkflowRuntimeEnv } from "./env";
import {
  isApprovalPark,
  type resumeFromLog,
  type RunState,
  type StepFailed,
} from "../state-machine/index";
import type { RunContext } from "./run-context";
import { canRouteTo, recordHandlerSkips, skipEvents } from "./branch";

export function routedOutput(stepId: string, message: string) {
  return { failed: true, stepId, error: { message } };
}

/** The event that cancels a step of a run that is cancelling. */
export function cancelPropagated(
  env: Pick<WorkflowRuntimeEnv, "clock">,
  stepId: string,
): EventDraft {
  return { kind: "CancelPropagated", at: env.clock().toISOString(), stepId };
}

/**
 * The retire of the approval `stepId` waits on, if it waits on one. A step
 * that fails while it waits leaves that approval with no one to take the
 * decision, and the run can go on without it: to a retry, to a handler, or on
 * its other branches. The failure names only the step, so the retire names
 * the approval for whoever offers it for a decision. It lands in the batch
 * that fails the step.
 */
export function retireOpenApproval(
  env: WorkflowRuntimeEnv,
  fresh: RunState,
  stepId: string,
): EventDraft[] {
  const step = fresh.steps.get(stepId);
  const awaiting =
    step?.phase === "awaiting-signal" ? step.awaitingSignal : undefined;
  if (awaiting === undefined || !isApprovalPark(awaiting)) return [];
  return [
    {
      kind: "SignalAwaitAbandoned",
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
export async function buildFailureTerminal(
  run: RunContext,
  unitId: string,
  handlerId: string,
  attempt: number,
  message: string,
): Promise<(fresh: RunState) => EventDraft[]> {
  const { env } = run;
  const skips = await recordHandlerSkips(run, unitId, handlerId, "routed");
  return (fresh) => {
    if (fresh.phase === "cancelling") return [cancelPropagated(env, unitId)];
    const at = env.clock().toISOString();
    const routed = canRouteTo(fresh, handlerId);
    return [
      ...retireOpenApproval(env, fresh, unitId),
      ...(routed ? skips.flatMap((skip) => skipEvents(run, fresh, skip)) : []),
      {
        kind: "StepFailed",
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
 * branch would run.
 * A run that is no longer `running` gets the completion alone, with its
 * output: its cancel sweep settles the branch, and the reducer refuses a
 * skip's StepStarted.
 */
export async function buildSuccessTerminal(
  run: RunContext,
  unitId: string,
  onFailure: string | undefined,
  attempt: number,
  outputRef: string,
): Promise<(fresh: RunState) => EventDraft[]> {
  const { env } = run;
  const skips =
    onFailure === undefined
      ? []
      : await recordHandlerSkips(run, unitId, onFailure, "completed");
  return (fresh) => {
    const completed: EventDraft = {
      kind: "StepCompleted",
      at: env.clock().toISOString(),
      stepId: unitId,
      attempt,
      output: { ref: outputRef },
    };
    if (fresh.phase !== "running") return [completed];
    return [
      ...skips.flatMap((skip) => skipEvents(run, fresh, skip)),
      completed,
    ];
  };
}

/**
 * A StepStarted whose input ref resolves through `env.blobs`, so audit
 * readers and resume see the input the step ran with.
 */
export async function recordStepStarted(
  run: RunContext,
  stepId: string,
  attempt: number,
  input: unknown,
): Promise<EventDraft> {
  const { env } = run;
  const { ref } = await env.blobs.recordOutput(
    `${stepId}.input`,
    attempt,
    input,
  );
  return {
    kind: "StepStarted",
    at: env.clock().toISOString(),
    stepId,
    attempt,
    input: { ref },
  };
}

/** Commit the StepStarted of a single-attempt primitive. */
export async function emitStepStarted(
  run: RunContext,
  stepId: string,
  input: unknown,
): Promise<void> {
  const { env, runId } = run;
  await commitBuffered(
    env,
    runId,
    await recordStepStarted(run, stepId, 1, input),
  );
}

/**
 * The state change of a step turn that settled, held by `runStep` until the
 * one durable commit that records the turn takes it. It never enters the
 * pending buffer, where another writer's flush could carry the events that
 * record it without it.
 */
export type PendingStepState = { delta: StepStateDelta | undefined };

/**
 * Commit the events `build` returns for the chain's current state together
 * with the pending state change, in one durable commit. A failure leaves the
 * change pending. After a failed store write that is harmless: the failure
 * is sticky for the run, so no later commit reaches the store, and a write
 * that landed without saying so does not land twice. A `build` that throws,
 * such as a transition the state machine refuses, leaves the change for the
 * event the caller commits instead.
 */
export async function commitWithStepState(
  run: RunContext,
  pending: PendingStepState,
  build: (fresh: RunState) => readonly EventDraft[],
  finish?: FinishBatch,
): Promise<ReturnType<typeof resumeFromLog>> {
  const { env, runId } = run;
  const delta = pending.delta;
  if (delta === undefined) {
    throw new Error(
      `step-state commit for run ${runId} has no state change to commit`,
    );
  }
  const state = await commitFromWithStepState(env, runId, build, delta, finish);
  pending.delta = undefined;
  return state;
}

// Only a durable completion can close the run in the same batch.
export type InvocationCompletion =
  | { mode: "durable"; canCoalesceRunCompleted: () => boolean }
  | { mode: "buffered" };

// Only map items without a state change can wait for the next flush.
// A settled turn must land with its event, even inside a map.
export async function commitInvocationCompleted(
  run: RunContext,
  stepId: string,
  onFailure: string | undefined,
  attempt: number,
  ref: string,
  completion: InvocationCompletion,
  stepState?: PendingStepState,
): Promise<void> {
  const { definition, env, runId } = run;
  const build = await buildSuccessTerminal(
    run,
    stepId,
    onFailure,
    attempt,
    ref,
  );
  const finish: FinishBatch = (after) => {
    if (
      completion.mode === "buffered" ||
      after.phase !== "running" ||
      !completion.canCoalesceRunCompleted() ||
      !isRunDone(definition, after) ||
      hasFailedStep(after)
    )
      return undefined;
    return { kind: "RunCompleted", at: env.clock().toISOString() };
  };
  if (stepState?.delta !== undefined) {
    await commitWithStepState(run, stepState, build, finish);
  } else if (completion.mode === "buffered") {
    await commitBufferedFrom(env, runId, build);
  } else {
    await commitDurableFrom(env, runId, build, finish);
  }
}

// Commit the batch that fails a unit. One that retires an approval lands
// durably whatever the caller asked: the run's other steps can stay parked
// and write nothing more, and the retire is read from the durable log. One
// that carries a settled turn's state change lands durably with it.
export async function commitFailure(
  run: RunContext,
  build: (fresh: RunState) => readonly EventDraft[],
  durable: boolean,
  stepState?: PendingStepState,
): Promise<ReturnType<typeof resumeFromLog>> {
  const { env, runId } = run;
  let retires = false;
  const tracked = (fresh: RunState): readonly EventDraft[] => {
    const events = build(fresh);
    retires = events.some((event) => event.kind === "SignalAwaitAbandoned");
    return events;
  };
  if (stepState?.delta !== undefined) {
    return commitWithStepState(run, stepState, tracked);
  }
  if (durable) return commitDurableFrom(env, runId, tracked);
  const state = await commitBufferedFrom(env, runId, tracked);
  if (retires) await flush(env, runId);
  return state;
}

// A failure that does not route, of a unit a resume would route were it left
// in flight, lands durably: lost to a crash, the failure would become a route.
// Other branches can keep the run going past it, so the retire of an approval
// the unit waits on lands with it.
export function commitUnroutedFailure(
  run: RunContext,
  failed: EventDraft<StepFailed>,
  routedOnResume: boolean,
): Promise<ReturnType<typeof resumeFromLog>> {
  const { env } = run;
  return commitFailure(
    run,
    (fresh) => [...retireOpenApproval(env, fresh, failed.stepId), failed],
    routedOnResume,
  );
}

/**
 * Commit a single-attempt primitive's StepCompleted with its output
 * recorded in `env.blobs`, so resume hydrates it like a step's output.
 */
export async function emitStepCompleted(
  run: RunContext,
  stepId: string,
  output: unknown,
): Promise<void> {
  const { env, runId } = run;
  const { ref } = await env.blobs.recordOutput(stepId, 1, output);
  const completed: EventDraft = {
    kind: "StepCompleted",
    at: env.clock().toISOString(),
    stepId,
    attempt: 1,
    output: { ref },
  };
  await commitBuffered(env, runId, completed);
}
