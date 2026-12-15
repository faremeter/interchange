// A run's terminal event, including for a body that threw, and the result
// read back from the log.

import {
  commitBufferedFrom,
  commitFrom as commitDurableFrom,
  type EventDraft,
  isRepoWriteFailure,
  prepareBatch,
  runAfterDiscardingBuffer,
} from "./commit-chain";
import type { RunResult, WorkflowRuntimeEnv } from "./env";
import { EphemeralResumeSeedError, thrownMessage } from "./errors";
import {
  decideTerminalRunFlip,
  isTerminalRunPhase,
  resumeFromLog,
  type RunState,
  type WorkflowEvent,
} from "../state-machine/index";
import type { RunContext } from "./run-context";

async function durableState(run: RunContext): Promise<RunState> {
  const { env, runId } = run;
  return resumeFromLog(runId, await env.repoStore.read(runId));
}

function rethrowOriginal(cause: unknown, failure: unknown): never {
  throw new Error(thrownMessage(cause), { cause: failure });
}

export function childCancelEvents(state: RunState, at: string): EventDraft[] {
  const events: EventDraft[] = [];
  for (const [childRunId, child] of state.children) {
    if (!child.cancelRequested && child.terminalStatus === undefined) {
      events.push({ kind: "ChildCancelRequested", at, childRunId });
    }
  }
  return events;
}

// Discovery skips a terminal run, so an unreadable output blob must not hide
// its terminal event: the second read retries a transient failure and omits a
// blob that stays unreadable.
async function resultFromDurableTerminal(
  env: WorkflowRuntimeEnv,
  state: RunState,
): Promise<RunResult> {
  try {
    return await buildResultFromLog(env, state, "strict");
  } catch {
    return buildResultFromLog(env, state, "omit-unreadable");
  }
}

async function appendEvents(
  run: RunContext,
  events: readonly WorkflowEvent[],
  next: RunState,
  cause: unknown,
  settleCancelling = true,
): Promise<RunResult> {
  const { env, runId } = run;
  try {
    await env.repoStore.appendBatch(runId, events);
  } catch (failure) {
    const again = await durableState(run);
    if (isTerminalRunPhase(again.phase)) {
      return resultFromDurableTerminal(env, again);
    }
    // A supervisor cancel can land during the append, and nothing in the
    // body is left to record `RunCancelled`. One attempt does, with
    // `settleCancelling` false so a store that keeps failing rejects.
    if (settleCancelling && again.phase === "cancelling") {
      return appendCancellingTerminal(run, again, cause);
    }
    rethrowOriginal(cause, failure);
  }
  return resultFromDurableTerminal(env, next);
}

async function appendRunFailed(
  run: RunContext,
  state: RunState,
  cause: unknown,
): Promise<RunResult> {
  const { env } = run;
  const at = env.clock().toISOString();
  const failed: EventDraft = {
    kind: "RunFailed",
    at,
    error: { message: thrownMessage(cause) },
  };
  let built: ReturnType<typeof prepareBatch>;
  try {
    built = prepareBatch(state, [failed]);
  } catch (failure) {
    const again = await durableState(run);
    if (isTerminalRunPhase(again.phase)) {
      return resultFromDurableTerminal(env, again);
    }
    if (again.phase === "cancelling") {
      return appendCancellingTerminal(run, again, cause);
    }
    rethrowOriginal(cause, failure);
  }
  return appendEvents(run, built.events, built.next, cause);
}

async function appendCancellingTerminal(
  run: RunContext,
  state: RunState,
  cause: unknown,
): Promise<RunResult> {
  const { env } = run;
  const at = env.clock().toISOString();
  let built: ReturnType<typeof prepareBatch>;
  try {
    built = prepareBatch(state, [
      ...childCancelEvents(state, at),
      { kind: "RunCancelled", at },
    ]);
  } catch (failure) {
    const again = await durableState(run);
    if (isTerminalRunPhase(again.phase)) {
      return resultFromDurableTerminal(env, again);
    }
    rethrowOriginal(cause, failure);
  }
  return appendEvents(run, built.events, built.next, cause, false);
}

/**
 * Settle a run whose body threw: return its result if the log already ended
 * it, and otherwise commit `RunCancelled` or `RunFailed`. A failure a retry
 * can recover, and a run that never started, are rethrown instead.
 */
export async function settleThrownBody(
  run: RunContext,
  cause: unknown,
): Promise<RunResult> {
  const { env, runId } = run;
  // A failed write or missing seed blobs can be retried from the durable
  // history. Appending RunFailed would prevent that recovery.
  if (isRepoWriteFailure(cause) || cause instanceof EphemeralResumeSeedError) {
    throw cause;
  }
  return runAfterDiscardingBuffer(env, runId, async () => {
    const state = await durableState(run);
    if (isTerminalRunPhase(state.phase)) {
      try {
        return await buildResultFromLog(env, state, "strict");
      } catch (failure) {
        // Keep the original error if rebuilding the result also fails.
        rethrowOriginal(cause, failure);
      }
    }
    if (state.phase === "pending") throw cause;
    if (state.phase === "cancelling") {
      return appendCancellingTerminal(run, state, cause);
    }
    return appendRunFailed(run, state, cause);
  });
}

export function runResult(
  state: RunState,
  events: readonly WorkflowEvent[],
  outputs: Record<string, unknown>,
): RunResult {
  return {
    runId: state.runId,
    terminalStatus: decideTerminalRunFlip(state.phase),
    outputs,
    events,
  };
}

type OutputPolicy = "strict" | "omit-unreadable";

/**
 * The outputs of the log's StepCompleted events, skip sentinels included. A
 * routed unit has none: `restoreRoutedOutputs` rebuilds it from the unit's
 * StepFailed.
 */
export async function readStepOutputs(
  env: WorkflowRuntimeEnv,
  events: readonly WorkflowEvent[],
  policy: OutputPolicy,
): Promise<Record<string, unknown>> {
  const outputs: Record<string, unknown> = {};
  for (const event of events) {
    if (event.kind !== "StepCompleted") continue;
    try {
      outputs[event.stepId] = await env.blobs.resolveRef(event.output.ref);
    } catch (cause) {
      if (policy === "strict") throw cause;
    }
  }
  return outputs;
}

export async function buildResultFromLog(
  env: WorkflowRuntimeEnv,
  state: RunState,
  policy: OutputPolicy,
): Promise<RunResult> {
  const events = await env.repoStore.read(state.runId);
  return runResult(state, events, await readStepOutputs(env, events, policy));
}

export function settleCancelling(run: RunContext): Promise<RunState> {
  const { env, runId } = run;
  return commitDurableFrom(env, runId, (fresh) => {
    const at = env.clock().toISOString();
    return [...childCancelEvents(fresh, at), { kind: "RunCancelled", at }];
  });
}

export function emitChildCancelCascade(run: RunContext): Promise<RunState> {
  const { env, runId } = run;
  return commitBufferedFrom(env, runId, (fresh) =>
    childCancelEvents(fresh, env.clock().toISOString()),
  );
}
