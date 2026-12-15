// Bringing a resumed run's log to a state the scheduler can continue from.

import { onFailureOf } from "../definition/index";
import { resumeResidualOf } from "./dag";
import {
  commitFrom as commitDurableFrom,
  markRepoWriteFailure,
  reloadState,
} from "./commit-chain";
import {
  EphemeralResumeSeedError,
  RuntimeResumeUnsupportedError,
  throwIfHostStopped,
} from "./errors";
import type { RunState, WorkflowEvent } from "../state-machine/index";
import type { RunContext } from "./run-context";
import { canRouteTo, pruneAroundRoute } from "./branch";
import { routedOutput } from "./step-commit";

/**
 * Append the resume seed's events the store does not hold yet. Seeds carry
 * their sequence numbers, and the caller owns the log while seeding, so they
 * are appended verbatim outside the commit chain.
 */
export async function seedLog(
  run: RunContext,
  seed: readonly WorkflowEvent[],
): Promise<void> {
  const { env, runId } = run;
  const existing = await env.repoStore.read(runId);
  throwIfHostStopped(env);
  const existingBySeq = new Map(existing.map((e) => [e.seq, e]));
  for (const event of seed) {
    const already = existingBySeq.get(event.seq);
    if (already !== undefined) {
      // Matching kinds alone could hide a conflicting payload.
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

  // Diagnose missing seed storage before either result reconstruction
  // or a downstream selector tries to resolve the first blob.
  const seedBlobRefs = seed.filter(
    (e): e is typeof e & { kind: "StepCompleted" } =>
      e.kind === "StepCompleted" && e.output.ref.startsWith("blob:"),
  );
  if (seedBlobRefs.length > 0 && env.blobs.ephemeral) {
    throw new EphemeralResumeSeedError(seedBlobRefs.length);
  }
}

/**
 * Fail each agent step or action a crash left in flight, since retrying it
 * could repeat its effects. As with exhausted retries, the failure routes to
 * the onFailure handler if it still can. A step left in a phase resume cannot
 * continue throws `RuntimeResumeUnsupportedError`.
 */
export async function settleCrashedInvocations(
  run: RunContext,
  initial: RunState,
): Promise<RunState> {
  const { definition, env, runId } = run;
  // The cancel path settles unfinished steps itself.
  if (initial.phase !== "running") return initial;
  const crashedInFlight: { stepId: string; attempt: number }[] = [];
  // Classify all steps before settling any. Each commit replaces state,
  // so committing here would leave the loop iterating the old step map.
  for (const [stepId, stepState] of initial.steps) {
    const residual = resumeResidualOf(definition, stepId, stepState.phase);
    if (residual === "continue") {
      continue;
    }
    if (residual === "crashed-invocation") {
      crashedInFlight.push({
        stepId,
        attempt: stepState.currentAttempt,
      });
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

  let state = initial;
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
  return state;
}

/**
 * Restore the handler inputs of units that routed their failure, and finish
 * pruning a crash interrupted. Only a running workflow can write skips. A
 * completed unit may itself have been skipped while its handler stayed live.
 */
export async function restoreRoutedOutputs(
  run: RunContext,
  state: RunState,
  stepOutputs: Record<string, unknown>,
  cancel: AbortSignal,
): Promise<RunState> {
  const { definition, env, runId } = run;
  if (state.phase !== "running") return state;
  for (const [stepId, primitive] of Object.entries(definition.steps)) {
    const onFailure = onFailureOf(primitive);
    const step = state.steps.get(stepId);
    if (onFailure === undefined || step?.phase !== "routed") continue;
    await pruneAroundRoute(run, stepId, onFailure, "routed", cancel);
    if (step.lastError === undefined) {
      throw new Error(
        `routed unit ${stepId} has no lastError to reconstruct its onFailure sentinel`,
      );
    }
    stepOutputs[stepId] = routedOutput(stepId, step.lastError.message);
  }
  return reloadState(env, runId);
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
