// Errors the runtime raises, and the checks that turn a host stop into one.

import type { StepStateDelta, WorkflowRuntimeEnv } from "./env";

/**
 * Thrown when a resumed run's log leaves a step in a phase no schedulable
 * primitive can advance, such as mid-`map`, or a consumed signal it cannot
 * bind to one gate. `resumeResidualOf` decides which phases resume. The run
 * records the throw as `RunFailed`, rather than stalling with no schedulable
 * primitives.
 */
export class RuntimeResumeUnsupportedError extends Error {
  readonly stepId: string;
  readonly awaitedPrimitive: "awaiting-signal" | "awaiting-timer" | "in-flight";
  constructor(
    stepId: string,
    awaitedPrimitive: "awaiting-signal" | "awaiting-timer" | "in-flight",
    detail: string,
  ) {
    super(
      `resume against a durable log whose step ${stepId} is ${awaitedPrimitive} is not supported by the in-process runtime: ${detail}`,
    );
    this.name = "RuntimeResumeUnsupportedError";
    this.stepId = stepId;
    this.awaitedPrimitive = awaitedPrimitive;
  }
}

/**
 * Thrown when a seeded resume names blob refs and the env's blob
 * substrate is ephemeral. The seed is left as it was: writing a
 * terminal event would make a later resume on the substrate that
 * holds those blobs see a failed run.
 */
export class EphemeralResumeSeedError extends Error {
  constructor(blobOutputCount: number) {
    super(
      `resume requires the BlobSubstrate that recorded the seed log's blob refs (${String(blobOutputCount)} blob output(s) present); the runLocal in-memory substrate is ephemeral and starts empty. Pass the originating env, or use a durable substrate.`,
    );
    this.name = "EphemeralResumeSeedError";
  }
}

/**
 * Thrown by a step invoker whose step did its work but whose outcome cannot
 * be recorded: settling the turn, a connector reply or closing the inference
 * loop failed after the work ran. The work already happened, so the runtime
 * lands a failure with retries exhausted and neither retries nor routes it.
 * `stepState` is the settled turn's state change, committed with that
 * failure so the step's state records the turn that ran.
 */
export class StepOutcomeCommitError extends Error {
  readonly stepState: StepStateDelta | undefined;
  constructor(
    cause: unknown,
    failed: "commit" | "close",
    stepState?: StepStateDelta,
  ) {
    // A close can fail after the turn settled, so its message must not
    // claim the commit failed.
    const what =
      failed === "commit"
        ? "the step's outcome could not be committed"
        : "closing the step's agent failed after its turn";
    super(`${what}: ${thrownMessage(cause)}`, { cause });
    this.name = "StepOutcomeCommitError";
    this.stepState = stepState;
  }
}

/**
 * Thrown when `env.hostStop` aborts. Parked waits detach and an invocation
 * that did not finish settles on resume as crashed mid-invocation, so the
 * run writes no `RunFailed` and no `StepFailed` for them. An output a step
 * already returned still commits if the store accepts writes, and so does a
 * settled turn's state change, with the event that records the turn, such
 * as its `SignalAwaited` or `StepFailed`.
 */
export class WorkflowHostStoppedError extends Error {
  constructor(
    message = "workflow host stopped",
    options?: { cause?: unknown },
  ) {
    super(message, options);
    this.name = "WorkflowHostStoppedError";
  }
}

export function isHostStopped(
  cause: unknown,
): cause is WorkflowHostStoppedError {
  return cause instanceof WorkflowHostStoppedError;
}

export function throwIfHostStopped(
  env: Pick<WorkflowRuntimeEnv, "hostStop">,
): void {
  if (env.hostStop?.aborted) {
    throw new WorkflowHostStoppedError();
  }
}

/** Rethrow a failure as a host stop when the host stopped during it. */
export function rethrowIfHostStopped(
  env: Pick<WorkflowRuntimeEnv, "hostStop">,
  cause: unknown,
): void {
  if (isHostStopped(cause)) throw cause;
  if (env.hostStop?.aborted) {
    throw new WorkflowHostStoppedError("workflow host stopped", { cause });
  }
}

export function thrownMessage(cause: unknown): string {
  return cause instanceof Error ? cause.message : String(cause);
}

/**
 * Thrown by the `childWorkflow` primitive when its child ends failed or
 * cancelled, so the spawn step fails rather than completing with the
 * child's status as its output.
 */
export class ChildWorkflowFailedError extends Error {
  readonly childTerminalStatus: "failed" | "cancelled";
  constructor(message: string, childTerminalStatus: "failed" | "cancelled") {
    super(message);
    this.name = "ChildWorkflowFailedError";
    this.childTerminalStatus = childTerminalStatus;
  }
}

/**
 * A unit's work succeeded, but committing its terminal (the handler branch
 * prune or StepCompleted) threw. It lands as a bare failure: a route would
 * fire the handler for work that succeeded, and a retry would repeat it.
 */
export class SuccessTerminalizationError extends Error {
  constructor(cause: unknown) {
    super(thrownMessage(cause), { cause });
    this.name = "SuccessTerminalizationError";
  }
}
