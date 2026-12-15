// Errors the runtime raises, and the checks that turn a host stop into one.

import type { StepStateDelta, WorkflowRuntimeEnv } from "./env";

/**
 * Thrown when `runtimeRun` is asked to resume from a durable log it
 * cannot honour with its in-process re-arming surface. The log may be a
 * supplied `resumeFromEvents` seed or one this call adopts from the
 * durable store (a seedless recovery call).
 *
 * The v1 runtime body supports resume when every remaining non-terminal
 * entry in the reconstructed `state.steps` is either aligned on a step
 * boundary or left in one of the resumable carve-outs (an in-flight
 * `loop` container, or an `awaitSignal` step still `awaiting-signal`
 * [re-parked] or left `in-flight` after a mover already logged, a
 * `SignalReceived` or a timed gate's `TimerFired`), or is a
 * crash-mid-invocation step (an agent `step` or `action` left
 * `in-flight`) which the runtime settles as a terminal `StepFailed`
 * rather than re-arming. A log that stops while a step is
 * `awaiting-timer`, mid-`map`, or otherwise `in-flight` with no
 * resumable carve-out has no schedulable primitive to advance it.
 * The runtime cannot re-arm the timer scheduler entry or rebuild the
 * inner-map iteration state from the log alone. The run records that
 * throw as `RunFailed`.
 *
 * Surfacing the limitation as a structured error keeps the contract
 * honest instead of stalling with an opaque "no schedulable
 * primitives" message.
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
 * Thrown by a step invoker whose step did its work but whose outcome the run
 * must not record: settling the turn failed after the inference loop's send
 * settled, the connector thread refused a reply that was sent, or closing the
 * inference loop failed after the turn. The work already happened, so the
 * runtime records neither the step's output nor its park, lands it as a failure
 * with its retries exhausted, and neither retries nor routes it, the same as
 * when recording a completed step's output fails. `stepState` is the settled
 * turn's state change, when the turn produced one: the runtime commits it with
 * that failure, so the step's state records the turn that ran.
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
 * Thrown when `env.hostStop` aborts while a run is executing, parked, or
 * between steps. Parked waits unwind without writing terminal or failure
 * events, active step/action invocations receive an abort signal and unwind
 * without recording `StepFailed` or `RunFailed` (settled on resume under the
 * crash-mid-invocation path if they did not complete), and a step/action that
 * already returned an output commits normally if writes are still accepted.
 * A step turn that settled commits its state change with the event that
 * records it, its `SignalAwaited` or its `StepFailed`, before the run
 * unwinds.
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
 * Sentinel error type the `childWorkflow` primitive throws when the
 * spawned child run ends in a non-success terminal phase. The runtime
 * body's safe-runner catches it and commits `StepFailed` on the
 * parent's spawn step; downstream parent steps then see the parent
 * step as failed rather than `completed` with a hidden
 * `terminalStatus` payload.
 */
export class ChildWorkflowFailedError extends Error {
  readonly childTerminalStatus: "failed" | "cancelled";
  constructor(message: string, childTerminalStatus: "failed" | "cancelled") {
    super(message);
    this.name = "ChildWorkflowFailedError";
    this.childTerminalStatus = childTerminalStatus;
  }
}

// A unit's work succeeded but landing its terminal -- pruning the handler
// branch or committing StepCompleted -- threw (e.g. a transient durable-store
// failure). Distinct from an invocation failure so the runner catches land a
// bare failure rather than routing to the onFailure handler or retrying: the
// work is already done, so a route would invert a success into a fired handler
// and a retry would re-invoke it.
export class SuccessTerminalizationError extends Error {
  constructor(cause: unknown) {
    super(thrownMessage(cause), { cause });
    this.name = "SuccessTerminalizationError";
  }
}
