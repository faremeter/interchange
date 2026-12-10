/**
 * `frameSent: false`: the `agent.deploy` frame never reached the wire, so the
 * caller may safely roll back what it staged. `frameSent: true`: the failure
 * came after the send (ack timeout, disconnect), so the sidecar may hold a
 * live agent.
 */
export interface DeployFrameFailure extends Error {
  readonly frameSent: boolean;
}

export function deployFrameFailure(
  message: string,
  frameSent: boolean,
  cause?: unknown,
): DeployFrameFailure {
  return Object.assign(new Error(message, { cause }), { frameSent });
}

export function isDeployFrameFailure(err: unknown): err is DeployFrameFailure {
  return (
    err instanceof Error &&
    "frameSent" in err &&
    typeof err.frameSent === "boolean"
  );
}

/**
 * Identity validation failed or remained pending at the connection deadline.
 * Readiness is unknown: the worker may be healthy behind the lookup, so
 * callers must retry rather than treat this as a missed connection deadline.
 */
export class SidecarIdentityValidationError extends Error {
  constructor(allocationId: string, generation: number, cause?: unknown) {
    super(
      `Cannot validate sidecar identity for allocation ${allocationId} generation ${String(generation)}`,
      { cause },
    );
    this.name = "SidecarIdentityValidationError";
  }
}

/**
 * No connection for the generation on this Hub. `notConnectedSince` is the
 * later of router creation and the last loss of that generation's binding.
 */
export class SidecarNotConnectedError extends Error {
  readonly notConnectedSince: Date;

  constructor(message: string, notConnectedSince: Date) {
    super(message);
    this.name = "SidecarNotConnectedError";
    this.notConnectedSince = notConnectedSince;
  }
}

/**
 * No current connection, or it closed before the worker answered. The worker
 * may be healthy behind another connection, so callers retry rather than
 * escalate, unless they have their own reason to stop (e.g. operator cancel)
 * and got a {@link WorkflowControlNotConnectedError}.
 */
export class WorkflowControlUnreachableError extends Error {
  constructor(message: string, cause?: unknown) {
    super(message, { cause });
    this.name = "WorkflowControlUnreachableError";
  }
}

/** No connection for the generation since `notConnectedSince`. */
export class WorkflowControlNotConnectedError extends WorkflowControlUnreachableError {
  readonly notConnectedSince: Date;

  constructor(cause: SidecarNotConnectedError) {
    super(cause.message, cause);
    this.name = "WorkflowControlNotConnectedError";
    this.notConnectedSince = cause.notConnectedSince;
  }
}

/** A connected worker is still deploying and cannot process control yet. */
export class WorkflowControlInitializingError extends Error {
  constructor() {
    super("Workflow deployment is still being initialized");
    this.name = "WorkflowControlInitializingError";
  }
}

/**
 * The worker acknowledged, but the Hub could not process the ack in time.
 * Never counts as the worker failing to comply.
 */
export class WorkflowControlUnconfirmedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowControlUnconfirmedError";
  }
}

/** A live worker connection did not answer the control command in time. */
export class WorkflowControlTimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowControlTimeoutError";
  }
}

/** A live worker answered the control command with an error. */
export class WorkflowControlRejectedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowControlRejectedError";
  }
}

/**
 * A `minQuietMs` standby or idle check was refused: not quiet long enough,
 * input pending, run ended, attempt abandoned, or the child ran again before
 * the answer. `quietForMs` is 0 except for a quiet child below `minQuietMs`.
 */
export class WorkflowControlNotIdleError extends WorkflowControlRejectedError {
  readonly quietForMs: number;
  constructor(message: string, quietForMs: number) {
    super(message);
    this.name = "WorkflowControlNotIdleError";
    this.quietForMs = quietForMs;
  }
}

/**
 * The worker stopped, but the Hub does not hold the history it reported. The
 * stop stays unconfirmed and unfenced, so that history can still land.
 */
export class WorkflowControlHistoryPendingError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(`Workflow history has not reached the Hub: ${message}`, options);
    this.name = "WorkflowControlHistoryPendingError";
  }
}
