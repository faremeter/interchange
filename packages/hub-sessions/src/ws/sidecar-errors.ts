/**
 * A deploy-frame send failure, tagged with whether the `agent.deploy` frame
 * reached the wire. `frameSent: false` means the send was refused before
 * `conn.send` (a guard failed, or the send threw synchronously) -- the deploy
 * provably never started, so a caller may safely roll back anything it staged.
 * `frameSent: true` means the frame was sent and the failure came afterward (ack
 * timeout, sidecar disconnect), so the sidecar may hold a live agent.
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
 * This Hub holds no connection for the allocation generation. The sidecar has
 * not been connected to this Hub since `notConnectedSince`: the later of the
 * router's creation and the last time this Hub lost that generation's binding.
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
 * This Hub holds no current connection for the allocation generation, or the
 * connection closed before the worker answered. The worker may be healthy
 * behind another connection, so callers retry rather than escalate. A caller
 * that has its own reason to stop waiting, such as an operator cancel, may
 * stop retrying a {@link WorkflowControlNotConnectedError}.
 */
export class WorkflowControlUnreachableError extends Error {
  constructor(message: string, cause?: unknown) {
    super(message, { cause });
    this.name = "WorkflowControlUnreachableError";
  }
}

/**
 * This Hub holds no connection for the allocation generation, and has held
 * none since `notConnectedSince`.
 */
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
 * The worker acknowledged the control command, but the Hub could not process
 * the acknowledgement in time. The worker answered, so this never counts as
 * the worker failing to comply.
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
 * A conditional standby command or idle check (`minQuietMs`) was refused
 * because the child has not been quiet long enough yet, input still waits for
 * it, the run ended, the attempt was abandoned, or the child ran again before
 * the answer. `quietForMs` is how long the child had been quiet (0 in all
 * cases except a quiet child below `minQuietMs`).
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
