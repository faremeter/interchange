export class WorkflowProvisioningError extends Error {
  readonly code: string;

  constructor(code: string, message: string, options?: { cause?: unknown }) {
    super(message, options);
    this.name = "WorkflowProvisioningError";
    this.code = code;
  }
}
