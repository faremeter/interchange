import type { WorkflowClosure } from "../workflow-closure";

/**
 * A workflow closure for a test whose code path never reads one. Any read
 * rejects, so a path that does read it fails loudly instead of loading
 * nothing.
 */
export function unusedWorkflowClosure(
  location = "/unused-closure",
): WorkflowClosure {
  const read = () => new Error(`unused test closure at ${location} was read`);
  const refuse = () => Promise.reject(read());
  return {
    root: {
      key: location,
      location,
      get manifest(): never {
        throw read();
      },
      resolveEntry: refuse,
    },
    dependency: refuse,
  };
}
