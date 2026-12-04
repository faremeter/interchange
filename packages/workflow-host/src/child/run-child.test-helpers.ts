import { openNodeWorkflowClosure } from "../node-workflow-closure";
import { runWorkflowChild, type RunWorkflowChildOpts } from "./run-child";

// Omit `closure` from each member, so the options keep their pairing.
type OptsWithoutClosure<T> = T extends unknown ? Omit<T, "closure"> : never;

/**
 * Run the child over the closure its spawn env's closure directory names.
 * Opening inside the same promise keeps a closure that fails to open
 * rejecting the run the test awaits.
 */
export async function runChildAt(
  opts: OptsWithoutClosure<RunWorkflowChildOpts>,
): ReturnType<typeof runWorkflowChild> {
  return runWorkflowChild({
    ...opts,
    closure: await openNodeWorkflowClosure(opts.env.closurePackageDir),
  });
}
