// The Node process host's wrapper around `runWorkflowProbeChild`: the env
// is `process.env`, the result goes to stdout, and the closure opens from
// the package directory the sidecar materialized.

import { openNodeWorkflowClosure } from "../node-workflow-closure";
import { runWorkflowProbeChild, type ProbeChildLineWriter } from "./child-core";
import type { WalkCapabilities } from "./protocol";

export type { ProbeChildLineWriter } from "./child-core";

export interface RunProbeChildOpts {
  /** Raw env the child reads its anchors from (defaults to `process.env`). */
  rawEnv?: Readonly<Record<string, string | undefined>>;
  /** Result-line sink (defaults to a drained `process.stdout` write). */
  writeLine?: ProbeChildLineWriter;
}

/**
 * Run the probe child in a Node process: `runWorkflowProbeChild` over
 * `process.env` and stdout, with the closure opened from the package
 * directory `PROBE_CLOSURE_REF` names.
 */
export async function runWorkflowProbeChildFromProcessEnv(
  walkCapabilities: WalkCapabilities,
  opts: RunProbeChildOpts = {},
): Promise<void> {
  await runWorkflowProbeChild(walkCapabilities, {
    rawEnv: opts.rawEnv ?? process.env,
    writeLine: opts.writeLine ?? defaultStdoutWriteLine,
    openClosure: (closureRef) => openNodeWorkflowClosure(closureRef),
  });
}

function defaultStdoutWriteLine(line: string): Promise<void> {
  return new Promise((resolve, reject) => {
    process.stdout.write(line, (err) => {
      if (err) reject(err);
      else resolve();
    });
  });
}
