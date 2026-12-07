// Bun-backed spawn edge for the one-shot workflow probe child.
//
// Resolves `bin/workflow-probe-child` and returns a `ProbeChildSpawner`
// that launches it with a fresh env.

import { fileURLToPath } from "node:url";

import type {
  ProbeChildHandle,
  ProbeChildSpawner,
} from "@intx/workflow-host/probe";
import { childOsEnv } from "./child-os-env";

const SIDECAR_WORKFLOW_PROBE_CHILD_BINARY: string = fileURLToPath(
  import.meta.resolve("../bin/workflow-probe-child"),
);

/**
 * A `Bun.spawn`-backed spawner for this package's `bin/workflow-probe-child`.
 * It adds the OS handles of `childOsEnv` to the executor's fresh env (no
 * `process.env` spread). Stdout is piped for the result line, stdin is
 * ignored, and stderr is inherited so child diagnostics land on the
 * sidecar's stderr.
 */
export const defaultProbeChildSpawner: ProbeChildSpawner = ({
  env,
}): ProbeChildHandle => {
  const proc = Bun.spawn([SIDECAR_WORKFLOW_PROBE_CHILD_BINARY], {
    stdio: ["ignore", "pipe", "inherit"],
    env: { ...childOsEnv(process.env), ...env },
  });
  return {
    pid: proc.pid,
    stdout: proc.stdout,
    kill(signal?: number | string): void {
      if (signal === undefined) {
        proc.kill();
        return;
      }
      if (typeof signal === "number") {
        proc.kill(signal);
        return;
      }
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- the probe reaper passes "SIGTERM"/"SIGKILL"; Bun's runtime accepts the same "SIG*" strings, narrowed back at the boundary.
      proc.kill(signal as NodeJS.Signals);
    },
    exited: proc.exited,
  };
};
