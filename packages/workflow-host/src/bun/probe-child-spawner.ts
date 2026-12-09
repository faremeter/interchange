// Bun-backed spawner for the one-shot workflow probe child: launches a
// host's probe binary with exactly the env it is given.

import type { ProbeChildHandle, ProbeChildSpawner } from "../probe/index";

/**
 * Build a `Bun.spawn`-backed probe-child spawner for `binaryPath`. The child
 * gets exactly the env the executor passes in, with no inheritance of the
 * host's process env; a host that wants OS handles such as `PATH` in it adds
 * them before calling. Stdout is piped for the result line, stdin is
 * ignored, and stderr is inherited so child diagnostics land on the host's
 * stderr.
 */
export function createBunProbeChildSpawner(
  binaryPath: string,
): ProbeChildSpawner {
  if (binaryPath.length === 0) {
    throw new Error(
      "createBunProbeChildSpawner: binaryPath must name the probe child binary",
    );
  }
  return ({ env }): ProbeChildHandle => {
    const proc = Bun.spawn([binaryPath], {
      stdio: ["ignore", "pipe", "inherit"],
      env,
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
}
