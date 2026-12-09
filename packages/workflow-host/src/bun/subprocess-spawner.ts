// Bun-backed spawner for the workflow child: launches a host's child
// binary in its own process group.

import { getLogger } from "@intx/log";

import type { NdjsonWriter } from "../ipc/control-sender";
import { EVENT_CHANNEL_FD } from "../ipc/event-channel-fd";
import {
  frameReaderFromStream,
  ndjsonReaderFromStream,
} from "../ipc/stream-readers";
import type { SubprocessHandle, SubprocessSpawner } from "../supervisor/types";

const logger = getLogger(["workflow-host", "bun-spawner"]);

/**
 * Wrap a Bun `FileSink` as the supervisor's `NdjsonWriter`. The
 * supervisor's control-channel sender writes one JSON line per
 * frame (already including the trailing newline); the writer is
 * responsible for passing the bytes through to the child's stdin
 * without buffering across frames so each frame surfaces on the
 * far side as soon as `write()` resolves.
 */
function ndjsonWriterFromFileSink(sink: Bun.FileSink): NdjsonWriter {
  return {
    async write(line: string): Promise<void> {
      const result = sink.write(line);
      if (typeof result !== "number") await result;
      const flushed = sink.flush();
      if (typeof flushed !== "number") await flushed;
    },
  };
}

/**
 * Build a `Bun.spawn`-backed child spawner for `binaryPath`. The child gets
 * exactly the env the supervisor passes in (the trust anchors and
 * substrate-config keys, plus whatever the host added), with no inheritance
 * of the host's process env. Its stdin and stdout are piped as the control
 * channel, its stderr is inherited, and fd 3 is piped for the event channel,
 * whose parent-side read fd becomes the supervisor's `FrameReader`.
 *
 * A child that fails to launch (binary missing or not executable)
 * makes `Bun.spawn` throw, so this spawner throws synchronously and no
 * handle exists. If Bun returns no event channel fd, the spawner kills
 * the child's process group and throws the same way. The supervisor
 * calls the spawner before it enters `starting`, so a first spawn
 * rejects and the supervisor stays idle; a recycle that fails this way
 * shuts the supervisor down. A child that launches and then dies
 * before `ready` ends the control channel, which rejects the ready
 * handshake; the ready timeout covers a child that keeps the channel
 * open without sending `ready`.
 */
export function createBunSubprocessSpawner(
  binaryPath: string,
): SubprocessSpawner {
  if (binaryPath.length === 0) {
    throw new Error(
      "createBunSubprocessSpawner: binaryPath must name the workflow child binary",
    );
  }
  return ({ env }): SubprocessHandle => {
    // The child leads its own process group so a stop reaches the tool
    // subprocesses it started, not just the child's own pid.
    // The fourth slot must stay "pipe": it gives the child the write end at
    // `EVENT_CHANNEL_FD` and the parent the read end as a numeric fd at
    // `proc.stdio[EVENT_CHANNEL_FD]`.
    const proc = Bun.spawn([binaryPath], {
      stdio: ["pipe", "pipe", "inherit", "pipe"],
      env,
      detached: true,
    });
    // Once the final group kill has run, the group id may be reused by an
    // unrelated process group, so later signals must not reach it.
    let groupReleased = false;
    function signalGroup(signal: number | NodeJS.Signals): void {
      if (groupReleased) return;
      try {
        process.kill(-proc.pid, signal);
      } catch (err) {
        const code =
          err instanceof Error && "code" in err ? err.code : undefined;
        if (code === "ESRCH") return;
        // macOS refuses a group signal with EPERM once every process in the
        // group has exited, where Linux reports success. Until Bun reaps the
        // child its pid cannot be reused, so signal the child itself: that
        // succeeds on an exited child and still fails on one we may not signal.
        if (
          code === "EPERM" &&
          proc.exitCode === null &&
          proc.signalCode === null
        ) {
          process.kill(proc.pid, signal);
          return;
        }
        throw err;
      }
    }
    const eventFd = proc.stdio[EVENT_CHANNEL_FD];
    if (typeof eventFd !== "number") {
      // The throw drops the only handle to a child that leads its own group,
      // so stop the group here or nothing will.
      try {
        signalGroup("SIGKILL");
      } catch (err) {
        logger.error`Cannot stop workflow child ${String(proc.pid)} that has no event channel: ${err instanceof Error ? err.message : String(err)}`;
      }
      throw new Error(
        `createBunSubprocessSpawner: Bun.spawn did not return a numeric fd at stdio[${String(EVENT_CHANNEL_FD)}] for the event channel; got ${typeof eventFd}`,
      );
    }
    return {
      pid: proc.pid,
      controlWriter: ndjsonWriterFromFileSink(proc.stdin),
      controlReader: ndjsonReaderFromStream(proc.stdout),
      eventReader: frameReaderFromStream(Bun.file(eventFd).stream()),
      kill(signal?: number | string): void {
        // The supervisor's `SubprocessHandle.kill` widens the signal
        // to `number | string`; `process.kill` accepts
        // `number | NodeJS.Signals`. The supervisor's call sites pass
        // `"SIGTERM"` / `"SIGKILL"` (recycle path) or no argument
        // (shutdown path). Cast at the boundary so the inner call
        // matches the narrower type without coercing valid input.
        if (signal === undefined) {
          signalGroup("SIGTERM");
          return;
        }
        if (typeof signal === "number") {
          signalGroup(signal);
          return;
        }
        // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- supervisor's kill widens to `string`; the runtime accepts the same `"SIG*"` strings, narrowed back at the boundary.
        signalGroup(signal as NodeJS.Signals);
      },
      // Tool subprocesses outlive a child that exits or is killed, so the
      // group is killed before `exited` settles. If the group was already
      // empty when Bun reaped the child, its id could be reused before this
      // kill lands; the window is brief, and closing it needs a process
      // handle such as a pidfd, which Bun does not expose.
      exited: proc.exited.then((code) => {
        try {
          signalGroup("SIGKILL");
          groupReleased = true;
        } catch (err) {
          logger.error`Cannot stop processes left by workflow child ${String(proc.pid)}: ${err instanceof Error ? err.message : String(err)}`;
        }
        return code;
      }),
    };
  };
}
