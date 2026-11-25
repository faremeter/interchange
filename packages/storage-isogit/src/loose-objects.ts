import { hasCode } from "@intx/types/has-code";
import { syncPath, syncPaths, type StorageRuntime } from "./runtime";

// Inside objects/, so a rename from here into objects/pack/ or a fan-out
// directory stays in one storage namespace, where the runtime makes it atomic.
const STAGING_DIR_NAME = "pack-staging";

export function stagingRootOf(runtime: StorageRuntime, dir: string): string {
  return runtime.path.join(dir, ".git", "objects", STAGING_DIR_NAME);
}

/**
 * Writes loose objects so a crash leaves each one whole or absent: each is
 * written to a temporary file, synced, and renamed into place, over any
 * file already there. `keep` names an object already in place instead,
 * which a write that does not sync may have left unsynced in its file or
 * its directory entry. It trusts the file to be whole: one a crash left
 * torn stays torn, and a read of it fails. `finish` syncs the file of
 * every object kept, then `objects/` and the fan-out directory of every
 * object written or kept, so each is durable once it returns on a runtime
 * that syncs.
 */
export interface LooseObjectWriter {
  write(oid: string, deflated: Uint8Array): Promise<void>;
  keep(oid: string): void;
  finish(): Promise<void>;
}

/**
 * A writer for the loose objects of the repository at `dir`. Each
 * temporary file is `tempPrefix` and a number; it must be in the
 * repository's `objects/`, so its rename stays in one storage namespace.
 */
export function createLooseObjectWriter(
  runtime: StorageRuntime,
  dir: string,
  tempPrefix: string,
): LooseObjectWriter {
  const objectsDir = runtime.path.join(dir, ".git", "objects");
  const fanouts = new Map<string, Promise<void>>();
  const ensureFanout = (fanout: string): Promise<void> => {
    let made = fanouts.get(fanout);
    if (made === undefined) {
      made = runtime.fs.mkdir(fanout).catch((cause: unknown) => {
        if (hasCode(cause) && cause.code === "EEXIST") return;
        throw cause;
      });
      fanouts.set(fanout, made);
    }
    return made;
  };
  const kept = new Set<string>();
  let temps = 0;
  return {
    async write(oid, deflated) {
      const fanout = runtime.path.join(objectsDir, oid.slice(0, 2));
      const temp = `${tempPrefix}${String(temps++)}`;
      try {
        await runtime.fs.writeFile(temp, deflated);
        await syncPath(runtime, temp);
        await ensureFanout(fanout);
        await runtime.fs.rename(temp, runtime.path.join(fanout, oid.slice(2)));
      } catch (cause) {
        await runtime.fs.remove(temp, { force: true }).catch(() => undefined);
        throw cause;
      }
    },
    keep(oid) {
      const fanout = runtime.path.join(objectsDir, oid.slice(0, 2));
      if (!fanouts.has(fanout)) fanouts.set(fanout, Promise.resolve());
      kept.add(runtime.path.join(fanout, oid.slice(2)));
    },
    async finish() {
      if (fanouts.size === 0) return;
      await Promise.all(fanouts.values());
      await syncPaths(runtime, [...kept]);
      await syncPath(runtime, objectsDir);
      await Promise.all(
        [...fanouts.keys()].map((fanout) => syncPath(runtime, fanout)),
      );
    },
  };
}
