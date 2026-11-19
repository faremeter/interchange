import git, { type FsClient } from "isomorphic-git";
import { getLogger } from "@intx/log";
import { hasCode } from "@intx/types/has-code";
import { hexEncode } from "@intx/types/hex";
import {
  promiseFsMethods,
  syncPath,
  syncPaths,
  type NormalizedStorageRuntime,
} from "./runtime";
import {
  forgetSyncRecord,
  noteFanoutWrite,
  syncObjectsAndRefs,
} from "./sync-record";

// Inside objects/, so a rename from here into objects/pack/ or a fan-out
// directory stays in one storage namespace, where the runtime makes it atomic.
const STAGING_DIR_NAME = "pack-staging";

export function stagingRootOf(
  runtime: NormalizedStorageRuntime,
  dir: string,
): string {
  return runtime.path.join(dir, ".git", "objects", STAGING_DIR_NAME);
}

const LOOSE_OBJECT_PATH = /^[0-9a-f]{2}[/\\][0-9a-f]{38}$/;

const logger = getLogger(["storage-isogit", "loose-objects"]);

// The kept objects whose sync failed in this process, per runtime. On Linux
// a later sync of the same file can succeed though the kernel dropped what
// the failed one was writing back, so such an object is not synced again
// but written again.
const failedKeptSyncs = new WeakMap<NormalizedStorageRuntime, Set<string>>();

/**
 * Writes loose objects so a crash leaves each one whole or absent: each is
 * written to a temporary file, synced, and renamed into place. `keep`
 * names an object already in place that an older store may have left
 * unsynced; one a crash tore stays torn. `finish` syncs every kept file
 * and the fan-out directory of every object written or kept, so each is
 * durable once it returns. A kept file whose sync fails is written again
 * from its bytes once they hash to its id. A writer dropped before `finish`
 * leaves its directories to the next `syncObjectsAndRefs` of the repository.
 */
export interface LooseObjectWriter {
  write(oid: string, deflated: Uint8Array): Promise<void>;
  keep(oid: string): void;
  finish(): Promise<void>;
}

/**
 * A writer for the loose objects of the repository at `dir`. Each
 * temporary file is `tempPrefix` and a number in `tempDir`, which it makes
 * if needed; that must be in the repository's `objects/`, so its rename
 * stays in one storage namespace.
 */
export function createLooseObjectWriter(
  runtime: NormalizedStorageRuntime,
  dir: string,
  tempDir: string,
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
  let madeTempDir: Promise<void> | undefined;
  const forgettingOnFailure = async (step: () => Promise<void>) => {
    try {
      await step();
    } catch (cause) {
      forgetSyncRecord(runtime, dir);
      throw cause;
    }
  };
  const write = async (oid: string, deflated: Uint8Array): Promise<void> => {
    const fanout = runtime.path.join(objectsDir, oid.slice(0, 2));
    const temp = runtime.path.join(tempDir, `${tempPrefix}${String(temps++)}`);
    madeTempDir ??= runtime.fs.mkdir(tempDir, { recursive: true });
    await madeTempDir;
    try {
      await runtime.fs.writeFile(temp, deflated);
      await syncPath(runtime, temp);
      await ensureFanout(fanout);
      noteFanoutWrite(runtime, dir, fanout);
      await runtime.fs.rename(temp, runtime.path.join(fanout, oid.slice(2)));
    } catch (cause) {
      await runtime.fs.remove(temp, { force: true }).catch(() => undefined);
      throw cause;
    }
  };
  const syncKept = async (): Promise<void> => {
    let failed = failedKeptSyncs.get(runtime);
    if (failed === undefined) {
      failed = new Set();
      failedKeptSyncs.set(runtime, failed);
    }
    const untried = [...kept].filter((file) => !failed.has(file));
    try {
      await syncPaths(runtime, untried);
    } catch (cause) {
      logger.warn`Cannot sync objects of ${dir} in place, so they are written again: ${cause instanceof Error ? cause.message : String(cause)}`;
      for (const file of untried) failed.add(file);
    }
    for (const file of kept) {
      if (!failed.has(file)) continue;
      const oid = runtime.path.relative(objectsDir, file).replace(/[/\\]/, "");
      // Read as content, it must hash to its id.
      await git.readObject({ fs: runtime.fs.git, dir, oid, format: "content" });
      await write(oid, await runtime.fs.readFile(file));
      failed.delete(file);
    }
  };
  return {
    write: (oid, deflated) => forgettingOnFailure(() => write(oid, deflated)),
    keep(oid) {
      const fanout = runtime.path.join(objectsDir, oid.slice(0, 2));
      if (!fanouts.has(fanout)) fanouts.set(fanout, Promise.resolve());
      kept.add(runtime.path.join(fanout, oid.slice(2)));
    },
    finish: () =>
      forgettingOnFailure(async () => {
        await Promise.all(fanouts.values());
        await syncKept();
        await syncObjectsAndRefs(runtime, dir, [...fanouts.keys()]);
      }),
  };
}

/**
 * An isomorphic-git client that writes each new loose object through a
 * `LooseObjectWriter`, so once `finish` returns a ref can name every object
 * made through `fs`. An object already in place is kept unless `durable`
 * says it is on disk. The caller holds the repository's lock until
 * `finish` returns.
 */
export function createDurableObjectWrites(
  runtime: NormalizedStorageRuntime,
  dir: string,
  durable: (oid: string) => boolean,
): { fs: FsClient; finish(): Promise<void> } {
  const objectsDir = runtime.path.resolve(
    runtime.path.join(dir, ".git", "objects"),
  );
  const writer = createLooseObjectWriter(
    runtime,
    dir,
    stagingRootOf(runtime, dir),
    `write-${hexEncode(crypto.getRandomValues(new Uint8Array(8)))}-`,
  );
  const looseOid = (filepath: unknown): string | undefined => {
    if (typeof filepath !== "string") return undefined;
    const relative = runtime.path.relative(
      objectsDir,
      runtime.path.resolve(filepath),
    );
    return LOOSE_OBJECT_PATH.test(relative)
      ? relative.replace(/[/\\]/, "")
      : undefined;
  };
  const base = promiseFsMethods(runtime.fs.git);
  // isomorphic-git binds `promises` only when it is an enumerable own
  // property; otherwise it binds the client as a callback filesystem.
  const fs: FsClient = {
    promises: {
      ...base,
      // isomorphic-git stats a loose object before it writes it, and skips
      // one it finds.
      stat: async (...args: unknown[]) => {
        const found = await base.stat(...args);
        const oid = looseOid(args[0]);
        if (oid !== undefined && !durable(oid)) writer.keep(oid);
        return found;
      },
      writeFile: async (...args: unknown[]) => {
        const [filepath, data] = args;
        const oid = looseOid(filepath);
        if (oid === undefined) return base.writeFile(...args);
        if (!(data instanceof Uint8Array)) {
          throw new TypeError(`loose object ${oid} is not bytes`);
        }
        await writer.write(oid, data);
      },
    },
  };
  return { fs, finish: () => writer.finish() };
}
