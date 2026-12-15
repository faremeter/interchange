import git, { Errors, type FsClient } from "isomorphic-git";
import {
  pathExists,
  promiseFsMethods,
  syncPath,
  syncPaths,
  type NormalizedStorageRuntime,
} from "./runtime";
import { hasCode } from "@intx/types/has-code";
import { REF_WRITE_PREFIX } from "./commit-helpers";
import { forEachConcurrently } from "./concurrently";
import {
  createLooseObjectWriter,
  stagingRootOf,
  type LooseObjectWriter,
} from "./loose-objects";
import { packedObjectLookup, trailerMatches } from "./pack-index";
import { forgetSyncRecord, syncObjectsAndRefs } from "./sync-record";

const SAFE_PATH_SEGMENT = /^[a-zA-Z0-9_-]+$/;

// How many objects a publish reads and writes at once.
const UNPACK_CONCURRENCY = 16;

/**
 * A pack that brings at least this many objects the repository does not
 * hold is published as a pack while the repository holds fewer than
 * `PACK_COUNT_LIMIT` packs. A synced file per object pays off for the many
 * small packs of a run's pushes, not for one large push; git's
 * receive-pack keeps a pack at its `transfer.unpackLimit`, also 100.
 */
export const UNPACK_LIMIT = 100;

/**
 * A large pack stays a pack only while the repository holds fewer packs
 * than this. Nothing repacks, and a read of an object in a pack searches
 * every pack, so past this a large pack is unpacked too.
 */
export const PACK_COUNT_LIMIT = 8;

// Git's loose object format: the deflated "<type> <size>\0" header and
// content.
async function looseObjectBytes(
  type: string,
  content: Uint8Array,
): Promise<Uint8Array> {
  const header = new TextEncoder().encode(
    `${type} ${String(content.byteLength)}\0`,
  );
  const wrapped = new Uint8Array(header.byteLength + content.byteLength);
  wrapped.set(header);
  wrapped.set(content, header.byteLength);
  const stream = new Blob([wrapped])
    .stream()
    .pipeThrough(new CompressionStream("deflate"));
  return new Uint8Array(await new Response(stream).arrayBuffer());
}

/**
 * The Hub failed to read an object it holds while it indexed a received
 * pack, so the failure is the Hub's, not the pack's. `cause` is the
 * filesystem error.
 */
export class PackReadFaultError extends Error {
  constructor(options: ErrorOptions) {
    super(
      "pack_read_fault: the Hub failed to read an object it holds",
      options,
    );
    this.name = "PackReadFaultError";
  }
}

/**
 * A received pack that cannot be read. `status` is what git's
 * receive-pack reports as `unpack <status>` for the same bytes.
 */
export class UnreadablePackError extends Error {
  readonly status: string;

  constructor(status: string, options?: ErrorOptions) {
    super(`unreadable_pack: ${status}`, options);
    this.name = "UnreadablePackError";
    this.status = status;
  }
}

const PACK_SIGNATURE = 0x5041434b;
const PACK_HEADER_BYTES = 12;
const PACK_TRAILER_BYTES = 20;

/**
 * What git's receive-pack reports for a pack whose header it cannot read,
 * or null for a header it reads: the signature `PACK`, then version 2 or
 * 3, then the object count, each a 4-byte big-endian word.
 */
export function packHeaderStatus(pack: Uint8Array): string | null {
  if (pack.byteLength < PACK_HEADER_BYTES) {
    return "eof before pack header was fully read";
  }
  const header = new DataView(pack.buffer, pack.byteOffset, PACK_HEADER_BYTES);
  if (header.getUint32(0) !== PACK_SIGNATURE) {
    return "protocol error (pack signature mismatch detected)";
  }
  const version = header.getUint32(4);
  if (version !== 2 && version !== 3) {
    return "protocol error (pack version unsupported)";
  }
  return null;
}

// The object count of a pack whose header `packHeaderStatus` reads.
function packObjectCount(pack: Uint8Array): number {
  return new DataView(
    pack.buffer,
    pack.byteOffset,
    PACK_HEADER_BYTES,
  ).getUint32(8);
}

// What git's receive-pack reports for a pack whose header it reads but
// whose objects it cannot: it unpacks a pack of fewer than `UNPACK_LIMIT`
// objects with unpack-objects, and indexes a larger one with index-pack.
function unreadableObjectsStatus(pack: Uint8Array): string {
  return packObjectCount(pack) < UNPACK_LIMIT
    ? "unpack-objects abnormal exit"
    : "index-pack abnormal exit";
}

// The bytes isomorphic-git indexes for a pack whose header
// `packHeaderStatus` reads, once its trailing SHA-1 matches, as git's
// unpackers require. isomorphic-git does not check the trailer, and reads
// only version 2. Version 3 differs from version 2 only in the version
// word, so a version 3 pack is indexed as version 2 with its trailer made
// again. git ignores bytes after a pack's trailer; this takes the last 20
// bytes as the trailer, so such bytes fail the check. git refuses bytes
// between the last object and a trailer that covers them; isomorphic-git
// reads only the objects the header counts, so such bytes pass.
async function indexablePack(pack: Uint8Array): Promise<Uint8Array> {
  if (
    pack.byteLength < PACK_HEADER_BYTES + PACK_TRAILER_BYTES ||
    !(await trailerMatches(pack))
  ) {
    throw new UnreadablePackError(unreadableObjectsStatus(pack));
  }
  const header = new DataView(pack.buffer, pack.byteOffset, PACK_HEADER_BYTES);
  if (header.getUint32(4) === 2) return pack;
  const version2 = pack.slice();
  new DataView(version2.buffer).setUint32(4, 2);
  const body = version2.subarray(0, version2.byteLength - PACK_TRAILER_BYTES);
  version2.set(
    new Uint8Array(await crypto.subtle.digest("SHA-1", body)),
    body.byteLength,
  );
  return version2;
}

// The codes isomorphic-git takes as a path that is not there.
function isAbsentPath(cause: unknown): boolean {
  return (
    hasCode(cause) &&
    (cause.code === "ENOENT" ||
      cause.code === "ENOTDIR" ||
      cause.code === "EISDIR" ||
      cause.code.includes("ENS"))
  );
}

// A view of `fs` for isomorphic-git's indexPack that keeps the first read
// failure other than an absent path. indexPack leaves out a delta whose
// base it fails to read, whatever the failure, so without this view a
// disk fault on a base the repository holds looks like an absent base.
function recordReadFaults(fs: FsClient): {
  readonly fs: FsClient;
  readonly fault: () => { readonly cause: unknown } | undefined;
} {
  const methods = promiseFsMethods(fs);
  let fault: { readonly cause: unknown } | undefined;
  const recorded =
    (read: (...args: unknown[]) => Promise<unknown>) =>
    async (...args: unknown[]) => {
      try {
        return await read(...args);
      } catch (cause) {
        // isomorphic-git calls readFile with no path to learn whether
        // `fs` returns promises; that probe is not a read.
        if (
          fault === undefined &&
          typeof args[0] === "string" &&
          !isAbsentPath(cause)
        ) {
          fault = { cause };
        }
        throw cause;
      }
    };
  return {
    fs: {
      promises: {
        ...methods,
        readFile: recorded(methods.readFile),
        readdir: recorded(methods.readdir),
        stat: recorded(methods.stat),
        lstat: recorded(methods.lstat),
        readlink: recorded(methods.readlink),
      },
    },
    fault: () => fault,
  };
}

/**
 * A received pack written and indexed outside `objects/pack/`, which
 * readers that use the repo's own filesystem do not find. `fs` is an
 * isomorphic-git client that also finds the staged objects, so a caller
 * can validate the pack before any other reader can see it. `publish`
 * makes the objects visible to every reader, as `stagePack` describes;
 * `discard` removes the pack. `publish` reads the objects through `cache`
 * when it gets one, so a cache that loaded the pack through `fs` serves
 * them.
 *
 * `fs` shows the staged `.idx` and `.pack` in `objects/pack/`, searched
 * before the repository's own packs, until `publish` returns or `discard`
 * runs, then passes every call through.
 *
 * `discard` is safe at any time. Once `publish` has started, `discard`
 * does nothing, so a caller can discard on every path without a check.
 * `publish` runs only on a pack that is not discarded, and a `publish`
 * after one that finished does nothing, so a caller can publish ahead of
 * a later step that publishes too. `durable` names the objects already
 * in place that the caller knows are on disk, which `publish` keeps
 * without syncing them; without it, `publish` syncs every one it keeps.
 */
export type StagedPack = {
  readonly oids: readonly string[];
  readonly fs: FsClient;
  publish(durable?: (oid: string) => boolean, cache?: object): Promise<void>;
  discard(): Promise<void>;
};

/**
 * Stage a packfile for one receive and return its handle.
 *
 * The pack is written and indexed in `objects/pack-staging/<transferId>/`,
 * which no reader scans. A pack that cannot be read rejects with an
 * `UnreadablePackError`. Each receive of a repository needs a `transferId`
 * no earlier receive used, since a large pack is published under it.
 *
 * `publish` writes each object loose by default, so a read costs the same
 * however many pushes a repository has taken. Each is written to the
 * staging directory, synced, and renamed into `objects/<xx>/`, then the
 * directories it touched are synced. An object already loose is kept and
 * its file synced unless `durable` names it.
 *
 * A pack of `UNPACK_LIMIT` objects or more also keeps an object one of the
 * repository's packs holds, syncing that pack unless `durable` names the
 * object; a smaller one writes it loose again, which costs less than
 * reading every index. A damaged index fails the publish, as it fails
 * isomorphic-git's reads, so the caller moves such packs away first with
 * `repairDamagedPacks`. When `UNPACK_LIMIT` or more of its objects are new
 * and the repository holds fewer than `PACK_COUNT_LIMIT` packs, the pack is
 * moved into `objects/pack/` instead, synced, with its index last, since a
 * reader finds a pack by its index.
 *
 * A throw before a moved pack's index lands takes the pack back out; a
 * throw after it leaves the pair in place. A throw or a crash can leave
 * objects no ref names in unsynced directories, which a retried receive
 * keeps and syncs, and a crash a pack without its index, which no read
 * uses. The staging directory goes on a throw, on `discard` and after
 * `publish`; one a crash left stays until `removeStagedPacks`.
 *
 * The caller serializes receives on `dir` (e.g. `withRepoLock` in
 * `packages/hub-sessions/src/repo-store/store.ts`).
 */
export async function stagePack(
  runtime: NormalizedStorageRuntime,
  dir: string,
  pack: Uint8Array,
  transferId: string,
): Promise<StagedPack> {
  if (!SAFE_PATH_SEGMENT.test(transferId)) {
    throw new Error(
      `transferId contains unsafe characters: ${JSON.stringify(transferId)}`,
    );
  }

  const headerStatus = packHeaderStatus(pack);
  if (headerStatus !== null) throw new UnreadablePackError(headerStatus);
  const indexable = await indexablePack(pack);

  const objectsDir = runtime.path.join(dir, ".git", "objects");
  const packDir = runtime.path.join(objectsDir, "pack");
  const stagingRoot = stagingRootOf(runtime, dir);
  const stagingDir = runtime.path.join(stagingRoot, transferId);

  const stagingPackPath = runtime.path.join(stagingDir, "pack.pack");
  const stagingIdxPath = stagingPackPath.replace(/\.pack$/, ".idx");
  const packName = `pack-recv-${transferId}.pack`;
  const idxName = `pack-recv-${transferId}.idx`;

  await runtime.fs.mkdir(packDir, { recursive: true });
  await runtime.fs.mkdir(stagingRoot, { recursive: true });
  if (
    (await pathExists(runtime, runtime.path.join(packDir, packName))) ||
    (await pathExists(runtime, runtime.path.join(packDir, idxName)))
  ) {
    throw new Error(
      `transferId "${transferId}" already published in ${dir}; callers must guarantee transferId uniqueness across all receives of a repository`,
    );
  }
  try {
    await runtime.fs.mkdir(stagingDir);
  } catch (cause) {
    if (hasCode(cause) && cause.code === "EEXIST") {
      throw new Error(
        `transferId "${transferId}" already in progress in ${dir}; callers must guarantee transferId uniqueness across all receives of a repository`,
        { cause },
      );
    }
    throw cause;
  }
  // iso-git's indexPack takes a repo-root-relative filepath; derive it
  // from the absolute path rather than rebuilding the segment list so
  // the two stay coupled.
  const stagingFilepath = runtime.path.relative(dir, stagingPackPath);

  const indexReads = recordReadFaults(runtime.fs.git);
  let oids: string[];
  try {
    await runtime.fs.writeFile(stagingPackPath, indexable);
    const result = await git.indexPack({
      fs: indexReads.fs,
      dir,
      filepath: stagingFilepath,
    });
    // isomorphic-git indexes what it reads of a truncated pack, and leaves
    // out a delta whose base it cannot read, where git's unpackers fail.
    // When no read failed, the base is absent from both the pack and the
    // repository, and the pack is at fault. A read fault is the Hub's.
    // isomorphic-git also leaves out a delta whose base comes later in the
    // pack, which git resolves; git clients put a base first.
    if (result.oids.length !== packObjectCount(pack)) {
      const fault = indexReads.fault();
      if (fault !== undefined) {
        throw new PackReadFaultError({ cause: fault.cause });
      }
      throw new UnreadablePackError(unreadableObjectsStatus(pack));
    }
    oids = result.oids;
  } catch (err) {
    // The rm is wrapped so a secondary cleanup failure does not mask the
    // original error.
    await runtime.fs
      .remove(stagingDir, { recursive: true, force: true })
      .catch(() => undefined);
    // isomorphic-git raises an InternalError for bytes it cannot parse or
    // inflate. A filesystem read failure is a PackReadFaultError, also
    // when isomorphic-git raises an InternalError after it.
    const fault = indexReads.fault();
    if (fault !== undefined) {
      throw new PackReadFaultError({ cause: fault.cause });
    }
    if (err instanceof Errors.InternalError) {
      throw new UnreadablePackError(unreadableObjectsStatus(pack), {
        cause: err,
      });
    }
    throw err;
  }

  let state: "staged" | "publishing" | "published" | "discarded" = "staged";
  const showsStaged = () => state === "staged" || state === "publishing";

  // isomorphic-git joins the gitdir and `objects/pack` for its listing
  // but concatenates them for its reads, and the gitdir can be
  // relative, so paths compare after `resolve`.
  const resolvedPackDir = runtime.path.resolve(packDir);
  // isomorphic-git searches packs in name order, and a repository an older
  // Hub wrote can hold many, so `fs` lists the staged pack under a name
  // that sorts first: a read of an object the pack brings then searches no
  // other pack.
  const viewIdxName = `!staged-${transferId}.idx`;
  const viewPackName = `!staged-${transferId}.pack`;
  const stagedPathOf = new Map([
    [
      runtime.path.resolve(runtime.path.join(packDir, viewIdxName)),
      stagingIdxPath,
    ],
    [
      runtime.path.resolve(runtime.path.join(packDir, viewPackName)),
      stagingPackPath,
    ],
  ]);
  const base = promiseFsMethods(runtime.fs.git);
  const isPackDir = (filepath: unknown): boolean =>
    typeof filepath === "string" &&
    runtime.path.resolve(filepath) === resolvedPackDir;
  const viewReaddir = async (...args: unknown[]) => {
    const entries = await base.readdir(...args);
    if (!showsStaged() || !isPackDir(args[0]) || !Array.isArray(entries)) {
      return entries;
    }
    return [...entries, viewIdxName, viewPackName];
  };
  const viewReadFile = async (...args: unknown[]) => {
    const [filepath, ...rest] = args;
    if (!showsStaged() || typeof filepath !== "string") {
      return base.readFile(...args);
    }
    const stagedPath = stagedPathOf.get(runtime.path.resolve(filepath));
    return stagedPath === undefined
      ? base.readFile(...args)
      : base.readFile(stagedPath, ...rest);
  };
  // isomorphic-git binds `promises` only when it is an enumerable own
  // property; otherwise it binds the client as a callback filesystem.
  const viewFs: FsClient = {
    promises: { ...base, readdir: viewReaddir, readFile: viewReadFile },
  };

  const loosePathOf = (oid: string) =>
    runtime.path.join(objectsDir, oid.slice(0, 2), oid.slice(2));

  // The pack's objects the repository holds loose, the ones it holds
  // neither loose nor in a pack `packHolding` names, and the indexes of the
  // packs that hold the rest and an object `durable` does not name. The
  // caller serializes receives on `dir`, so no object or pack lands while
  // the publish runs.
  async function placeObjects(
    packHolding: (oid: string) => string | undefined,
    durable: (oid: string) => boolean,
  ): Promise<{ loose: string[]; fresh: string[]; holdingIndexes: string[] }> {
    const loose: string[] = [];
    const fresh: string[] = [];
    const holdingIndexes = new Set<string>();
    await forEachConcurrently(oids, UNPACK_CONCURRENCY, async (oid) => {
      if (await pathExists(runtime, loosePathOf(oid))) {
        loose.push(oid);
        return;
      }
      const index = packHolding(oid);
      if (index === undefined) fresh.push(oid);
      else if (!durable(oid)) holdingIndexes.add(index);
    });
    return { loose, fresh, holdingIndexes: [...holdingIndexes] };
  }

  async function writeLooseObjects(
    cache: object,
    packNames: readonly string[],
    writer: LooseObjectWriter,
    fresh: readonly string[],
  ): Promise<void> {
    // isomorphic-git lists `objects/pack/` for every object it reads. The
    // caller serializes receives on `dir`, so no pack lands or goes while
    // this publish runs, and the publish's one listing serves every read,
    // with the staged pack as the view shows it.
    const packListing = Promise.resolve([
      ...packNames,
      viewIdxName,
      viewPackName,
    ]);
    const publishFs: FsClient = {
      promises: {
        ...base,
        readFile: viewReadFile,
        readdir: (...args: unknown[]) =>
          isPackDir(args[0]) ? packListing : viewReaddir(...args),
      },
    };
    await forEachConcurrently(fresh, UNPACK_CONCURRENCY, async (oid) => {
      const object = await git.readObject({
        fs: publishFs,
        dir,
        oid,
        cache,
        format: "content",
      });
      if (!(object.object instanceof Uint8Array)) {
        throw new Error(`object ${oid} did not read as bytes`);
      }
      await writer.write(
        oid,
        await looseObjectBytes(object.type, object.object),
      );
    });
    await writer.finish();
  }

  async function movePack(): Promise<void> {
    const packPath = runtime.path.join(packDir, packName);
    const idxPath = runtime.path.join(packDir, idxName);
    await syncPath(runtime, stagingPackPath);
    await syncPath(runtime, stagingIdxPath);
    await runtime.fs.rename(stagingPackPath, packPath);
    try {
      await syncPath(runtime, packDir);
      await runtime.fs.rename(stagingIdxPath, idxPath);
    } catch (cause) {
      // No reader finds a pack without its index, so a publish that fails
      // before the index lands takes the pack back out.
      await runtime.fs.remove(packPath, { force: true }).catch(() => undefined);
      throw cause;
    }
    // Readers can list the pack from here on, so a failed sync leaves the
    // pair in place; the publish forgets the sync record, so the next
    // `syncObjectsAndRefs` here syncs it. Naming `objects/pack/` makes this
    // one sync it and flush, even when the record has nothing else unsynced.
    await syncObjectsAndRefs(runtime, dir, [packDir]);
  }

  return {
    oids,
    fs: viewFs,
    async publish(durable = () => false, cache = {}) {
      if (state === "published") return;
      if (state !== "staged") {
        throw new Error(
          `staged pack "${transferId}" in ${dir} cannot be published: it is ${state}`,
        );
      }
      state = "publishing";
      try {
        const packNames = await runtime.fs.readdir(packDir);
        const large = oids.length >= UNPACK_LIMIT;
        const movable =
          large &&
          packNames.filter((name) => name.endsWith(".idx")).length <
            PACK_COUNT_LIMIT;
        const { loose, fresh, holdingIndexes } = await placeObjects(
          large
            ? await packedObjectLookup(runtime, packDir, packNames)
            : () => undefined,
          durable,
        );
        // Reads find an object the repository holds already where it is,
        // a loose copy before any pack, and a store that did not sync may
        // have left it unsynced. So it is synced whatever this publish does
        // with the pack.
        await syncPaths(
          runtime,
          holdingIndexes.flatMap((index) => {
            const indexPath = runtime.path.join(packDir, index);
            return [indexPath, indexPath.replace(/\.idx$/, ".pack")];
          }),
        );
        const writer = createLooseObjectWriter(
          runtime,
          dir,
          stagingDir,
          "object-",
        );
        for (const oid of loose) if (!durable(oid)) writer.keep(oid);
        if (movable && fresh.length >= UNPACK_LIMIT) {
          await writer.finish();
          await movePack();
        } else {
          await writeLooseObjects(cache, packNames, writer, fresh);
        }
      } catch (err) {
        forgetSyncRecord(runtime, dir);
        state = "discarded";
        await runtime.fs
          .remove(stagingDir, { recursive: true, force: true })
          .catch(() => undefined);
        throw err;
      }
      state = "published";
      // Every object is in place, so a failed cleanup only leaks disk
      // until `removeStagedPacks` runs.
      await runtime.fs
        .remove(stagingDir, { recursive: true, force: true })
        .catch(() => undefined);
    },
    async discard() {
      if (state !== "staged") return;
      // Set first, so the view stops showing a pack whose files the
      // removal below can leave half gone.
      state = "discarded";
      await runtime.fs.remove(stagingDir, { recursive: true, force: true });
    },
  };
}

/**
 * Remove every staged pack under `dir`, and the temporary files of any
 * unfinished durable object or ref write. Each lives only as long as the
 * receive or write that made it, so the caller must know that none is
 * live for `dir`, for example on the first receive or write of `dir`
 * after a process start, when the process is the repository's only
 * writer.
 */
export async function removeStagedPacks(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<void> {
  await runtime.fs.remove(stagingRootOf(runtime, dir), {
    recursive: true,
    force: true,
  });
  const gitdir = runtime.path.join(dir, ".git");
  const names = await runtime.fs.readdir(gitdir).catch((cause: unknown) => {
    if (hasCode(cause) && cause.code === "ENOENT") return [];
    throw cause;
  });
  for (const name of names) {
    if (name.startsWith(REF_WRITE_PREFIX)) {
      await runtime.fs.remove(runtime.path.join(gitdir, name), { force: true });
    }
  }
}

/**
 * Remove each pack index under `dir` whose pack is gone, and return the
 * paths removed. A publish syncs a pack's rename before it renames the
 * index, so such an index comes from a lost file, or from a pack rename a
 * crash lost before anything synced it. A read of an object that such an
 * index names fails as an internal error instead of finding no object, so
 * a caller removes the index before it reads the repository. The objects
 * it names went with the pack.
 */
export async function removeOrphanPackIndexes(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<string[]> {
  const packDir = runtime.path.join(dir, ".git", "objects", "pack");
  let files: string[];
  try {
    files = await runtime.fs.readdir(packDir);
  } catch (cause) {
    if (hasCode(cause) && cause.code === "ENOENT") return [];
    throw cause;
  }
  const listed = new Set(files);
  const removed: string[] = [];
  for (const file of files) {
    if (!file.endsWith(".idx")) continue;
    if (listed.has(`${file.slice(0, -".idx".length)}.pack`)) continue;
    const filepath = runtime.path.join(packDir, file);
    await runtime.fs.remove(filepath, { force: true });
    removed.push(filepath);
  }
  return removed;
}
