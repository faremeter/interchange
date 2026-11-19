import { hasCode } from "@intx/types/has-code";
import { hexEncode } from "@intx/types/hex";

import { isWholePackIndex, trailerMatches } from "./pack-index";
import { stagePack } from "./pack-receive";
import { syncPaths, type NormalizedStorageRuntime } from "./runtime";
import { syncObjectsAndRefs } from "./sync-record";

// Out of `objects/pack`, which is all isomorphic-git lists.
const DAMAGED_PACKS_DIR = "damaged-packs";

const PACK_MAGIC = [0x50, 0x41, 0x43, 0x4b];
// Magic, version and object count, then the objects and a SHA-1.
const MIN_PACK_BYTES = 12 + 20;

export type DamagedPackRepair = {
  /**
   * Packs received again from their own bytes, by their path in
   * `.git/damaged-packs`.
   */
  readonly recovered: readonly string[];
  /**
   * Packs left in `.git/damaged-packs`, and why. `earlier` marks one an
   * earlier run set aside.
   */
  readonly setAside: readonly {
    readonly path: string;
    readonly reason: string;
    readonly earlier: boolean;
  }[];
  /**
   * Damaged indexes removed from `objects/pack` whose pack is gone, and
   * with it every object they named.
   */
  readonly lostIndexes: readonly string[];
};

async function listOrEmpty(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<string[]> {
  try {
    return await runtime.fs.readdir(dir);
  } catch (cause) {
    if (hasCode(cause) && cause.code === "ENOENT") return [];
    throw cause;
  }
}

async function isWholePack(bytes: Uint8Array): Promise<boolean> {
  return (
    bytes.byteLength >= MIN_PACK_BYTES &&
    PACK_MAGIC.every((byte, i) => bytes[i] === byte) &&
    (await trailerMatches(bytes))
  );
}

// Move the pack of each damaged index to `damagedDir`, then remove the
// index, from which nothing can be recovered. Answers the names of the
// packs this run set aside and the paths of the indexes whose pack is gone.
async function setAsideDamagedPacks(
  runtime: NormalizedStorageRuntime,
  dir: string,
  damagedDir: string,
): Promise<{ setAside: Set<string>; lostIndexes: string[] }> {
  const gitdir = runtime.path.join(dir, ".git");
  const packDir = runtime.path.join(gitdir, "objects", "pack");
  const files = await listOrEmpty(runtime, packDir);
  const damagedIndexes: string[] = [];
  const setAside = new Set<string>();
  const lostIndexes: string[] = [];
  let earlierSetAside: string[] | undefined;
  for (const file of files) {
    if (!file.endsWith(".idx")) continue;
    const indexPath = runtime.path.join(packDir, file);
    if (await isWholePackIndex(await runtime.fs.readFile(indexPath))) continue;
    damagedIndexes.push(indexPath);
    const pack = `${file.slice(0, -".idx".length)}.pack`;
    if (files.includes(pack)) {
      await runtime.fs.mkdir(damagedDir, { recursive: true });
      await runtime.fs.rename(
        runtime.path.join(packDir, pack),
        runtime.path.join(damagedDir, pack),
      );
      setAside.add(pack);
      continue;
    }
    // A crash between the move and the removal below leaves the pack set
    // aside and its index here.
    earlierSetAside ??= await listOrEmpty(runtime, damagedDir);
    if (earlierSetAside.includes(pack)) setAside.add(pack);
    else lostIndexes.push(indexPath);
  }
  if (damagedIndexes.length === 0) return { setAside, lostIndexes };
  // Each pack's move is durable before its index goes, so no crash leaves a
  // pack without an index in `objects/pack`, where no run looks for it.
  if (setAside.size > 0) {
    await syncPaths(runtime, [damagedDir, gitdir]);
    await syncObjectsAndRefs(runtime, dir, [packDir]);
  }
  for (const indexPath of damagedIndexes) {
    await runtime.fs.remove(indexPath, { force: true });
  }
  await syncObjectsAndRefs(runtime, dir, [packDir]);
  return { setAside, lostIndexes };
}

// Why the pack at `packPath` stays set aside, or undefined once its
// objects are received again.
async function receiveAgain(
  runtime: NormalizedStorageRuntime,
  dir: string,
  packPath: string,
): Promise<string | undefined> {
  const bytes = await runtime.fs.readFile(packPath);
  if (!(await isWholePack(bytes))) {
    return "the pack is torn too, as its trailing checksum does not match";
  }
  const transferId = `repair-${hexEncode(crypto.getRandomValues(new Uint8Array(8)))}`;
  try {
    await (await stagePack(runtime, dir, bytes, transferId)).publish();
  } catch (cause) {
    return `receiving it again failed: ${cause instanceof Error ? cause.message : String(cause)}`;
  }
  return undefined;
}

/**
 * Move each pack whose index is damaged from `objects/pack` to
 * `.git/damaged-packs` and remove the index, then receive again, under a
 * new name, each pack there whose own trailing checksum matches, and
 * remove it. isomorphic-git reads every index in `objects/pack` and throws
 * at a damaged one, so a read of any object that no index before it names
 * fails. A store that renamed an index it never synced, as older ones did,
 * can leave one torn by a crash. A pack that is torn too, or fails to
 * receive, stays set aside, and the objects only it held count as missing
 * until a sender resends them.
 *
 * The caller serializes it with the repository's receives and writes. A
 * read of the repository before it runs can still fail at a damaged index.
 */
export async function repairDamagedPacks(
  runtime: NormalizedStorageRuntime,
  dir: string,
): Promise<DamagedPackRepair> {
  const damagedDir = runtime.path.join(dir, ".git", DAMAGED_PACKS_DIR);
  const now = await setAsideDamagedPacks(runtime, dir, damagedDir);
  const recovered: string[] = [];
  const setAside: { path: string; reason: string; earlier: boolean }[] = [];
  // A pack an earlier run set aside is tried again: a crash can have cut
  // its first try short, and a receive that failed can pass now.
  for (const file of (await listOrEmpty(runtime, damagedDir)).sort()) {
    if (!file.endsWith(".pack")) continue;
    const packPath = runtime.path.join(damagedDir, file);
    const reason = await receiveAgain(runtime, dir, packPath);
    if (reason === undefined) {
      await runtime.fs.remove(packPath, { force: true });
      recovered.push(packPath);
    } else {
      setAside.push({
        path: packPath,
        reason,
        earlier: !now.setAside.has(file),
      });
    }
  }
  return { recovered, setAside, lostIndexes: now.lostIndexes };
}
