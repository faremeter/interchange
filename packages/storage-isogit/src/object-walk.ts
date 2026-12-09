import { readCommitObject, readTreeEntries } from "./isogit-helpers";
import type { NormalizedStorageRuntime } from "./runtime";

/**
 * Collect all unique object OIDs reachable from a commit: the commit itself,
 * its tree, and all blobs and subtrees recursively.
 */
export async function collectReachableObjects(
  runtime: NormalizedStorageRuntime,
  dir: string,
  commitOid: string,
): Promise<string[]> {
  const seen = new Set<string>();
  await addReachableObjects(runtime, dir, commitOid, seen, {});
  return [...seen];
}

/**
 * Add every object reachable from `commitOid` to `seen`. A tree already in
 * `seen` is not walked again: an earlier walk into the same set added it
 * together with everything under it. `cache` is the isomorphic-git cache the
 * reads share, so a packed repo loads and verifies each pack once.
 */
export async function addReachableObjects(
  runtime: NormalizedStorageRuntime,
  dir: string,
  commitOid: string,
  seen: Set<string>,
  cache: object,
): Promise<void> {
  seen.add(commitOid);
  const commit = await readCommitObject(runtime, dir, commitOid, cache);
  if (seen.has(commit.tree)) return;
  seen.add(commit.tree);

  async function walkTree(treeOid: string): Promise<void> {
    const entries = await readTreeEntries(runtime, dir, treeOid, cache);
    for (const entry of entries) {
      if (seen.has(entry.oid)) continue;
      seen.add(entry.oid);
      if (entry.type === "tree") {
        await walkTree(entry.oid);
      }
    }
  }

  await walkTree(commit.tree);
}
