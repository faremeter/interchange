// Removal of deployment state a Node sidecar keeps on the host disk.

import { chmod, lstat, readdir, rm } from "node:fs/promises";
import { join as pathJoin } from "node:path";

import { syncRemovedPathDurable } from "@intx/storage-isogit/node";

// A tool can leave a directory without write permission, and removing a tree
// that holds one fails every time. Children run as the sidecar's OS user, so
// the sidecar can make such a directory writable again.
export async function removeTree(dir: string): Promise<void> {
  try {
    await rm(dir, { recursive: true, force: true });
  } catch (err) {
    if (
      !(
        err instanceof Error &&
        "code" in err &&
        (err.code === "EACCES" || err.code === "EPERM")
      )
    ) {
      throw err;
    }
    if ((await lstat(dir)).isDirectory()) await makeDirectoriesWritable(dir);
    await rm(dir, { recursive: true, force: true });
  }
  await syncRemovedPathDurable(dir);
}

async function makeDirectoriesWritable(dir: string): Promise<void> {
  await chmod(dir, 0o700);
  for (const entry of await readdir(dir, { withFileTypes: true })) {
    if (entry.isDirectory()) {
      await makeDirectoriesWritable(pathJoin(dir, entry.name));
    }
  }
}
