import fs from "node:fs";
import path from "node:path";

import type { StorageRuntime } from "./runtime";

/**
 * Make a file's contents or a directory's entries durable, propagating
 * unsupported or failed syncs.
 */
export async function syncPathDurable(path: string): Promise<void> {
  const handle = await fs.promises.open(path, "r");
  try {
    await handle.sync();
  } finally {
    await handle.close();
  }
}

const nodeRuntime: StorageRuntime = {
  fs,
  path,
  rename: (oldPath, newPath) => fs.promises.rename(oldPath, newPath),
  sync: syncPathDurable,
};

/**
 * The runtime of the Node filesystem. Every call returns the same one, so
 * every store over the Node filesystem shares what the storage layer
 * records about it, such as which paths it has synced.
 */
export function createNodeStorageRuntime(): StorageRuntime {
  return nodeRuntime;
}
