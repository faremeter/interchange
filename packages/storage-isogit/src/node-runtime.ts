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

/** Write a file and fsync it through the handle that wrote it. */
export async function writeFileSynced(
  path: string,
  data: string | Uint8Array,
  options: { mode: number },
): Promise<void> {
  const handle = await fs.promises.open(path, "w", options.mode);
  try {
    await handle.writeFile(data);
    await handle.sync();
  } finally {
    await handle.close();
  }
}

const nodeRuntime: StorageRuntime = {
  fs,
  path,
  rename: (oldPath, newPath) => fs.promises.rename(oldPath, newPath),
  removeTree: (target, { force }) =>
    fs.promises.rm(target, { recursive: true, force }),
  sync: syncPathDurable,
  writeFileDurable: writeFileSynced,
};

/**
 * The runtime of the Node filesystem. Every call returns the same one, so
 * every store over the Node filesystem shares what the storage layer
 * records about it, such as which paths it has synced.
 */
export function createNodeStorageRuntime(): StorageRuntime {
  return nodeRuntime;
}
