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

export function createNodeStorageRuntime(): StorageRuntime {
  return {
    fs,
    path,
    rename: (oldPath, newPath) => fs.promises.rename(oldPath, newPath),
    sync: syncPathDurable,
  };
}
