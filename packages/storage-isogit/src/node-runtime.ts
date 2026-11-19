import fs from "node:fs";
import path from "node:path";

import { syncPathDurable } from "./node-durability";
import type { StorageRuntime } from "./runtime";

export function createNodeStorageRuntime(): StorageRuntime {
  return {
    fs,
    path,
    rename: (oldPath, newPath) => fs.promises.rename(oldPath, newPath),
    sync: syncPathDurable,
  };
}
