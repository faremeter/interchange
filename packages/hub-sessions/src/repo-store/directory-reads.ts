import {
  createIsogitStorage,
  readOnlyFsClient,
  type StorageRuntime,
} from "@intx/storage-isogit";

import type { RepoDirectoryReads } from "./types";

/** Read-only access to repository directories kept in `runtime`. */
export function createRepoDirectoryReads(
  runtime: StorageRuntime,
): RepoDirectoryReads {
  const storage = createIsogitStorage(runtime);
  const { fs, path } = storage.normalizedRuntime;
  return {
    path,
    gitFs: readOnlyFsClient(runtime.fs),
    readFile: (filepath) => fs.readFile(filepath),
    readTextFile: (filepath) => fs.readTextFile(filepath),
    readdir: (filepath) => fs.readdir(filepath),
    stat: (filepath) => fs.stat(filepath),
    collectReachableObjects: storage.collectReachableObjects,
    createNegotiatedPack: storage.createNegotiatedPack,
  };
}
