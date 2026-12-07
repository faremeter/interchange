// @intx/storage-isogit/testing -- runtimes for tests, not for hosts.

import fs from "node:fs";
import path from "node:path";

import { posixStoragePath } from "./posix-path";
import { syncPathDurable, writeFileSynced } from "./node-runtime";
import type { StorageRuntime } from "./runtime";

/**
 * A runtime whose paths name places below `root` on the host disk, so its
 * paths are not host paths. A consumer that reaches past the runtime to the
 * host filesystem with one of its paths misses the repository it holds. It
 * maps paths rather than confining them: a symlink under `root` resolves by
 * the host's rules.
 */
export function createRootedStorageRuntime(root: string): StorageRuntime {
  // Its paths resolve against `/`, which stops `..` from climbing out of
  // `root`.
  const real = (virtual: string) =>
    path.join(root, posixStoragePath.resolve(virtual));
  const p = fs.promises;
  // isomorphic-git probes `readFile()` with no arguments and expects a
  // promise back, so each operation must reject rather than throw.
  return {
    fs: {
      promises: {
        readFile: async (file: string, options?: { encoding?: "utf8" }) =>
          p.readFile(real(file), options),
        writeFile: async (
          file: string,
          data: Uint8Array | string,
          options?: { mode?: number },
        ) => p.writeFile(real(file), data, options),
        unlink: async (file: string) => p.unlink(real(file)),
        readdir: async (dir: string) => p.readdir(real(dir)),
        mkdir: async (dir: string, options?: { recursive?: boolean }) =>
          p.mkdir(real(dir), options),
        rmdir: async (dir: string) => p.rmdir(real(dir)),
        stat: async (file: string) => p.stat(real(file)),
        lstat: async (file: string) => p.lstat(real(file)),
        readlink: async (file: string) => p.readlink(real(file)),
        symlink: async (target: string, file: string) =>
          p.symlink(target, real(file)),
      },
    },
    path: posixStoragePath,
    rename: (from, to) => p.rename(real(from), real(to)),
    sync: (target) => syncPathDurable(real(target)),
    writeFileDurable: (file, data, options) =>
      writeFileSynced(real(file), data, options),
  };
}
