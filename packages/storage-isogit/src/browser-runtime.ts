import FS from "@isomorphic-git/lightning-fs";
import { Buffer as BrowserBuffer } from "buffer";

import { posixStoragePath } from "./posix-path";
import type { StorageRuntime } from "./runtime";

export type BrowserStorageRuntime = {
  runtime: StorageRuntime & { flush(): Promise<void> };
  fs: FS;
};

function ensureBuffer(): void {
  if (globalThis.Buffer === undefined) {
    globalThis.Buffer = BrowserBuffer;
  }
}

/**
 * Claim a fresh, single-owner IndexedDB filesystem for this page.
 *
 * Construction clears any prior contents for `name`. Create one instance per
 * name and pass it to every consumer; a second owner for the same name may
 * clear the first owner's active data.
 */
export function createBrowserStorageRuntime(
  name = "interchange",
): BrowserStorageRuntime {
  ensureBuffer();
  const fs = new FS(name, { wipe: true });
  return {
    runtime: {
      fs,
      path: posixStoragePath,
      rename: (oldPath, newPath) => fs.promises.rename(oldPath, newPath),
      flush: () => fs.promises.flush(),
    },
    fs,
  };
}
