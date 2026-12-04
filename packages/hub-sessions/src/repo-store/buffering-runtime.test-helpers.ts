import fs from "node:fs";
import path from "node:path";

import type { StorageRuntime } from "@intx/storage-isogit";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const objects = `${path.sep}.git${path.sep}objects${path.sep}`;
const refs = `${path.sep}refs${path.sep}heads${path.sep}`;

export type Buffering = {
  log: string[];
  // Fails the next flush after a ref moved, once.
  failFlushAfterRef?: Error;
  // Fails each move of a ref into place.
  failRefMove?: Error;
  // Fails the next flush, once.
  failNextFlush?: Error;
};

// A runtime that, like the browser runtime, persists writes only on flush
// and has no sync. The log records object writes, ref moves and flushes.
export function bufferingRuntime(state: Buffering): StorageRuntime {
  const { sync: _sync, ...node } = createNodeStorageRuntime();
  let refMoved = false;
  return {
    ...node,
    fs: {
      promises: {
        ...fs.promises,
        writeFile: (
          file: string,
          data: Uint8Array | string,
          options?: { mode?: number },
        ) => {
          if (file.includes(objects)) state.log.push("object");
          return fs.promises.writeFile(file, data, options);
        },
      },
    },
    rename: async (from, to) => {
      if (to.includes(refs)) {
        if (state.failRefMove !== undefined) throw state.failRefMove;
        state.log.push("ref");
        refMoved = true;
      } else if (to.includes(objects)) {
        state.log.push("object");
      }
      await node.rename(from, to);
    },
    flush: () => {
      state.log.push("flush");
      const next = state.failNextFlush;
      if (next !== undefined) {
        delete state.failNextFlush;
        return Promise.reject(next);
      }
      const failure = refMoved ? state.failFlushAfterRef : undefined;
      refMoved = false;
      if (failure === undefined) return Promise.resolve();
      delete state.failFlushAfterRef;
      return Promise.reject(failure);
    },
  };
}
