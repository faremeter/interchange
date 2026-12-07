import { dirname, join, relative, resolve } from "@intx/types/posix-path";

import type { StoragePath } from "./runtime";

/**
 * Pure POSIX `StoragePath` over `/`-separated virtual paths. Suitable for
 * hosts without `node:path` (such as MemFS, browser IndexedDB, Durable
 * Objects, or Postgres-backed virtual filesystems).
 */
export const posixStoragePath: StoragePath = {
  dirname,
  join,
  relative,
  resolve,
};
