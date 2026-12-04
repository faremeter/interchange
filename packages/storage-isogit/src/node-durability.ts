import { createNodeStorageRuntime } from "./node-runtime";
import { normalizeRuntime } from "./runtime";

export { syncPathDurable, writeFileSynced } from "./node-runtime";

const runtime = normalizeRuntime(createNodeStorageRuntime());

/** `NormalizedStorageRuntime.syncRemovedPath` on the Node filesystem. */
export function syncRemovedPathDurable(path: string): Promise<void> {
  return runtime.syncRemovedPath(path);
}
