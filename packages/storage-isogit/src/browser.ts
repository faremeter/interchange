import { createIsogitStorage } from "./index";
import { createBrowserStorageRuntime } from "./browser-runtime";

export * from "./index";
export {
  createBrowserStorageRuntime,
  type BrowserStorageRuntime,
} from "./browser-runtime";

/**
 * Claim a fresh, single-owner LightningFS IndexedDB storage API.
 *
 * Construction clears prior contents for `name`. Create this once per name
 * and pass the returned API to every consumer in the page or worker.
 */
export function createBrowserIsogitStorage(name = "interchange") {
  const { runtime, fs } = createBrowserStorageRuntime(name);
  return {
    ...createIsogitStorage(runtime),
    runtime,
    fs,
  };
}
