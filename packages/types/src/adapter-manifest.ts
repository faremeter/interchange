import { type } from "arktype";

import { ModelProviderPlugin } from "./catalog";
import { sha256Hex } from "./hex";

// Describes one custom adapter: the provider identifier it serves, the module
// specifier to import, and the named export within that module to use as its
// factory. Specifiers are operator-config-only and resolve to arbitrary code
// via `import()`, so they must originate solely from trusted operator
// configuration, never from tenant or deploy data. The shape is validated at
// every deserialization boundary; the value is trusted operator input.
export const AdapterManifestEntry = type({
  provider: ModelProviderPlugin,
  specifier: "string",
  export: "string",
});
export type AdapterManifestEntry = typeof AdapterManifestEntry.infer;

export const AdapterManifest = AdapterManifestEntry.array();
export type AdapterManifest = typeof AdapterManifest.infer;

// Parses the raw `SIDECAR_ADAPTER_MANIFEST` environment value. Absent or
// whitespace-only yields `undefined`; the caller decides what an omitted
// declaration means at its own boundary. A present value must be a JSON
// array of manifest entries, and anything else throws naming the variable
// so a typo fails the boot rather than silently dropping adapters.
export function parseAdapterManifestEnv(
  raw: string | undefined,
): AdapterManifest | undefined {
  if (raw === undefined || raw.trim() === "") return undefined;
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    throw new Error("SIDECAR_ADAPTER_MANIFEST is not valid JSON", { cause });
  }
  const validated = AdapterManifest(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `SIDECAR_ADAPTER_MANIFEST failed validation: ${validated.summary}`,
    );
  }
  return validated;
}

/**
 * Identifies the adapter manifest a sidecar boots with, so the Hub can tell
 * whether a sidecar it already runs loaded the manifest a new placement needs.
 * The sidecar treats an absent manifest as an empty one, so both hash alike.
 * Entry order is kept because a later entry overrides an earlier one for the
 * same provider. Each entry is rebuilt with its keys in a fixed order, so the
 * key order of the parsed input does not change the digest.
 */
export async function adapterManifestDigest(
  manifest: AdapterManifest | undefined,
): Promise<string> {
  const entries = (manifest ?? []).map((entry) => ({
    provider: entry.provider,
    specifier: entry.specifier,
    export: entry.export,
  }));
  return sha256Hex(new TextEncoder().encode(JSON.stringify(entries)));
}
