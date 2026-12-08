// Boundary readers for the sidecar's env-config inputs.
//
// Centralizing the readers here keeps env-validation rules in one
// place — `SIDECAR_CACHE_MAX_BYTES` must be a positive finite
// number, with a 10 GiB default — even though the sidecar only
// invokes the reader at one site today (the orchestrator boot in
// `apps/sidecar/src/index.ts`). The harness builder receives the
// resolved value through `DefaultHarnessBuilderConfig` rather than
// re-reading env, so the boundary stays at the boot edge.

import {
  type AdapterManifest,
  parseAdapterManifestEnv,
} from "@intx/types/adapter-manifest";
import { hexDecode } from "@intx/types/hex";
import { DEFAULT_SIDECAR_CAPACITY, SidecarCapacity } from "@intx/types/sidecar";
import { DEFAULT_MAX_REGISTRY_TARBALL_BYTES } from "@intx/tool-packaging";
import { type } from "arktype";

const DEFAULT_CACHE_MAX_BYTES = 10 * 1024 * 1024 * 1024;

export function parseDeploymentCapacity(
  active: string | undefined,
  retained: string | undefined,
): SidecarCapacity {
  const capacity = SidecarCapacity({
    maxActiveDeployments:
      active === undefined || active.trim() === ""
        ? DEFAULT_SIDECAR_CAPACITY.maxActiveDeployments
        : Number(active),
    maxRetainedDeployments:
      retained === undefined || retained.trim() === ""
        ? DEFAULT_SIDECAR_CAPACITY.maxRetainedDeployments
        : Number(retained),
  });
  if (capacity instanceof type.errors)
    throw new Error(
      `Invalid SIDECAR_MAX_ACTIVE_DEPLOYMENTS or SIDECAR_MAX_RETAINED_DEPLOYMENTS: ${capacity.summary}`,
    );
  return capacity;
}

// The operator key the sidecar seals its at-rest credential material under
// (inference-source apiKeys, and the tool credential material store). A
// SEPARATE key from the hub's `CREDENTIAL_ENCRYPTION_KEY`: the sidecar seals a
// local store on a host it does not control as tightly, so a sidecar
// disk-plus-key compromise must not also decrypt the hub's credential
// database, and the two keys rotate independently. Required at boot: a missing
// key fails loudly here rather than letting the sidecar run and persist secrets
// it cannot protect. 32 bytes, hex -- e.g. `openssl rand -hex 32`, the same
// shape as the hub's key.
export function readCredentialEncryptionKey(): Uint8Array {
  const raw = process.env["SIDECAR_CREDENTIAL_ENCRYPTION_KEY"];
  if (raw === undefined || raw.trim() === "") {
    throw new Error(
      "SIDECAR_CREDENTIAL_ENCRYPTION_KEY environment variable is required",
    );
  }
  return hexDecode(raw);
}

export function readCacheMaxBytes(): number {
  const raw = process.env["SIDECAR_CACHE_MAX_BYTES"];
  if (raw === undefined || raw.trim() === "") return DEFAULT_CACHE_MAX_BYTES;
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) {
    throw new Error(
      `SIDECAR_CACHE_MAX_BYTES must be a positive number; got ${raw}`,
    );
  }
  return n;
}

// The sidecar's HTTP-registry fetcher enforces this cap on every upstream
// registry tarball pull. Unset or blank, it is tool-packaging's default. An
// operator pointing the sidecar at a third-party registry whose curated
// tarballs run larger should raise the cap explicitly via
// `SIDECAR_REGISTRY_MAX_TARBALL_BYTES`.
export function readRegistryMaxTarballBytes(): number {
  const raw = process.env["SIDECAR_REGISTRY_MAX_TARBALL_BYTES"];
  if (raw === undefined || raw.trim() === "")
    return DEFAULT_MAX_REGISTRY_TARBALL_BYTES;
  const n = Number(raw);
  if (!Number.isFinite(n) || n <= 0) {
    throw new Error(
      `SIDECAR_REGISTRY_MAX_TARBALL_BYTES must be a positive number; got ${raw}`,
    );
  }
  return n;
}

// Hub-link reconnect backoff, in milliseconds. Absent or whitespace-only
// yields `undefined`, which leaves the delay to the hub link's
// `DEFAULT_RECONNECT_DELAY_MS`; the constant therefore lives at one site
// instead of being restated here. A present value must be a positive
// integer, and anything else throws, so a typo fails the boot rather than
// silently reverting to the link's default: `Number` rejects the whole
// string rather than reading a leading numeric prefix, so a unit suffix
// like "3000ms" throws instead of arriving as 3000, and `Number.isInteger`
// rejects a fractional value rather than truncating it.
//
// Production never sets this. The deploy-flow test harness sets a short
// value so reconnect-survival tests that do not assert the delay itself
// (they assert the reconnect's recovery semantics, not the backoff
// duration) do not burn 3s of wall clock per dropped link.
//
// Takes the raw string rather than reading `process.env` itself: the
// sidecar's only caller is its module-top-level boot, which cannot be
// imported without booting a sidecar, so the validation rule is reachable
// from a test only as a pure function of its input.
export function parseReconnectDelayMs(
  raw: string | undefined,
): number | undefined {
  if (raw === undefined || raw.trim() === "") return undefined;
  const n = Number(raw);
  if (!Number.isInteger(n) || n <= 0) {
    throw new Error(
      `SIDECAR_RECONNECT_DELAY_MS must be a positive integer (milliseconds), got ${raw}`,
    );
  }
  return n;
}

// Operator-configured custom inference adapter manifest. The value is
// TRUSTED operator input read only from this process's environment;
// `import(specifier)` is arbitrary code execution, so a specifier must
// never originate from deploy or tenant data — a deploy frame carries
// only a `provider` key, never a specifier. The shape is
// validated by the shared reader (and re-validated at the workflow-child
// spawn boundary as defense in depth), but the value itself is trusted.
//
// Unset or whitespace-only means "no custom adapters", a valid
// configuration — the sidecar then resolves only the statically-linked
// built-ins, and the empty manifest is what the workflow child receives.
// A present-but-malformed value fails loud at boot.
export function readAdapterManifest(): AdapterManifest {
  return parseAdapterManifestEnv(process.env["SIDECAR_ADAPTER_MANIFEST"]) ?? [];
}
