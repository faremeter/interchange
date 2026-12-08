// @intx/tool-packaging — the single API boundary the rest of the tree
// uses to flow tool packages through the system.
//
// Owns the npm-team dependencies (`semver`, `tar`, `ssri`) that remain on the
// materialization side; `@intx/tool-packaging/resolve` uses only `semver`. No
// other package in this monorepo imports those directly; consumers reach for
// `@intx/tool-packaging`'s clean surface instead. If the underlying npm tooling
// ever needs to be swapped or vendored, this package is the only boundary that
// has to change.
//
// Two surface areas:
//
//   - Hub-side (deploy assembly), also at `@intx/tool-packaging/resolve` so
//     the Hub does not load the materializers that write to a local disk:
//       createClosureResolver({ source })
//         → resolveClosure(pins) → ToolPackageManifest
//
//   - Sidecar-side (deploy apply):
//       createTarballCache({ rootDir, maxBytes }) — content-addressable
//       store keyed by SRI integrity.
//       materializeClosure({ manifest, cache, fetchTarball, … }) — fetches,
//       extracts, and lays out a closure without importing any of it.
//       createTarballFetcher({ … }) — the production fetcher it takes.
//       DEFAULT_MAX_REGISTRY_TARBALL_BYTES — the default per-tarball cap
//       on a registry fetch, for the host to apply at its config edge.
//       parseToolRegistries(raw) and hostPlatform(os, cpu) are the
//       registry-map and host-platform boundary that apply consumes.
//       applyFrozenWorkflowClosure({ …, host }) — lays out a frozen
//       workflow closure for the workflow child to evaluate, importing
//       none of it.
//       createWorkflowClosureMaterializer({ …, host, materializeAssets })
//       — lays out a probe frame's frozen closure without importing
//       author code. Asset delivery is the caller-supplied callback.

export * from "./resolve";

export {
  type TarballCache,
  type TarballCacheConfig,
  TarballIntegrityMismatchError,
  createTarballCache,
} from "./cache";

export {
  type HostPlatform,
  type MaterializeClosureArgs,
  type MaterializeClosureResult,
  materializeClosure,
  storeEntryDir,
} from "./store-layout";

export {
  type TarballFetcher,
  type TarballFetcherConfig,
  createTarballFetcher,
} from "./tarball-fetcher";

export {
  type ClosureMaterializationErrorCategory,
  ClosureMaterializationError,
  DEFAULT_MAX_REGISTRY_TARBALL_BYTES,
} from "./materialization-internal";

export { hostPlatform, parseToolRegistries } from "./materialization-config";

export {
  type ApplyFrozenWorkflowClosureArgs,
  type AppliedWorkflowClosure,
  applyFrozenWorkflowClosure,
} from "./workflow-closure-apply";

export {
  type WorkflowClosureMaterializerConfig,
  createWorkflowClosureMaterializer,
} from "./workflow-closure-materialization";
