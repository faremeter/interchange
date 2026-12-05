// Hub-side npm closure resolver.
//
// Walks a list of pinned root packages, resolves each pin against
// a configured registry source (an HTTP registry or an in-process
// `package-registry` asset), recurses on transitive
// `dependencies` and `optionalDependencies`, and produces a
// `ToolPackageManifest` carrying the full pinned closure with per-entry
// source tags and integrity strings.
//
// Per-package responsibilities:
//
//   - Spec parsing via `parsePin`.
//   - Packument fetching via a `RegistrySource`:
//       - `HttpRegistrySource` fetches packuments over `fetch`.
//       - `AssetRegistrySource` opens tarballs out of a
//         `package-registry` asset via the asset service's in-process
//         read API.
//   - Version picking via semver + dist-tags (`pickManifest`).
//   - Per-entry source materialization: the walker asks the
//     `RegistrySource` for the entry's `source` and `tarballUrl`. HTTP
//     sources emit `kind: "registry"` plus the picked tarball URL when
//     the version names one;
//     asset sources emit `kind: "asset"` carrying the asset id and the
//     in-asset path.
//   - Peer-dependency validation: peerDependencies declared by any
//     entry must be satisfied by some other entry in the closure;
//     unsatisfied peers throw ManifestInvalidError before the closure
//     is returned. The walker captures peer-dep metadata during the
//     walk so validation does not require a second pass over the
//     network.

import { type } from "arktype";
import semver from "semver";
import ssri from "ssri";

import { getLogger } from "@intx/log";
import { hasCode } from "@intx/types/has-code";
import {
  DependencyMap,
  isLegalPackageName,
  type PackageJSON,
  lenientDependencyField,
} from "@intx/types/package-json";
import {
  type ToolPackageManifest,
  type ToolPackageManifestEntry,
  type ToolPackagePin,
  type ToolPackageSource,
} from "@intx/types/tool-packages";

import { extractTarballPackageJSON } from "./package-json-extract";
import {
  assertFetchableTarget,
  failureCodes,
  discardBody,
  registryFetch,
  type RegistryResponse,
  RegistryTransportError,
} from "./registry-http";

const logger = getLogger(["hub", "tool-packaging", "resolver"]);

/**
 * One HTTP registry. `url` is the actual endpoint; `auth.token` is sent
 * as a bearer token and `auth.basic` as basic auth, `basic` winning when
 * both are set. Credentials go only to the registry's own origin.
 *
 * The registry's identifier (the string manifest `registry` references
 * point at) is its key in the `ReadonlyMap<string, RegistryConfig>`
 * passed to `materializeClosure`. Keeping the name on the map slot
 * rather than on the value eliminates the "the map key must equal the
 * config's name" invariant.
 */
export interface RegistryConfig {
  readonly url: string;
  readonly auth?: {
    readonly token?: string;
    readonly basic?: { readonly user: string; readonly pass: string };
  };
}

/**
 * One version manifest as it appears inside a packument, as the walk reads
 * it; `parsePickedVersion` checks one a registry served. Consumers should
 * treat values as immutable.
 */
export interface PackumentVersion {
  name: string;
  version: string;
  dist: {
    // Absent, the tarball is fetched from the registry's canonical URL.
    tarball?: string;
    integrity?: string;
  };
  dependencies?: Record<string, string>;
  optionalDependencies?: Record<string, string>;
  peerDependencies?: Record<string, string>;
  peerDependenciesMeta?: Record<string, { optional?: boolean }>;
  os?: string[];
  cpu?: string[];
}

/**
 * The packument document a registry serves for one package, carrying its
 * `versions` map and optional `dist-tags`.
 */
export interface Packument {
  name: string;
  "dist-tags"?: Record<string, string>;
  /**
   * Each version as the registry holds it. The walk checks the one it
   * picks with `parsePickedVersion`, so every registry's versions meet the
   * same rules. A malformed version fails only a request that inspects it:
   * one that picks it, or a range that compares it as a candidate.
   */
  versions: Record<string, unknown>;
}

/**
 * Test seam for HTTP packument fetches. The default `HttpRegistrySource`
 * fetches from the registry; tests inject a function that returns a
 * static packument for a given `(name, registry)` pair.
 */
export type PackumentFetcher = (
  packageName: string,
  registry: RegistryConfig,
) => Promise<Packument>;

/**
 * The shape returned by `RegistrySource.materializeRefForEntry`. The
 * walker copies these fields onto the `ToolPackageManifestEntry` it
 * emits, alongside `name`, `version`, and the platform filter metadata
 * it derives from the picked packument version. The content identity
 * (`integrity`) rides on `source`, so the impl embeds it there.
 */
export interface MaterializedRef {
  readonly source: ToolPackageSource;
  /** Set for an HTTP-sourced entry whose version names a `dist.tarball`, so
   * the sidecar can fetch without re-resolving against the registry; absent,
   * the sidecar fetches the canonical tarball path. Asset-sourced entries
   * omit it. */
  readonly tarballUrl?: string;
}

/**
 * A pluggable source of npm-style packuments and per-version source
 * tags. The walker treats every named registry as one of these,
 * regardless of whether bytes live behind an HTTP registry or inside a
 * `package-registry` asset.
 *
 * `name` is the registry's identifier. Diagnostics that need to print
 * a registry's name read it from here; the impls are the source of
 * truth and the interface guarantees it is always available.
 */
export interface RegistrySource {
  readonly name: string;
  fetchPackument(name: string): Promise<Packument>;
  materializeRefForEntry(
    name: string,
    version: string,
    picked: PackumentVersion,
    integrity: string,
  ): MaterializedRef;
}

/** Configuration for `createClosureResolver`: the registry a closure resolves through. */
export interface ClosureResolverConfig {
  readonly source: RegistrySource;
}

export interface ClosureResolver {
  resolveClosure(pins: readonly ToolPackagePin[]): Promise<ToolPackageManifest>;
}

/**
 * One unsatisfied peer-dependency declaration discovered while
 * resolving a closure.
 */
export interface PeerDependencyViolation {
  readonly dependent: { readonly name: string; readonly version: string };
  readonly peer: { readonly name: string; readonly range: string };
  readonly satisfiedBy: { readonly version: string } | null;
}

/**
 * Thrown by `resolveClosure` when the resolved closure does not satisfy
 * one or more peer-dependency declarations, by the closure walker for
 * duplicate-name pins, and by `extractPackageJSON` for a tarball it
 * cannot read. It fails the deploy before anything ships.
 *
 * The one error type is intentionally broad: peer-dep violations and
 * duplicate-name pins are structurally distinct defects but both
 * indicate a closure the operator cannot ship without changing the
 * pin. Readers should look at the message for the structural
 * distinction.
 */
export class ManifestInvalidError extends Error {
  /**
   * Populated only when the constructor was invoked with the
   * structured peer-dependency form. String-constructed instances
   * (duplicate-name pins, direct-vs-resolver-asset conflicts) carry
   * an empty array — readers that need the structural distinction
   * should consult `message` rather than treating `violations.length
   * === 0` as a signal.
   */
  readonly violations: readonly PeerDependencyViolation[];

  constructor(
    violationsOrMessage: readonly PeerDependencyViolation[] | string,
  ) {
    if (typeof violationsOrMessage === "string") {
      super(violationsOrMessage);
      this.violations = [];
    } else {
      super(
        `manifest peer-dependency violations: ${violationsOrMessage
          .map(
            (v) =>
              `${v.dependent.name}@${v.dependent.version} requires ${v.peer.name}@${v.peer.range}`,
          )
          .join("; ")}`,
      );
      this.violations = violationsOrMessage;
    }
    this.name = "ManifestInvalidError";
  }
}

/**
 * HTTP-backed registry source. Fetches packuments from the registry and
 * emits registry-shaped manifest entries.
 */
export class HttpRegistrySource implements RegistrySource {
  readonly name: string;
  readonly #config: RegistryConfig;
  readonly #fetchPackument: PackumentFetcher;

  constructor(args: {
    /** Registry identifier, recorded on the entries it resolves. */
    readonly name: string;
    readonly config: RegistryConfig;
    /** Test seam: when omitted, packuments are fetched from the
     * registry. Production callers omit it. */
    readonly fetchPackument?: PackumentFetcher;
  }) {
    this.name = args.name;
    this.#config = args.config;
    this.#fetchPackument =
      args.fetchPackument ?? makeDefaultHttpFetcher(args.name);
  }

  async fetchPackument(name: string): Promise<Packument> {
    return this.#fetchPackument(name, this.#config);
  }

  /**
   * @throws when the registry serves a tarball URL no fetch would be made
   *   for, so the closure never freezes one a sidecar refuses
   */
  materializeRefForEntry(
    name: string,
    version: string,
    picked: PackumentVersion,
    integrity: string,
  ): MaterializedRef {
    const tarballUrl = picked.dist.tarball;
    if (tarballUrl !== undefined) {
      try {
        assertFetchableTarget(this.#config, tarballUrl);
      } catch (cause) {
        // The URL can carry credentials, so the cause is described by its
        // message, which names the URL without them, and not chained.
        throw new Error(
          `registry "${this.name}" serves ${name}@${version} from a tarball URL that cannot be fetched: ${cause instanceof Error ? cause.message : String(cause)}`,
        );
      }
    }
    return {
      source: { kind: "registry" as const, registry: this.name, integrity },
      ...(tarballUrl !== undefined ? { tarballUrl } : {}),
    };
  }
}

/**
 * Asset-backed registry source. Reads tarballs from a
 * `package-registry` asset via the asset service's in-process read
 * API, extracts each tarball's `package.json`, and synthesizes a
 * packument keyed by package name with one version entry per tarball.
 *
 * Caller passes bound `readBlob`/`listBlobs` methods so the resolver
 * does not import the asset service directly; the session service
 * adapts `AssetService.readAssetBlob` / `AssetService.listAssetBlobs`
 * to these signatures at construction.
 *
 * The packument is cached in-instance for the lifetime of the source,
 * so one resolution pass touches each tarball at most once even when
 * a name is asked for multiple times.
 */
export class AssetRegistrySource implements RegistrySource {
  readonly name: string;
  readonly #assetId: string;
  readonly #readBlob: (path: string) => Promise<Uint8Array>;
  readonly #listBlobs: (dir: string) => Promise<string[]>;
  // Packuments keyed by package name. Built on first access by
  // scanning every `tarballs/*.tgz` blob.
  #packumentsByName: Map<string, Packument> | null = null;
  // Asset-relative path keyed by `${name}@${version}` so
  // materializeRefForEntry can emit the entry's source tag without a
  // second scan of the asset tree.
  #pathByNameVersion = new Map<string, string>();

  constructor(args: {
    readonly name: string;
    readonly assetId: string;
    readonly readBlob: (path: string) => Promise<Uint8Array>;
    readonly listBlobs: (dir: string) => Promise<string[]>;
  }) {
    this.name = args.name;
    this.#assetId = args.assetId;
    this.#readBlob = args.readBlob;
    this.#listBlobs = args.listBlobs;
  }

  async fetchPackument(name: string): Promise<Packument> {
    if (this.#packumentsByName === null) {
      this.#packumentsByName = await this.#buildPackuments();
    }
    const p = this.#packumentsByName.get(name);
    if (p === undefined) {
      throw new Error(
        `asset registry "${this.name}" (asset ${this.#assetId}) has no tarball publishing package "${name}"`,
      );
    }
    return p;
  }

  /**
   * Resolve a `(name, version)` pair to its asset-relative tarball
   * path. Must be called after `fetchPackument` has populated the
   * internal index for that package — the walker calls them in that
   * order, so the ordering is implicit at the call site. Non-walker
   * callers must call `fetchPackument` first or accept the structured
   * error this method throws when the index lookup misses.
   */
  materializeRefForEntry(
    name: string,
    version: string,
    _picked: PackumentVersion,
    integrity: string,
  ): MaterializedRef {
    const key = `${name}@${version}`;
    const path = this.#pathByNameVersion.get(key);
    if (path === undefined) {
      // The index entry is missing for one of two reasons: either the
      // registry's `fetchPackument` was not called for `name` before
      // this materializer ran (caller-side ordering bug), or
      // `fetchPackument` ran but found no tarball publishing the
      // exact `name@version` pair (the resolver picked a version the
      // registry's listing did not advertise). Either is a precondition
      // violation; surface the situation rather than the inferred cause.
      throw new Error(
        `asset registry "${this.name}" (asset ${this.#assetId}) has no recorded path for ${key}; either fetchPackument was not called on this registry for "${name}" or the registry does not publish this version`,
      );
    }
    return {
      source: {
        kind: "asset" as const,
        assetId: this.#assetId,
        package: { format: "tarball" as const, path, integrity },
      },
    };
  }

  async #buildPackuments(): Promise<Map<string, Packument>> {
    const blobs = await this.#listBlobs("tarballs");
    const byName = new Map<string, Packument>();
    for (const filename of blobs) {
      // Defensive: the package-registry kind handler enforces the
      // `tarballs/<filename>.tgz` shape on push, but a corrupt repo or
      // an out-of-band write could land non-tarball entries here. Skip
      // anything that does not look like a tarball rather than
      // accepting it as a synthetic packument entry.
      if (!filename.endsWith(".tgz")) continue;
      const repoPath = `tarballs/${filename}`;
      const bytes = await this.#readBlob(repoPath);
      const integrity = ssri
        .fromData(bytes, { algorithms: ["sha512"] })
        .toString();
      const extracted = await extractPackageJSON(this.name, filename, bytes);
      const validated = extracted.parsed;
      const packument = byName.get(validated.name);
      const versionEntry = {
        ...dependencyFields(extracted.raw),
        name: validated.name,
        version: validated.version,
        dist: { tarball: repoPath, integrity },
      };
      if (packument === undefined) {
        byName.set(validated.name, {
          name: validated.name,
          versions: { [validated.version]: versionEntry },
        });
      } else {
        packument.versions[validated.version] = versionEntry;
      }
      this.#pathByNameVersion.set(
        `${validated.name}@${validated.version}`,
        repoPath,
      );
      logger.debug`asset registry "${this.name}" cataloged ${validated.name}@${validated.version} at ${repoPath}`;
    }
    return byName;
  }
}

/** A peer-dependency declaration captured during the closure walk, with
 *  whether the dependent marked it optional via `peerDependenciesMeta`. An
 *  unsatisfied optional peer is not a violation. */
interface PeerDeclaration {
  dependent: { name: string; version: string };
  peer: { name: string; range: string };
  optional: boolean;
}

// The fields of a version the walk reads besides its name, version and dist.
const WALKED_FIELDS: ReadonlySet<string> = new Set([
  "dependencies",
  "optionalDependencies",
  "peerDependencies",
  "peerDependenciesMeta",
  "os",
  "cpu",
]);

// The walked fields of a package's own manifest, as the package holds them:
// `parsePickedVersion` checks them, as it does an HTTP registry's, once the
// walk picks the version.
function dependencyFields(raw: unknown): Record<string, unknown> {
  if (raw === null || typeof raw !== "object") return {};
  return Object.fromEntries(
    Object.entries(raw).filter(([field]) => WALKED_FIELDS.has(field)),
  );
}

const DEPENDENCY_MAP_FIELDS: ReadonlySet<string> = new Set([
  "dependencies",
  "optionalDependencies",
  "peerDependencies",
]);

// The walked fields as npm reads them: a null one is absent, as is a null
// `dist.tarball` or `dist.integrity` and an empty array where a map of
// dependencies belongs; a `peerDependenciesMeta` that is not an object marks
// nothing, and an entry marks its peer optional when its `optional` is
// truthy; and an `os` or `cpu` written as one string names a single platform.
function normalizeWalkedFields(raw: unknown): unknown {
  if (raw === null || typeof raw !== "object" || Array.isArray(raw)) {
    return raw;
  }
  return Object.fromEntries(
    Object.entries(raw).flatMap(([field, value]): [string, unknown][] => {
      if (
        field === "dist" &&
        typeof value === "object" &&
        value !== null &&
        !Array.isArray(value)
      ) {
        return [
          [
            field,
            Object.fromEntries(
              Object.entries(value).filter(
                ([key, entry]) =>
                  !(
                    (key === "tarball" || key === "integrity") &&
                    entry === null
                  ),
              ),
            ),
          ],
        ];
      }
      if (!WALKED_FIELDS.has(field)) return [[field, value]];
      if (value === null) return [];
      if (DEPENDENCY_MAP_FIELDS.has(field)) {
        const read = lenientDependencyField(value);
        return read === undefined ? [] : [[field, read]];
      }
      if (field === "peerDependenciesMeta") {
        if (typeof value !== "object" || Array.isArray(value)) return [];
        return [
          [
            field,
            Object.fromEntries(
              Object.entries(value).map(([peer, meta]) => [
                peer,
                {
                  optional:
                    typeof meta === "object" &&
                    meta !== null &&
                    "optional" in meta &&
                    Boolean(meta.optional),
                },
              ]),
            ),
          ],
        ];
      }
      if ((field === "os" || field === "cpu") && typeof value === "string") {
        return [[field, [value]]];
      }
      return [[field, value]];
    }),
  );
}

export function createClosureResolver(
  config: ClosureResolverConfig,
): ClosureResolver {
  const { source } = config;

  return {
    async resolveClosure(pins) {
      // Reject duplicate-name pins up front. The walker's
      // `topLevelResolved` map is keyed by name, so two pins with the
      // same name but different ranges would silently collapse to the
      // first arrival's resolved version — the second pin would never
      // be looked up at the topLevel emit site and the manifest would
      // record only one of the two as a top-level. The contract every
      // pin set must satisfy is one entry per name; surface a
      // violation at the resolver boundary rather than letting the
      // silent collapse happen downstream.
      const seenPinNames = new Set<string>();
      for (const pin of pins) {
        if (seenPinNames.has(pin.name)) {
          throw new ManifestInvalidError(
            `duplicate pin name ${pin.name}: each ToolPackagePin set must contain at most one entry per package name`,
          );
        }
        seenPinNames.add(pin.name);
      }
      const entries = new Map<string, ToolPackageManifestEntry>();
      const peerDeclarations: PeerDeclaration[] = [];
      // Per-walk packument cache. The dedup that gates the queue is
      // keyed by `(name, range, subtreeId)` to keep subtree poisoning
      // contained — the same `(name, range)` seen first inside one
      // optional subtree must still be reprocessed when it later arrives
      // through an unrelated subtree, otherwise dropping the first
      // subtree would silently drop the dep for the second one too.
      // That correctness requirement would multiply packument requests
      // against the upstream registry; this cache keeps each name to
      // one network round-trip per walk.
      const packumentCache = new Map<string, Promise<Packument>>();
      function fetchPackumentCached(name: string): Promise<Packument> {
        const existing = packumentCache.get(name);
        if (existing !== undefined) return existing;
        const promise = source.fetchPackument(name);
        packumentCache.set(name, promise);
        return promise;
      }
      // BFS so root-pin entries are visited before their transitive
      // descendants; output order is stable for tests.
      //
      // `subtreeId` identifies an optional subtree the entry belongs
      // to (null for the hard closure). Every `optionalDependencies`
      // edge opens a new subtree; its transitive descendants inherit
      // the same id so a failure anywhere inside drops the whole
      // subtree silently, matching npm's "the whole optional subtree
      // is best-effort" contract. Failures outside any subtree abort
      // the walk as before.
      const queue: {
        name: string;
        range: string;
        subtreeId: number | null;
      }[] = pins.map((p) => ({
        name: p.name,
        range: p.version,
        subtreeId: null,
      }));
      // Track `name@range` requests we have already issued so two
      // transitive paths to the same dependency at the same range do
      // not trigger duplicate packument fetches. Post-pick dedup
      // (`entries.has(key)` below) catches name@version duplicates
      // but only after the round-trip; this catches them before.
      const requested = new Set<string>();
      // Track the resolved (concrete) version each top-level pin
      // walked to, keyed by pin name. The sidecar finds a top-level
      // package in the store by `${name}@${concrete-version}`; emitting
      // the pin's raw range here would make every range-form pin miss
      // that lookup at apply time. Only the first arrival on
      // each pin name counts: a transitive dep that shares a
      // top-level name must not overwrite the top-level's resolved
      // version with its own.
      //
      // INVARIANT: the BFS queue is seeded from `pins` before any
      // transitive descendants are enqueued (see queue construction
      // above), so the first-arrival-wins record below is only safe
      // because BFS guarantees every top-level pin reaches its
      // `topLevelResolved.set` call before any transitive dep that
      // shares its name. Changing the walk order (e.g. switching to
      // DFS, or interleaving roots with transitives) would silently
      // invert this rule and let a transitive dep overwrite a
      // top-level resolution.
      const topLevelNames = new Set(pins.map((p) => p.name));
      const topLevelResolved = new Map<string, string>();
      // Optional-subtree bookkeeping. Subtree-tagged entries and peer
      // declarations stay in their per-subtree stash until the whole
      // subtree finishes successfully, at which point they merge into
      // the main `entries` / `peerDeclarations` collections. If any
      // resolution failure inside the subtree fires, the subtree is
      // marked poisoned, its stash is dropped, and subsequent queue
      // entries tagged with that subtree id are skipped silently.
      let nextSubtreeId = 0;
      const subtreeEntries = new Map<
        number,
        Map<string, ToolPackageManifestEntry>
      >();
      const subtreePeerDeclarations = new Map<number, PeerDeclaration[]>();
      const subtreePending = new Map<number, number>();
      const poisonedSubtrees = new Set<number>();
      // Parent/child relationships between nested optional subtrees.
      // When an `optionalDependencies` edge fires inside another
      // optional subtree, the new subtree's id is registered as a
      // descendant of the enclosing one. Poisoning the outer subtree
      // cascades to every descendant so a stash that completed inside
      // a nested optional cannot leak entries into the top-level
      // closure once its enclosing best-effort context is dropped.
      const subtreeChildren = new Map<number, Set<number>>();

      function poisonSubtree(subtreeId: number, reason: string): void {
        if (poisonedSubtrees.has(subtreeId)) return;
        poisonedSubtrees.add(subtreeId);
        subtreeEntries.delete(subtreeId);
        subtreePeerDeclarations.delete(subtreeId);
        subtreePending.delete(subtreeId);
        logger.debug`optional subtree ${String(subtreeId)} dropped: ${reason}`;
        const children = subtreeChildren.get(subtreeId);
        if (children !== undefined) {
          subtreeChildren.delete(subtreeId);
          for (const childId of children) {
            poisonSubtree(
              childId,
              `parent subtree ${String(subtreeId)} poisoned`,
            );
          }
        }
      }

      function noteSubtreeArrival(subtreeId: number | null): void {
        if (subtreeId === null) return;
        subtreePending.set(subtreeId, (subtreePending.get(subtreeId) ?? 0) + 1);
      }

      function noteSubtreeCompletion(subtreeId: number | null): void {
        if (subtreeId === null) return;
        if (poisonedSubtrees.has(subtreeId)) return;
        const remaining = (subtreePending.get(subtreeId) ?? 0) - 1;
        if (remaining > 0) {
          subtreePending.set(subtreeId, remaining);
          return;
        }
        subtreePending.delete(subtreeId);
        const stash = subtreeEntries.get(subtreeId);
        if (stash !== undefined) {
          for (const [key, entry] of stash) {
            if (!entries.has(key)) entries.set(key, entry);
          }
          subtreeEntries.delete(subtreeId);
        }
        const peerStash = subtreePeerDeclarations.get(subtreeId);
        if (peerStash !== undefined) {
          for (const decl of peerStash) peerDeclarations.push(decl);
          subtreePeerDeclarations.delete(subtreeId);
        }
      }

      // The root pins all live in the hard closure; subtree-arrival
      // bookkeeping starts the moment an optional edge is followed
      // (see the dependency fan-out below).

      while (queue.length > 0) {
        const next = queue.shift();
        if (next === undefined) break;
        if (next.subtreeId !== null && poisonedSubtrees.has(next.subtreeId)) {
          noteSubtreeCompletion(next.subtreeId);
          continue;
        }
        // Dedup is keyed by `(name, range, subtreeId)` rather than
        // `(name, range)` alone: a request first seen inside an
        // optional subtree A and then re-seen inside an unrelated
        // subtree B must be reprocessed under B's id so dropping A
        // does not silently drop the dep from B's slice of the
        // closure. The hard closure (`subtreeId === null`) keys with
        // the literal "root" sentinel so its dedup behaviour is
        // unchanged from the pre-fix walker.
        const subtreeTag =
          next.subtreeId === null ? "root" : String(next.subtreeId);
        const requestKey = `${subtreeTag}::${next.name}@${next.range}`;
        if (requested.has(requestKey)) {
          noteSubtreeCompletion(next.subtreeId);
          continue;
        }
        requested.add(requestKey);

        let packument: Packument;
        let picked: PackumentVersion;
        try {
          if (!isLegalPackageName(next.name)) {
            throw new Error(
              `dependency name ${JSON.stringify(next.name)} is not a legal npm package name`,
            );
          }
          packument = await fetchPackumentCached(next.name);
          picked = parsePickedVersion(
            pickManifest(packument, next.name, next.range),
            next.name,
            next.range,
          );
        } catch (err) {
          if (next.subtreeId !== null) {
            // Tag the poisoning reason with whether the failure was
            // transport-shaped (connection refused, DNS, 5xx, etc.) or
            // structural (404, malformed packument, unsatisfiable
            // range). Operators reading the debug log need the
            // distinction to triage: transport failures point at the
            // registry or the network, structural failures point at
            // the pin set or the registry's published manifest.
            poisonSubtree(
              next.subtreeId,
              `${next.name}@${next.range} unresolvable (${classifyResolveError(err)}): ${err instanceof Error ? err.message : String(err)}`,
            );
            noteSubtreeCompletion(next.subtreeId);
            continue;
          }
          throw err;
        }

        if (topLevelNames.has(next.name) && !topLevelResolved.has(next.name)) {
          topLevelResolved.set(next.name, picked.version);
        }

        const key = `${picked.name}@${picked.version}`;
        const alreadyInHardClosure = entries.has(key);
        const alreadyInThisSubtree =
          next.subtreeId !== null &&
          (subtreeEntries.get(next.subtreeId)?.has(key) ?? false);
        if (alreadyInHardClosure || alreadyInThisSubtree) {
          noteSubtreeCompletion(next.subtreeId);
          continue;
        }

        if (picked.dist.integrity === undefined) {
          if (next.subtreeId !== null) {
            poisonSubtree(
              next.subtreeId,
              `${key} served with no dist.integrity`,
            );
            noteSubtreeCompletion(next.subtreeId);
            continue;
          }
          throw new Error(
            `registry "${source.name}" served ${key} with no dist.integrity`,
          );
        }

        // `materializeRefForEntry` throws when the registry's per-version
        // bookkeeping is inconsistent (e.g. an asset packument lists a
        // version the path index does not know about). Route the throw
        // through the same poison-vs-abort split that fetch and pick
        // failures use above, so a malformed asset-side packument
        // reached through an optional subtree contains the failure
        // rather than aborting the whole closure walk.
        let ref: MaterializedRef;
        try {
          ref = source.materializeRefForEntry(
            picked.name,
            picked.version,
            picked,
            picked.dist.integrity,
          );
        } catch (err) {
          if (next.subtreeId !== null) {
            poisonSubtree(
              next.subtreeId,
              `${key} materializeRefForEntry failed: ${err instanceof Error ? err.message : String(err)}`,
            );
            noteSubtreeCompletion(next.subtreeId);
            continue;
          }
          throw err;
        }
        const entry: ToolPackageManifestEntry = {
          name: picked.name,
          version: picked.version,
          source: ref.source,
          ...(ref.tarballUrl !== undefined
            ? { tarballUrl: ref.tarballUrl }
            : {}),
          ...(picked.os !== undefined ? { os: [...picked.os] } : {}),
          ...(picked.cpu !== undefined ? { cpu: [...picked.cpu] } : {}),
        };
        if (next.subtreeId === null) {
          entries.set(key, entry);
        } else {
          let stash = subtreeEntries.get(next.subtreeId);
          if (stash === undefined) {
            stash = new Map();
            subtreeEntries.set(next.subtreeId, stash);
          }
          stash.set(key, entry);
        }

        for (const [name, range] of Object.entries(picked.dependencies ?? {})) {
          // A hard dep of an optional entry inherits the same subtree:
          // dropping the parent silently on failure must not leave a
          // dangling requirement on its children, and a failure on
          // such a child must drop the whole subtree.
          const childId = next.subtreeId;
          noteSubtreeArrival(childId);
          queue.push({ name, range, subtreeId: childId });
        }
        for (const [name, range] of Object.entries(
          picked.optionalDependencies ?? {},
        )) {
          // Every optionalDependencies edge opens a new subtree, even
          // when the requirer already lives inside one — the inner
          // subtree's failure should be containable without poisoning
          // the outer. The reverse is not symmetric: poisoning the
          // outer must cascade into the inner so its merged entries do
          // not survive as orphans (see `subtreeChildren`).
          const childId = nextSubtreeId++;
          if (next.subtreeId !== null) {
            let kin = subtreeChildren.get(next.subtreeId);
            if (kin === undefined) {
              kin = new Set();
              subtreeChildren.set(next.subtreeId, kin);
            }
            kin.add(childId);
          }
          noteSubtreeArrival(childId);
          queue.push({ name, range, subtreeId: childId });
        }
        for (const [name, range] of Object.entries(
          picked.peerDependencies ?? {},
        )) {
          const decl: PeerDeclaration = {
            dependent: { name: picked.name, version: picked.version },
            peer: { name, range },
            optional: picked.peerDependenciesMeta?.[name]?.optional === true,
          };
          if (next.subtreeId === null) {
            peerDeclarations.push(decl);
          } else {
            let stash = subtreePeerDeclarations.get(next.subtreeId);
            if (stash === undefined) {
              stash = [];
              subtreePeerDeclarations.set(next.subtreeId, stash);
            }
            stash.push(decl);
          }
        }
        noteSubtreeCompletion(next.subtreeId);
      }

      const violations = checkPeerDependencies(peerDeclarations, entries);
      if (violations.length > 0) {
        throw new ManifestInvalidError(violations);
      }

      return {
        schemaVersion: "1" as const,
        topLevel: pins.map((p) => {
          const resolved = topLevelResolved.get(p.name);
          if (resolved === undefined) {
            // Every pin enters the queue at the head of the BFS and
            // each queue entry either records a resolved version or
            // throws — reaching this point would indicate a defect
            // in the walker, not in the input.
            throw new Error(
              `resolver internal error: top-level pin ${p.name}@${p.version} did not resolve to a concrete version`,
            );
          }
          return { name: p.name, version: resolved };
        }),
        entries: Array.from(entries.values()),
      };
    },
  };
}

function checkPeerDependencies(
  declarations: readonly PeerDeclaration[],
  entries: ReadonlyMap<string, ToolPackageManifestEntry>,
): PeerDependencyViolation[] {
  const versionsByName = new Map<string, string[]>();
  for (const e of entries.values()) {
    const list = versionsByName.get(e.name);
    if (list === undefined) versionsByName.set(e.name, [e.version]);
    else list.push(e.version);
  }

  const violations: PeerDependencyViolation[] = [];
  for (const d of declarations) {
    const candidates = versionsByName.get(d.peer.name) ?? [];
    const satisfying = candidates.filter((v) =>
      semver.satisfies(v, d.peer.range, { includePrerelease: true }),
    );
    if (satisfying.length === 0 && !d.optional) {
      violations.push({
        dependent: d.dependent,
        peer: d.peer,
        satisfiedBy: null,
      });
    }
  }
  return violations;
}

/**
 * Categorize a closure-walk resolution failure as transport or
 * structural so the poison-reason log can route accordingly: a
 * `RegistryTransportError` (no usable response, or a body cut short) or a
 * 5xx is transport, and everything else -- a 404 or other non-2xx, a
 * malformed packument or version, an illegal dependency name, or a
 * missing version or unsatisfiable range -- is structural.
 */
function classifyResolveError(err: unknown): "transport" | "structural" {
  if (err instanceof RegistryTransportError) return "transport";
  if (err instanceof PackumentStatusError && err.statusCode >= 500) {
    return "transport";
  }
  return "structural";
}

// A stalled registry must not hang resolution; tarball downloads carry
// their own deadline.
const PACKUMENT_FETCH_TIMEOUT_MS = 5 * 60 * 1000;

/** The registry answered a packument request with a non-2xx status. */
class PackumentStatusError extends Error {
  constructor(
    readonly statusCode: number,
    packageName: string,
    answeredBy: string,
  ) {
    super(
      `${answeredBy} answered HTTP ${String(statusCode)} for the packument of ${packageName}`,
    );
    this.name = "PackumentStatusError";
  }
}

// Only the packument's shape is checked here. It can hold thousands of
// versions and the walk reads one, so `parsePickedVersion` checks the one
// it picks.
function isPackument(value: unknown): value is Packument {
  return (
    typeof value === "object" &&
    value !== null &&
    "name" in value &&
    typeof value.name === "string" &&
    "versions" in value &&
    typeof value.versions === "object" &&
    value.versions !== null &&
    !Array.isArray(value.versions)
  );
}

// Packument shape checked when `selectManifestFromPackument` hits a malformed
// field, so the thrown error names the exact structural fault.
const PickablePackument = type({
  name: "string",
  versions: type("Record<string, object>").narrow(
    (versions, ctx) =>
      !Array.isArray(versions) || ctx.mustBe("an object of versions"),
  ),
  "dist-tags?": type("Record<string, string>").narrow(
    (tags, ctx) =>
      !Array.isArray(tags) || ctx.mustBe("an object of tags to versions"),
  ),
});

function ownProperty(record: object, key: string): unknown {
  return Object.hasOwn(record, key) ? Reflect.get(record, key) : undefined;
}

function isDeprecatedManifest(manifest: object): boolean {
  return (
    "deprecated" in manifest && Boolean(Reflect.get(manifest, "deprecated"))
  );
}

interface SelectedManifest {
  readonly versionKey: string;
  readonly manifest: object;
}

// Picks a version by exact semver, semver range (preferring non-deprecated
// `dist-tags.latest`, then highest non-deprecated semver), or dist-tag.
// Intentionally ignores `engines` so resolution does not depend on the host's
// `process.version`.
function selectManifestFromPackument(
  packument: Packument,
  name: string,
  wanted: string,
): SelectedManifest {
  const versions: unknown = packument.versions;
  if (
    typeof versions !== "object" ||
    versions === null ||
    Array.isArray(versions)
  ) {
    throw new TypeError(`packument for ${name} has invalid versions`);
  }
  const rawDistTags: unknown = packument["dist-tags"];
  let distTags: object | undefined;
  if (rawDistTags !== undefined) {
    if (
      typeof rawDistTags !== "object" ||
      rawDistTags === null ||
      Array.isArray(rawDistTags)
    ) {
      throw new TypeError(`packument for ${name} has invalid dist-tags`);
    }
    distTags = rawDistTags;
  }

  const trimmed = wanted.trim();
  const exact =
    trimmed.length > 0 ? semver.valid(trimmed, { loose: true }) : null;
  if (exact !== null) {
    // Check the raw spec first so versions with build metadata (which
    // `semver.valid` strips) match their exact packument key. Unlike ranges,
    // an exact pin never falls through to loose range matching (e.g. `1.0.0`
    // does not match `1.0.0+b`).
    const rawMatch = ownProperty(versions, trimmed);
    const matchedKey = rawMatch !== undefined ? trimmed : exact;
    const manifest =
      rawMatch !== undefined ? rawMatch : ownProperty(versions, exact);
    if (manifest === undefined) {
      if (Object.keys(versions).length === 0) {
        throw Object.assign(new Error(`No versions available for ${name}`), {
          code: "ENOVERSIONS",
        });
      }
      throw Object.assign(
        new Error(`No matching version found for ${name}@${wanted}.`),
        { code: "ETARGET" },
      );
    }
    if (typeof manifest !== "object" || manifest === null) {
      throw new TypeError(`packument version ${matchedKey} is not an object`);
    }
    return { versionKey: matchedKey, manifest };
  }

  const isRange =
    trimmed === "" ||
    trimmed === "*" ||
    semver.validRange(trimmed, { loose: true }) !== null;
  if (!isRange) {
    const tagged =
      distTags === undefined ? undefined : ownProperty(distTags, trimmed);
    if (tagged === undefined) {
      throw Object.assign(
        new Error(`No matching version found for ${name}@${wanted}.`),
        { code: "ETARGET" },
      );
    }
    if (typeof tagged !== "string") {
      throw new TypeError(`dist-tag ${trimmed} is not a string`);
    }
    const manifest = ownProperty(versions, tagged);
    if (manifest === undefined) {
      throw Object.assign(
        new Error(`No matching version found for ${name}@${wanted}.`),
        { code: "ETARGET" },
      );
    }
    if (typeof manifest !== "object" || manifest === null) {
      throw new TypeError(`packument version ${tagged} is not an object`);
    }
    return { versionKey: tagged, manifest };
  }

  const range = trimmed === "" ? "*" : trimmed;
  // Match npm-pick-manifest: only bare `*` (or empty, normalized to `*`)
  // accepts a prerelease `dist-tags.latest`; ranges like `x` or `>=0.0.0`
  // require normal semver satisfaction.
  const isWildcard = range === "*";
  if (distTags !== undefined) {
    const latest = ownProperty(distTags, "latest");
    if (latest !== undefined) {
      if (typeof latest !== "string") {
        throw new TypeError("dist-tags.latest is not a string");
      }
      if (isWildcard || semver.satisfies(latest, range, { loose: true })) {
        const manifest = ownProperty(versions, latest);
        if (manifest !== undefined) {
          if (typeof manifest !== "object" || manifest === null) {
            throw new TypeError(`packument version ${latest} is not an object`);
          }
          if (!isDeprecatedManifest(manifest)) {
            return { versionKey: latest, manifest };
          }
        }
      }
    }
  }

  const allEntries = Object.entries(versions);
  if (allEntries.length === 0) {
    throw Object.assign(new Error(`No versions available for ${name}`), {
      code: "ENOVERSIONS",
    });
  }

  const matching: [string, object][] = [];
  for (const [version, manifest] of allEntries) {
    if (!semver.satisfies(version, range, { loose: true })) continue;
    if (typeof manifest !== "object" || manifest === null) {
      throw new TypeError(`packument version ${version} is not an object`);
    }
    matching.push([version, manifest]);
  }
  matching.sort(([verA, maniA], [verB, maniB]) => {
    const depDiff =
      Number(isDeprecatedManifest(maniA)) - Number(isDeprecatedManifest(maniB));
    if (depDiff !== 0) return depDiff;
    return semver.rcompare(verA, verB, { loose: true });
  });

  const winner = matching[0];
  if (winner === undefined) {
    throw Object.assign(
      new Error(`No matching version found for ${name}@${wanted}.`),
      { code: "ETARGET" },
    );
  }
  return { versionKey: winner[0], manifest: winner[1] };
}

// Reads only the packument entries a request needs, so a malformed entry
// fails only the requests that read it. Missing/unsatisfiable targets throw
// with an error code (`ETARGET`/`ENOVERSIONS`); a bare error means a read
// entry had the wrong shape, so the fault is named from `PickablePackument`.
function pickManifest(
  packument: Packument,
  name: string,
  range: string,
): SelectedManifest {
  try {
    return selectManifestFromPackument(packument, name, range);
  } catch (cause) {
    if (hasCode(cause)) throw cause;
    const checked = PickablePackument(packument);
    if (checked instanceof type.errors) {
      throw new Error(
        `registry served a malformed packument of ${name}: ${checked.summary}`,
        { cause },
      );
    }
    throw cause;
  }
}

// The fields of a picked version the walk reads.
const PickedVersion = type({
  name: "string",
  version: "string",
  dist: type({ "tarball?": "string", "integrity?": "string" }).onUndeclaredKey(
    "ignore",
  ),
  "dependencies?": DependencyMap,
  "optionalDependencies?": DependencyMap,
  "peerDependencies?": DependencyMap,
  "peerDependenciesMeta?": type({ "[string]": { optional: "boolean" } }),
  "os?": "string[]",
  "cpu?": "string[]",
}).onUndeclaredKey("ignore");

/**
 * The version `selectManifestFromPackument` picked for `name@range`, checked: the
 * registry served it, so a version that lacks a field the walk reads, holds
 * one of the wrong type, names another package, disagrees with its packument
 * key, or carries no semver version is refused here rather than read as if it
 * were whole. The walk records a version under its own name and version.
 */
function parsePickedVersion(
  selected: SelectedManifest,
  name: string,
  range: string,
): PackumentVersion {
  const validated = PickedVersion(normalizeWalkedFields(selected.manifest));
  if (validated instanceof type.errors) {
    throw new Error(
      `registry served a malformed version of ${name} for ${range}: ${validated.summary}`,
    );
  }
  if (validated.name !== name) {
    throw new Error(
      `registry served a version of ${name} for ${range} that names itself ${JSON.stringify(validated.name)}`,
    );
  }
  if (semver.valid(validated.version) === null) {
    throw new Error(
      `registry served a version of ${name} for ${range} whose version ${JSON.stringify(validated.version)} is not semver`,
    );
  }
  if (validated.version !== selected.versionKey) {
    throw new Error(
      `registry served a version of ${name} for ${range} under key ${JSON.stringify(selected.versionKey)} whose manifest declares version ${JSON.stringify(validated.version)}`,
    );
  }
  return validated;
}

// Every error names the registry by `registryName`, as its operator
// configured it: a URL alone can be a mirror several registries redirect to.
function makeDefaultHttpFetcher(registryName: string): PackumentFetcher {
  // The name is the operator's, so it is quoted as data.
  const named = `registry ${JSON.stringify(registryName)}`;
  return async (packageName, registry) => {
    // A packument path is joined onto the registry, never read as a URL, so
    // no name can point the request at another host.
    let served: RegistryResponse;
    try {
      served = await registryFetch(
        registry,
        { path: `/${encodeNpmName(packageName)}` },
        AbortSignal.timeout(PACKUMENT_FETCH_TIMEOUT_MS),
      );
    } catch (cause) {
      // The request's own error names the registry by its URL at most, and
      // after a redirect only the host that answered, so the registry and
      // the package are named here. Its message holds nothing the registry
      // supplied; its class says whether the registry gave an answer the
      // request could use.
      const message = `fetching the packument of ${packageName} from ${named}: ${cause instanceof Error ? cause.message : String(cause)}`;
      throw cause instanceof RegistryTransportError
        ? new RegistryTransportError(message)
        : new Error(message);
    }
    const res = served.response;
    // The URL that answered follows the name: a redirect can move it off the
    // registry's own.
    const answered = `${named} (${served.answered})`;
    if (!res.ok) {
      await discardBody(res);
      throw new PackumentStatusError(res.status, packageName, answered);
    }
    let packument: unknown;
    try {
      packument = await res.json();
    } catch (cause) {
      // A body that is not JSON is the registry's answer; a read the
      // timeout or a dropped connection cut short is not.
      // The parser's message can quote the body, which is the registry's
      // to fill, so it is neither shown nor chained.
      if (cause instanceof SyntaxError) {
        throw new Error(
          `${answered} returned a packument for ${packageName} that is not JSON`,
        );
      }
      throw new RegistryTransportError(
        `${answered} stopped sending the packument of ${packageName}: ${failureCodes(cause)}`,
      );
    }
    if (!isPackument(packument)) {
      throw new Error(
        `${answered} returned a packument for ${packageName} with no name or no versions object`,
      );
    }
    return packument;
  };
}

function encodeNpmName(name: string): string {
  // Scoped names need the slash percent-encoded for the registry route.
  return name.startsWith("@") ? name.replace("/", "%2f") : name;
}

async function extractPackageJSON(
  registryName: string,
  filename: string,
  bytes: Uint8Array,
): Promise<{ parsed: PackageJSON; raw: unknown }> {
  const outcome = await extractTarballPackageJSON(bytes);
  if (outcome.kind === "missing-entry") {
    throw new ManifestInvalidError(
      `tarball ${filename} has no top-level package.json entry`,
    );
  }
  if (outcome.kind === "multiple-entries") {
    // The hub's package-registry kind handler rejects uploads with
    // multiple top-level package.json entries; a tarball reaching the
    // resolver with this shape implies a registry bypass or a
    // corrupted asset blob. Fail loudly rather than picking the first
    // entry — the sidecar's `tar.extract({ strip: 1 })` would load a
    // different descriptor than the resolver here.
    throw new ManifestInvalidError(
      `asset registry "${registryName}" tarball ${filename} contains multiple top-level package.json entries (${outcome.paths
        .map((p) => JSON.stringify(p))
        .join(", ")}); registry contents must hold exactly one`,
    );
  }
  if (outcome.kind === "parse-error") {
    throw new ManifestInvalidError(
      `tarball ${filename} failed to parse: ${outcome.message}`,
    );
  }
  if (outcome.kind === "json-error") {
    throw new ManifestInvalidError(
      `tarball ${filename} package.json is not valid JSON: ${outcome.message}`,
    );
  }
  if (outcome.kind === "shape-invalid") {
    throw new ManifestInvalidError(
      `asset registry "${registryName}" tarball ${filename} package.json failed validation: ${outcome.message}`,
    );
  }
  return { parsed: outcome.parsed, raw: outcome.raw };
}

/**
 * Parse and canonicalize a `name@range` spec into a pin. Throws on
 * unparseable specs or invalid version ranges. Callers that already
 * have a `ToolPackagePin` do not need this helper.
 *
 * A bare `*` is accepted because npm semantics treat it as the
 * any-version range; the resolver then picks whatever the registry
 * advertises as latest at deploy-assembly time. Operators who care
 * about reproducibility of tool-package closures should pin to a
 * concrete range (`^1.2.3`) — `*` lets the closure shift between
 * deployments without any change to the pin.
 */
export function parsePin(spec: string): ToolPackagePin {
  if (spec.length === 0 || spec.trim() !== spec) {
    throw new Error(`unparseable pin spec: ${spec}`);
  }
  const atIdx = spec.startsWith("@") ? spec.indexOf("@", 1) : spec.indexOf("@");
  const name = atIdx === -1 ? spec : spec.slice(0, atIdx);
  const rawRange = atIdx === -1 ? "*" : spec.slice(atIdx + 1);
  if (
    name.length === 0 ||
    name.startsWith(".") ||
    name.startsWith("_") ||
    !isLegalPackageName(name)
  ) {
    throw new Error(`unparseable pin spec: ${spec}`);
  }
  // npm itself rejects uppercase in package names; packuments arrive
  // lowercased, so a mixed-case pin would self-resolve through
  // `topLevelResolved` and then silently fail the sidecar's
  // `${name}@${version}` lookup against the lowercase entry the
  // packument produced. Reject loudly at the boundary rather than
  // lowercasing the input — pin sets that mix cases are a bug in the
  // caller and should surface as such.
  if (name !== name.toLowerCase()) {
    throw new Error(
      `pin name must be lowercase (npm package-name rules): ${name}`,
    );
  }
  const range = rawRange.trim() === "" ? "*" : rawRange.trim();
  if (range !== "*" && semver.validRange(range) === null) {
    throw new Error(`invalid version range for ${name}: ${range}`);
  }
  return { name, version: range };
}
