// The Node sidecar's deployment closure store: source assets, materialized
// closures and the tarball cache they share, all under the sidecar's data dir.

import { stat } from "node:fs/promises";
import { join as pathJoin } from "node:path";

import type {
  SourceRefPin,
  WorkflowSourceAssetMount,
} from "@intx/types/sidecar";
import { workflowSourceAssetMountPath } from "@intx/types/workflow-sources";

import type { DeploymentClosureStore } from "./deployment-closure-store";
import { removeTree } from "./remove-tree";

/**
 * What the Node closure store lays closures out with. The booting process
 * passes the tool-packaging implementations; a test passes stubs so the
 * deploy and restore paths run without a live registry.
 */
export interface NodeDeploymentClosureStoreConfig<
  THost,
  TRegistries,
  TCache extends object,
> {
  /**
   * The sidecar data dir the closures, the source stores and the tarball
   * cache live under.
   */
  readonly dataDir: string;
  /** Create the closure cache shared by all deployments on this sidecar. */
  readonly createWorkflowCache: (args: {
    rootDir: string;
    maxBytes: number;
  }) => TCache;
  /**
   * Materialize a source-ref deployment's frozen closure without evaluating
   * it: the workflow child is the only process that runs the workflow's
   * code.
   */
  readonly applyFrozenWorkflowClosure: (args: {
    readonly source: SourceRefPin["source"];
    readonly closure: SourceRefPin["closure"];
    readonly instanceDir: string;
    readonly cache: TCache;
    readonly registryMaxTarballBytes: number;
    readonly registries: TRegistries;
    readonly host: THost;
    readonly assetRoot: string;
    readonly assetMounts: ReadonlyMap<string, string>;
    readonly gitDirs: ReadonlyMap<string, string>;
  }) => Promise<{
    readonly packageDir: string;
  }>;
  /** On-disk size cap of the tarball cache closure applies share. */
  readonly closureCacheMaxBytes: number;
  /** Size cap of one registry tarball a closure apply downloads. */
  readonly registryMaxTarballBytes: number;
  /** Registry table the closure apply selects optional dependencies against. */
  readonly readRegistries: () => TRegistries;
  /** Platform pair the closure apply selects optional dependencies with. */
  readonly resolveHostPlatform: () => THost;
  /**
   * Check a frame's inline source assets out into the durable stores the
   * closure materializes from.
   */
  readonly materializeWorkflowAssets: (args: {
    assets: readonly WorkflowSourceAssetMount[];
    closure: SourceRefPin["closure"];
    assetRoot: string;
    gitDirRoot: string;
    maxAssetPayloadBytes: number;
  }) => Promise<unknown>;
  /** Cap on the total inline source-asset payload of one frame. */
  readonly maxInlineAssetPayloadBytes: number;
  /** Absolute git directory a source-format asset is indexed into. */
  readonly sourceAssetGitDir: (gitDirRoot: string, assetId: string) => string;
}

/**
 * The durable per-deployment store the sidecar checks a source-ref deployment's
 * source assets out into. A SIBLING of the closure instance dir, not a child:
 * `materialize` reclaims the closure dir on every apply and restore, but never
 * this store, so the checked-out assets survive a restart and
 * re-materialization needs no re-delivery. The store is reclaimed on redeploy
 * (`storeAssets`) and on undeploy (`remove`).
 */
function deploymentSourceAssetRoot(
  dataDir: string,
  deploymentId: string,
): string {
  return pathJoin(dataDir, "workflow-definition-sources", deploymentId);
}

/**
 * The durable indexed-`.git` store root a pinned deployment's source-format
 * asset entries are checked out from. Sibling of the plain-file source store;
 * both survive restart so re-materialization needs no re-delivery.
 */
function deploymentSourceGitRoot(
  dataDir: string,
  deploymentId: string,
): string {
  return pathJoin(dataDir, "workflow-definition-source-gits", deploymentId);
}

/**
 * The `assetId -> mountPath` map a pinned closure's TARBALL `kind:"asset"`
 * entries resolve against, derived purely from the pin (via the shared
 * mount-path helper) so deploy and restore agree without the frame's delivered
 * assets. Source-format entries resolve through `deriveSourceGitDirs` instead.
 */
function deriveSourceAssetMounts(pin: SourceRefPin): Map<string, string> {
  const mounts = new Map<string, string>();
  for (const entry of pin.closure.entries) {
    if (
      entry.source.kind === "asset" &&
      entry.source.package.format === "tarball"
    ) {
      mounts.set(
        entry.source.assetId,
        workflowSourceAssetMountPath(entry.source.assetId),
      );
    }
  }
  return mounts;
}

/**
 * The `assetId -> gitDir` map a pinned closure's SOURCE `kind:"asset"` entries
 * check subtrees out of, derived purely from the pin so deploy and restore
 * agree without re-delivery.
 */
function deriveSourceGitDirs(
  pin: SourceRefPin,
  gitRoot: string,
  sourceAssetGitDir: (gitDirRoot: string, assetId: string) => string,
): Map<string, string> {
  const gitDirs = new Map<string, string>();
  for (const entry of pin.closure.entries) {
    if (
      entry.source.kind === "asset" &&
      entry.source.package.format === "source"
    ) {
      gitDirs.set(
        entry.source.assetId,
        sourceAssetGitDir(gitRoot, entry.source.assetId),
      );
    }
  }
  return gitDirs;
}

async function isExistingDir(dir: string): Promise<boolean> {
  try {
    return (await stat(dir)).isDirectory();
  } catch (err) {
    if (err instanceof Error && "code" in err && err.code === "ENOENT") {
      return false;
    }
    throw err;
  }
}

/**
 * Resolve the durable source-asset store root and `assetId -> mountPath` map a
 * pinned deployment materializes its `kind:"asset"` closure entries from,
 * asserting every referenced asset's mount directory is present on disk. This
 * is a cheap early gate for a missing checkout; closure materialization still
 * SRI-verifies each tarball's bytes. Derived purely from the pin, so the
 * deploy path and the boot-time restore path (which has only the pin, no
 * re-delivery) resolve the identical mounts. A missing mount is a broken
 * deployment that cannot run without it, so it fails loud rather than
 * materializing against an absent store.
 */
export async function resolveDeploymentAssetMounts(
  dataDir: string,
  deploymentId: string,
  pin: SourceRefPin,
  sourceAssetGitDir: (gitDirRoot: string, assetId: string) => string,
): Promise<{
  assetRoot: string;
  assetMounts: ReadonlyMap<string, string>;
  gitDirs: ReadonlyMap<string, string>;
}> {
  const assetRoot = deploymentSourceAssetRoot(dataDir, deploymentId);
  const assetMounts = deriveSourceAssetMounts(pin);
  for (const [assetId, mountPath] of assetMounts) {
    const mountDir = pathJoin(assetRoot, mountPath);
    if (!(await isExistingDir(mountDir))) {
      throw new Error(
        `resolveDeploymentAssetMounts: source asset ${JSON.stringify(assetId)} for deployment ${deploymentId} is not present in the durable store at ${mountDir}; the deployment cannot run without it`,
      );
    }
  }
  const gitRoot = deploymentSourceGitRoot(dataDir, deploymentId);
  const gitDirs = deriveSourceGitDirs(pin, gitRoot, sourceAssetGitDir);
  for (const [assetId, gitDir] of gitDirs) {
    if (!(await isExistingDir(gitDir))) {
      throw new Error(
        `resolveDeploymentAssetMounts: source asset ${JSON.stringify(assetId)} for deployment ${deploymentId} has no indexed git store at ${gitDir}; the deployment cannot run without it`,
      );
    }
  }
  return { assetRoot, assetMounts, gitDirs };
}

/**
 * Keep each deployment's closure in
 * `<dataDir>/workflow-definition-closures/<deploymentId>`, laid out as the
 * package directory the Node workflow child opens, which is the closure
 * reference `materialize` returns. Its source assets live in the sibling
 * plain-file and indexed git stores.
 *
 * `materialize` relies on `applyFrozenWorkflowClosure` to clear the
 * closure's `instanceDir` before writing. `deploymentId` is deterministic per
 * agent address, so a redeploy or a boot-restore reuses the same dir; a prior
 * soft-failed deploy or a dead prior process can leave it half-materialized.
 * Clearing it is safe only because no live reader holds the dir when this
 * runs -- a precondition each caller establishes and notes at its call site.
 */
export function createNodeDeploymentClosureStore<
  THost,
  TRegistries,
  TCache extends object,
>(
  config: NodeDeploymentClosureStoreConfig<THost, TRegistries, TCache>,
): DeploymentClosureStore {
  const { dataDir } = config;
  // Deploys for different addresses apply closures concurrently, and the
  // cache's in-use count protects an extraction from eviction only among
  // callers of one instance, so every apply shares this one.
  let sharedClosureCache: TCache | undefined;
  const closureCache = (): TCache =>
    (sharedClosureCache ??= config.createWorkflowCache({
      rootDir: pathJoin(dataDir, "workflow-definition-closure-cache"),
      maxBytes: config.closureCacheMaxBytes,
    }));
  const closureDir = (deploymentId: string): string =>
    pathJoin(dataDir, "workflow-definition-closures", deploymentId);

  return {
    async storeAssets(deploymentId, { assets, closure }) {
      const assetRoot = deploymentSourceAssetRoot(dataDir, deploymentId);
      const gitDirRoot = deploymentSourceGitRoot(dataDir, deploymentId);
      await removeTree(assetRoot);
      await removeTree(gitDirRoot);
      if (assets.length === 0) return;
      await config.materializeWorkflowAssets({
        assets,
        closure,
        assetRoot,
        gitDirRoot,
        maxAssetPayloadBytes: config.maxInlineAssetPayloadBytes,
      });
    },
    async materialize(deploymentId, pin) {
      // Tarball `kind:"asset"` entries read from the durable plain-file
      // store; a source-format entry checks its subtree out of the durable
      // indexed git store. Deriving and asserting both from the pin alone is
      // what makes this symmetric on deploy and restore.
      const { assetRoot, assetMounts, gitDirs } =
        await resolveDeploymentAssetMounts(
          dataDir,
          deploymentId,
          pin,
          config.sourceAssetGitDir,
        );
      const applied = await config.applyFrozenWorkflowClosure({
        source: pin.source,
        closure: pin.closure,
        instanceDir: closureDir(deploymentId),
        cache: closureCache(),
        registryMaxTarballBytes: config.registryMaxTarballBytes,
        registries: config.readRegistries(),
        host: config.resolveHostPlatform(),
        assetRoot,
        assetMounts,
        gitDirs,
      });
      return { closureRef: applied.packageDir };
    },
    async remove(deploymentId) {
      // Each part is removed even when one before it fails, so a retry has
      // as little as possible left to do.
      const parts: [string, string][] = [
        ["closure", closureDir(deploymentId)],
        ["source assets", deploymentSourceAssetRoot(dataDir, deploymentId)],
        ["source repository", deploymentSourceGitRoot(dataDir, deploymentId)],
      ];
      const failures: { part: string; cause: unknown }[] = [];
      for (const [part, dir] of parts) {
        try {
          await removeTree(dir);
        } catch (cause) {
          failures.push({ part, cause });
        }
      }
      if (failures.length === 0) return;
      throw new Error(
        failures
          .map(
            ({ part, cause }) =>
              `${part}: ${cause instanceof Error ? cause.message : String(cause)}`,
          )
          .join("; "),
        { cause: new AggregateError(failures.map(({ cause }) => cause)) },
      );
    },
  };
}
