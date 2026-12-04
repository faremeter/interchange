import { describe, test, expect, beforeEach, afterEach } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import type {
  SourceRefPin,
  WorkflowSourceAssetMount,
} from "@intx/types/sidecar";
import { workflowSourceAssetMountPath } from "@intx/types/workflow-sources";

import {
  createNodeDeploymentClosureStore,
  resolveDeploymentAssetMounts,
  type NodeDeploymentClosureStoreConfig,
} from "./node-deployment-closure-store";

function sourceAssetGitDir(gitDirRoot: string, assetId: string): string {
  return path.join(gitDirRoot, assetId);
}

// The durable source-asset store is what makes an asset-sourced deployment
// survive a restart: the deploy checks the assets out once, and both the deploy
// apply and the boot-time restore re-materialize from the store using mounts
// derived from the pin ALONE (restore has no re-delivery). These tests pin that
// derivation and its fail-loud presence check without spinning up a deployment.

const DEPLOYMENT_ID = "dep-1";

function assetPin(assetIds: readonly string[]): SourceRefPin {
  return {
    source: {
      kind: "asset",
      assetId: assetIds[0] ?? "asset_top",
      package: { format: "tarball" },
    },
    closure: {
      schemaVersion: "1",
      topLevel: [{ name: "@x/wf", version: "1.0.0" }],
      entries: assetIds.map((assetId, i) => ({
        name: i === 0 ? "@x/wf" : `@x/dep-${String(i)}`,
        version: "1.0.0",
        source: {
          kind: "asset",
          assetId,
          package: {
            format: "tarball",
            path: "tarballs/x.tgz",
            integrity: "sha512-placeholder",
          },
        },
      })),
    },
  };
}

// A source-format pin: every member is a `format:"source"` entry backed by one
// asset checked out into the durable indexed-`.git` store. Restore derives the
// `assetId -> gitDir` map from this pin alone.
function sourcePin(
  assetId: string,
  packageDirs: readonly string[],
): SourceRefPin {
  return {
    source: {
      kind: "asset",
      assetId,
      package: { format: "source", commitSha: "commit-abc" },
    },
    closure: {
      schemaVersion: "1",
      topLevel: [{ name: "@x/wf", version: "1.0.0" }],
      entries: packageDirs.map((packageDir, i) => ({
        name: i === 0 ? "@x/wf" : `@x/member-${String(i)}`,
        version: "1.0.0",
        source: {
          kind: "asset",
          assetId,
          package: {
            format: "source",
            commitSha: "commit-abc",
            packageDir,
            treeOid: `tree-${String(i)}`,
          },
        },
      })),
    },
  };
}

function registryPin(): SourceRefPin {
  return {
    source: { kind: "registry", registry: "npmjs" },
    closure: {
      schemaVersion: "1",
      topLevel: [{ name: "@x/wf", version: "1.0.0" }],
      entries: [
        {
          name: "@x/wf",
          version: "1.0.0",
          source: {
            kind: "registry",
            registry: "npmjs",
            integrity: "sha512-placeholder",
          },
        },
      ],
    },
  };
}

let dataDir: string;

beforeEach(async () => {
  dataDir = await fs.mkdtemp(
    path.join(os.tmpdir(), "wf-deploy-source-assets-"),
  );
});

afterEach(async () => {
  await fs.rm(dataDir, { recursive: true, force: true });
});

describe("resolveDeploymentAssetMounts", () => {
  test("derives the pin's mount map when the store is populated", async () => {
    const assetId = "asset_top";
    // Populate the durable store exactly as a deploy checkout would; restore
    // reads only this, deriving the mount from the pin.
    await fs.mkdir(
      path.join(
        dataDir,
        "workflow-definition-sources",
        DEPLOYMENT_ID,
        "source-assets",
        assetId,
      ),
      { recursive: true },
    );

    const { assetRoot, assetMounts } = await resolveDeploymentAssetMounts(
      dataDir,
      DEPLOYMENT_ID,
      assetPin([assetId]),
      sourceAssetGitDir,
    );

    expect(assetRoot).toBe(
      path.join(dataDir, "workflow-definition-sources", DEPLOYMENT_ID),
    );
    expect([...assetMounts]).toEqual([[assetId, `source-assets/${assetId}/`]]);
  });

  test("dedupes many entries backed by one asset into a single mount", async () => {
    const assetId = "asset_top";
    await fs.mkdir(
      path.join(
        dataDir,
        "workflow-definition-sources",
        DEPLOYMENT_ID,
        "source-assets",
        assetId,
      ),
      { recursive: true },
    );
    // Two closure entries, same backing asset.
    const { assetMounts } = await resolveDeploymentAssetMounts(
      dataDir,
      DEPLOYMENT_ID,
      assetPin([assetId, assetId]),
      sourceAssetGitDir,
    );
    expect(assetMounts.size).toBe(1);
  });

  test("fails loud when a pinned asset is absent from the store", async () => {
    await expect(
      resolveDeploymentAssetMounts(
        dataDir,
        DEPLOYMENT_ID,
        assetPin(["asset_missing"]),
        sourceAssetGitDir,
      ),
    ).rejects.toThrow(/is not present in the durable store/);
  });

  test("derives the pin's gitDir map when the durable git store is populated", async () => {
    const assetId = "asset_top";
    // Populate the durable indexed-`.git` store exactly as a deploy checkout
    // would; restore reads only this, deriving the gitDir from the pin. Two
    // members share one backing asset, so both resolve to one gitDir.
    await fs.mkdir(
      path.join(
        dataDir,
        "workflow-definition-source-gits",
        DEPLOYMENT_ID,
        assetId,
      ),
      { recursive: true },
    );

    const { gitDirs, assetMounts } = await resolveDeploymentAssetMounts(
      dataDir,
      DEPLOYMENT_ID,
      sourcePin(assetId, [".", "packages/member-1"]),
      sourceAssetGitDir,
    );

    // No tarball entries, so no plain-file mounts.
    expect(assetMounts.size).toBe(0);
    expect([...gitDirs]).toEqual([
      [
        assetId,
        path.join(
          dataDir,
          "workflow-definition-source-gits",
          DEPLOYMENT_ID,
          assetId,
        ),
      ],
    ]);
  });

  test("fails loud when a source pin's git store is absent", async () => {
    await expect(
      resolveDeploymentAssetMounts(
        dataDir,
        DEPLOYMENT_ID,
        sourcePin("asset_missing", ["."]),
        sourceAssetGitDir,
      ),
    ).rejects.toThrow(/has no indexed git store/);
  });

  test("returns an empty mount map for a registry-sourced pin", async () => {
    const { assetMounts, gitDirs } = await resolveDeploymentAssetMounts(
      dataDir,
      DEPLOYMENT_ID,
      registryPin(),
      sourceAssetGitDir,
    );
    expect(assetMounts.size).toBe(0);
    expect(gitDirs.size).toBe(0);
  });
});

type StoreConfig = NodeDeploymentClosureStoreConfig<
  { os: string; cpu: string },
  ReadonlyMap<string, never>,
  { cache: number }
>;

// The store over `dataDir` with recording stand-ins for the tool-packaging
// operations it runs.
function recordingStore() {
  const applied: Parameters<StoreConfig["applyFrozenWorkflowClosure"]>[0][] =
    [];
  const checkedOut: Parameters<StoreConfig["materializeWorkflowAssets"]>[0][] =
    [];
  let caches = 0;
  const store = createNodeDeploymentClosureStore({
    dataDir,
    createWorkflowCache: () => ({ cache: ++caches }),
    applyFrozenWorkflowClosure: (args) => {
      applied.push(args);
      return Promise.resolve({
        packageDir: path.join(args.instanceDir, "package"),
      });
    },
    closureCacheMaxBytes: 1_000,
    registryMaxTarballBytes: 2_000,
    readRegistries: () => new Map<string, never>(),
    resolveHostPlatform: () => ({ os: "linux", cpu: "arm64" }),
    materializeWorkflowAssets: (args) => {
      checkedOut.push(args);
      return Promise.resolve(undefined);
    },
    maxInlineAssetPayloadBytes: 3_000,
    sourceAssetGitDir,
  });
  return { store, applied, checkedOut };
}

const ASSET: WorkflowSourceAssetMount = {
  assetId: "asset_new",
  mountPath: workflowSourceAssetMountPath("asset_new"),
  pack: "",
  ref: "refs/heads/main",
  commitSha: "commit-abc",
};

function deploymentDir(store: string, deploymentId = DEPLOYMENT_ID): string {
  return path.join(dataDir, store, deploymentId);
}

async function exists(target: string): Promise<boolean> {
  return fs.stat(target).then(
    () => true,
    () => false,
  );
}

describe("createNodeDeploymentClosureStore", () => {
  test("storeAssets replaces the assets kept before and checks the new ones out", async () => {
    const assetRoot = deploymentDir("workflow-definition-sources");
    const gitDirRoot = deploymentDir("workflow-definition-source-gits");
    await fs.mkdir(path.join(assetRoot, "stale"), { recursive: true });
    await fs.mkdir(path.join(gitDirRoot, "stale"), { recursive: true });
    const { store, checkedOut } = recordingStore();
    const pin = assetPin(["asset_new"]);

    await store.storeAssets(DEPLOYMENT_ID, {
      assets: [ASSET],
      closure: pin.closure,
    });

    expect(await exists(path.join(assetRoot, "stale"))).toBe(false);
    expect(await exists(path.join(gitDirRoot, "stale"))).toBe(false);
    expect(checkedOut).toEqual([
      {
        assets: [ASSET],
        closure: pin.closure,
        assetRoot,
        gitDirRoot,
        maxAssetPayloadBytes: 3_000,
      },
    ]);
  });

  test("storeAssets with no assets drops the kept ones and checks nothing out", async () => {
    const assetRoot = deploymentDir("workflow-definition-sources");
    await fs.mkdir(path.join(assetRoot, "stale"), { recursive: true });
    const { store, checkedOut } = recordingStore();

    await store.storeAssets(DEPLOYMENT_ID, {
      assets: [],
      closure: registryPin().closure,
    });

    expect(await exists(assetRoot)).toBe(false);
    expect(checkedOut).toEqual([]);
  });

  test("materialize applies the pin into the deployment's closure dir and returns its package dir", async () => {
    const { store, applied } = recordingStore();
    const pin = registryPin();

    const first = await store.materialize(DEPLOYMENT_ID, pin);
    await store.materialize("dep-2", pin);

    const instanceDir = deploymentDir("workflow-definition-closures");
    expect(first).toEqual({ closureRef: path.join(instanceDir, "package") });
    expect(applied.map((args) => args.instanceDir)).toEqual([
      instanceDir,
      deploymentDir("workflow-definition-closures", "dep-2"),
    ]);
    // Every deployment's apply shares one tarball cache.
    expect(applied.map((args) => args.cache)).toEqual([
      { cache: 1 },
      { cache: 1 },
    ]);
    expect(applied[0]).toMatchObject({
      source: pin.source,
      closure: pin.closure,
      registryMaxTarballBytes: 2_000,
      host: { os: "linux", cpu: "arm64" },
      assetRoot: deploymentDir("workflow-definition-sources"),
    });
  });

  test("materialize refuses a pin whose asset was never kept, before applying it", async () => {
    const { store, applied } = recordingStore();

    await expect(
      store.materialize(DEPLOYMENT_ID, assetPin(["asset_missing"])),
    ).rejects.toThrow(/is not present in the durable store/);
    expect(applied).toEqual([]);
  });

  test("remove deletes the closure and both source stores, and accepts a deployment with none", async () => {
    const dirs = [
      deploymentDir("workflow-definition-closures"),
      deploymentDir("workflow-definition-sources"),
      deploymentDir("workflow-definition-source-gits"),
    ];
    for (const dir of dirs) await fs.mkdir(dir, { recursive: true });
    const { store } = recordingStore();

    await store.remove(DEPLOYMENT_ID);
    await store.remove(DEPLOYMENT_ID);

    for (const dir of dirs) expect(await exists(dir)).toBe(false);
  });

  test("remove keeps going past a part it cannot remove and names every failure", async () => {
    // A file where a store's parent directory belongs fails that part's
    // removal with ENOTDIR, which `force` does not swallow.
    await fs.writeFile(path.join(dataDir, "workflow-definition-closures"), "");
    await fs.writeFile(
      path.join(dataDir, "workflow-definition-source-gits"),
      "",
    );
    const assetRoot = deploymentDir("workflow-definition-sources");
    await fs.mkdir(assetRoot, { recursive: true });
    const { store } = recordingStore();

    const failure: unknown = await store.remove(DEPLOYMENT_ID).then(
      () => undefined,
      (err: unknown) => err,
    );

    expect(await exists(assetRoot)).toBe(false);
    if (!(failure instanceof Error)) {
      throw new Error(`expected remove to fail, got ${String(failure)}`);
    }
    expect(failure.message).toMatch(/^closure: .+; source repository: .+$/);
    expect(failure.cause).toBeInstanceOf(AggregateError);
    if (failure.cause instanceof AggregateError) {
      expect(failure.cause.errors).toHaveLength(2);
    }
  });
});
