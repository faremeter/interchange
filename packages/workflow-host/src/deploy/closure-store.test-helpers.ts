// The Node deployment closure store with stand-ins for every closure
// dependency but the apply, so router tests run without a registry.

import path from "node:path";

import type { DeploymentClosureStore } from "./deployment-closure-store";
import {
  createNodeDeploymentClosureStore,
  type NodeDeploymentClosureStoreConfig,
} from "./node-deployment-closure-store";

export type TestClosureApply = NodeDeploymentClosureStoreConfig<
  { os: string; cpu: string },
  ReadonlyMap<string, never>,
  object
>["applyFrozenWorkflowClosure"];

export function createTestClosureStore(
  dataDir: string,
  apply: TestClosureApply = (): never => {
    throw new Error("frozen closure apply was not provided");
  },
): DeploymentClosureStore {
  return createNodeDeploymentClosureStore({
    dataDir,
    createWorkflowCache: () => ({}),
    applyFrozenWorkflowClosure: apply,
    closureCacheMaxBytes: 1_000_000,
    registryMaxTarballBytes: 1_000_000,
    readRegistries: () => new Map<string, never>(),
    resolveHostPlatform: () => ({ os: "linux", cpu: "arm64" }),
    materializeWorkflowAssets: () => Promise.resolve(undefined),
    maxInlineAssetPayloadBytes: 32 * 1024 * 1024,
    sourceAssetGitDir: (gitDirRoot, assetId) => path.join(gitDirRoot, assetId),
  });
}
