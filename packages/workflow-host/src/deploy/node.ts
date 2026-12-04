// @intx/workflow-host/deploy/node -- the Node sidecar's pieces of the deploy
// program: the deployment closure store under the data dir, the host-disk
// remover for a child's state, and the dispatch diagnostics a benchmark run
// reads. `@intx/workflow-host/deploy` loads none of them.

export {
  createNodeDeploymentClosureStore,
  resolveDeploymentAssetMounts,
  type NodeDeploymentClosureStoreConfig,
} from "./node-deployment-closure-store";
export { removeTree } from "./remove-tree";
export { nodeDispatchDiagnostics } from "../supervisor/dispatch-attribution";
