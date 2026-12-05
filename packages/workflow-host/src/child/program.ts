// @intx/workflow-host/child -- the child process entry and substrate factory.
//
// Boots the workflow child from its process environment and builds its substrate.
// The host supplies the storage runtime and the workspace hooks;
// createNodeSidecarSubstrateFactory supplies Node's.
// The package barrel does not load this entry.

export {
  SIDECAR_SUBSTRATE_CONFIG_KEYS,
  createSidecarSubstrateFactory,
  stepWorkspaceDir,
  type HostWorkspaces,
  type SidecarSubstrateFactoryDeps,
} from "./substrate-factory";
export type {
  RunSubstrateEnv,
  SidecarBootSubstrateEnv,
} from "./substrate-factory";
export type { StepToolRuntime } from "./step-tools";
export { createNodeSidecarSubstrateFactory } from "./node-substrate-factory";

export { runWorkflowChildFromProcessEnv } from "./from-process-env";
export {
  UnreadableClosureDependencyError,
  type ClosureEntry,
  type ClosurePackage,
  type WorkflowClosure,
  type WorkflowRootManifest,
} from "../workflow-closure";
