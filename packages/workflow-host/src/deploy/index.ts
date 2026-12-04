// @intx/workflow-host/deploy -- the sidecar deploy program.
//
// Stages a workflow deployment onto a supervised workflow-process child.
// The process that boots this program supplies the closure store, repo-id
// derivation, and the child spawner and binary; a Node sidecar takes its
// implementations from `@intx/workflow-host/deploy/node`. The workflow child
// does not load this entry.
export {
  createSidecarDeployRouter,
  createSidecarWorkflowSupervisor,
  type SidecarDeployRouter,
} from "./workflow-host-wiring";
export type { DeploymentClosureStore } from "./deployment-closure-store";
export type { DispatchDiagnostics } from "../supervisor/types";
export {
  createDeploymentAddressRegistry,
  createMultistepCredentialsRouter,
  createMultistepDrainRouter,
  createMultistepGrantsRouter,
  createMultistepMailRouter,
  createMultistepSignalRouter,
  createWorkflowRunPackClient,
  createWorkflowRunPackPushingRepoStore,
} from "./workflow-run-pack-client";
export { createWorkflowRunPackRestorer } from "./workflow-run-pack-restore";
export { WORKFLOW_RUN_RECORD_FILENAME } from "./workflow-run-record";
