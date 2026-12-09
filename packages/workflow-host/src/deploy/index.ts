// @intx/workflow-host/deploy -- the sidecar deploy program.
//
// Stages a workflow deployment onto a supervised workflow-process child.
// `createSidecarWorkflowRuntime` builds the deploy router together with the
// inbound routers, the workflow-run pack push and restore, and the address
// routing a hub link needs. The host that boots this program supplies the
// closure store and child spawner; a Node sidecar takes its implementations
// from `@intx/workflow-host/deploy/node`. The workflow child does not load
// this entry.
export {
  createSidecarDeployRouter,
  createSidecarWorkflowSupervisor,
  type SidecarDeployRouter,
  type SidecarDeployRouterDeps,
} from "./workflow-host-wiring";
export {
  createSidecarWorkflowRuntime,
  type SidecarWorkflowLink,
  type SidecarWorkflowRuntime,
  type SidecarWorkflowRuntimeOptions,
} from "./sidecar-workflow-runtime";
export type { DeploymentClosureStore } from "./deployment-closure-store";
export type { DispatchDiagnostics } from "../supervisor/types";
export {
  formatDispatchLegLine,
  formatDispatchRoundtripLine,
  parseDispatchTimingLine,
  type DispatchTimingLine,
} from "../supervisor/dispatch-timing-lines";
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
