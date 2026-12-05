// @intx/workflow-host/child/core -- boots the workflow child on any host.
//
// A host that is not a Node process boots the child from here with its own
// channels, closure opener and substrate factory.
// `@intx/workflow-host/child` is the Node process host.

export {
  bootWorkflowChild,
  type BootWorkflowChildOpts,
  type SubstrateFactory,
  type SubstrateFactoryEnv,
} from "./boot-child";
export {
  parseSpawnTimeEnv,
  readSubstrateConfig,
  type SpawnTimeEnv,
} from "./env-bootstrap";
export {
  whenRealmSettled,
  type RunWorkflowChildBindings,
  type RunWorkflowChildResult,
} from "./run-child";
export type { NdjsonReader, NdjsonWriter } from "../ipc/control-sender";
export type { FrameWriter } from "../ipc/event-sender";
export {
  UnreadableClosureDependencyError,
  type ClosureEntry,
  type ClosurePackage,
  type WorkflowClosure,
  type WorkflowClosureOpener,
  type WorkflowRootManifest,
} from "../workflow-closure";
export {
  SIDECAR_SUBSTRATE_CONFIG_KEYS,
  createSidecarSubstrateFactory,
  stepWorkspaceDir,
  type HostWorkspaces,
  type SidecarSubstrateFactoryDeps,
} from "./substrate-factory";
export type { StepToolRuntime } from "./step-tools";
