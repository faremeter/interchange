// @intx/workflow-host/node -- Node-specific workflow-host adapters: on-disk
// closure opening and process-env child booting. The package root loads none
// of these.

export {
  openNodeWorkflowClosure,
  type OpenNodeWorkflowClosureOpts,
} from "./node-workflow-closure";
export {
  EVENT_CHANNEL_FD,
  runWorkflowChildFromProcessEnv,
  type RunWorkflowChildFromProcessEnvOpts,
} from "./child/from-process-env";
