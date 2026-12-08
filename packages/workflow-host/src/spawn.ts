// @intx/workflow-host/spawn -- what a host needs to write a workflow child
// spawner: the spawn contract, the event-channel fd, and portable adapters
// from web-stream pipes to the readers the contract carries. A host keeps
// its process-specific code (how it launches, signals, and writes to the
// child) and builds the rest from here.
//
// Types are re-exported with `export type` from their defining modules,
// so this entry adds no runtime edge to the control-channel or
// event-channel modules.

export type { SubprocessHandle, SubprocessSpawner } from "./supervisor/types";
export type { NdjsonReader, NdjsonWriter } from "./ipc/control-sender";
export type { FrameReader } from "./ipc/event-channel";
export { EVENT_CHANNEL_FD } from "./ipc/event-channel-fd";
export {
  frameReaderFromStream,
  ndjsonReaderFromStream,
} from "./ipc/stream-readers";
