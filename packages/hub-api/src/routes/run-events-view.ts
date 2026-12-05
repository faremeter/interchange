// Shapes a workflow run's committed event into the wire event -- one shaper --
// shared by the deploy/observe surface (`workflows.ts`) and the run-observe
// surface (`runs.ts`), so the two routes cannot drift their contract.

import type { WorkflowRunEventResponse } from "@intx/types";
import type { WorkflowRunEvent } from "@intx/hub-sessions";

export function formatRunEvent(
  event: WorkflowRunEvent,
): WorkflowRunEventResponse {
  return { seq: event.seq, type: event.type, body: event.body };
}
