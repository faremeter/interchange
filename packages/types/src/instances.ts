import { type } from "arktype";
import { grantEffects } from "./grants";
import { ApprovalResponse } from "./approvals";
import { SessionStatus } from "./sessions";

const Effect = type.enumerated(...grantEffects);

export const workflowRunStatuses = [
  "deployed",
  "running",
  "updating",
  "error",
  "stopped",
] as const;
export type WorkflowRunStatus = (typeof workflowRunStatuses)[number];

const WorkflowRunStatusType = type.enumerated(...workflowRunStatuses);

export const WorkflowRunResponse = type({
  id: "string",
  definitionId: "string",
  definitionName: "string",
  tenantId: "string",
  address: "string",
  status: WorkflowRunStatusType.describe(
    "Lifecycle state of this run: `deployed` (provisioned on a sidecar, not yet started), `running` (started and serving), `updating` (rolling to a new definition version), `error` (launch or runtime failure), or `stopped` (undeployed).",
  ),
  "publicKey?": "string | null",
  "kernelId?": "string | null",
  "sidecarId?": "string | null",
  createdAt: "string",
  updatedAt: "string",
  "endedAt?": "string | null",
  "failureCode?": type("string | null").describe(
    "Why the Hub failed this run's deployment, such as `sidecar_connect_failed`; null for a run the Hub did not fail.",
  ),
  "failureMessage?": type("string | null").describe(
    "The detail of `failureCode`, such as the error the sidecar reported.",
  ),
  "runtimeStatus?": SessionStatus.get("status").describe(
    "Runtime operational state of the live run: `idle` (ready), `busy` (processing a turn), or `waiting_approval` (blocked on an interactive approval before a tool call can proceed). Present only on the run detail, and only while the Hub tracks the run's events.",
  ),
});

// A single committed workflow-run event. `type` is the discriminator; `body`
// carries the full per-type payload verbatim (the workflow-run kind handler
// validates the shape at push time, so a reader narrows on the discriminator
// it cares about).
export const WorkflowRunEventResponse = type({
  seq: "number",
  type: "string",
  body: "Record<string, unknown>",
});
export type WorkflowRunEventResponse = typeof WorkflowRunEventResponse.infer;

// The run-event log read response: the run id and its seq-ordered events.
export const WorkflowRunEventsResponse = type({
  runId: "string",
  events: WorkflowRunEventResponse.array(),
});
export type WorkflowRunEventsResponse = typeof WorkflowRunEventsResponse.infer;

export const WorkflowRunHealth = type({
  liveness: "'ok' | 'unhealthy'",
  readiness: "'ok' | 'not_ready' | 'unhealthy'",
  "lastCheckedAt?": "string | null",
});

export const RunAuthorizationGrant = type({
  resource: "string",
  action: "string",
  effect: Effect,
});

export const RunAuthorizationResponse = type({
  runId: "string",
  grants: RunAuthorizationGrant.array().describe(
    "The run's effective authorization floor: each capability the run's principal holds with its resolved effect. A standing 'always' approval mutates the tool's committed grant in place at resolve time (approve-always sets 'allow', reject-always sets 'deny'), so a standing-resolved tool reads that effect directly. An approve-always on a tool the run's delegator no longer allows removes the grant instead, so the tool is not listed. Read straight from the run's committed grants; complete for the source-ref deploy lineage (the shipping pipeline), whose committed grants carry every tool's effect. A pinned-tool deploy's ask floor is injected sidecar-side and is not reflected here.",
  ),
});

export const RunApprovalsResponse = type({
  runId: "string",
  approvals: ApprovalResponse.array().describe(
    "The run's approval decisions, newest first, across every status. A tool an operator turned into a standing allow appears here with scope 'always' and status 'approved'.",
  ),
});
