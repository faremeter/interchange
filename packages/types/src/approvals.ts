import { type } from "arktype";

import "./doc-meta";

export const ApprovalResponse = type({
  id: "string",
  tenantId: "string",
  anchorRunId: type("string").describe(
    "The anchor run the approval originates from. Every approval is raised during a workflow run; there is no launched single agent or agent-definition row behind it.",
  ),
  runId: "string",
  agentAddress: "string",
  correlationId: type("string").describe(
    "Ties the approval to the suspension it resolves. The parked run awaits the control signal keyed by this id.",
  ),
  toolDefinition: type("Record<string, unknown>").describe(
    "The approver-facing tool snapshot (name, description, input schema) captured at suspend time.",
  ),
  toolArguments: "Record<string, unknown>",
  scope: "'once' | 'always' | null",
  status: type(
    "'pending' | 'approved' | 'rejected' | 'timeout' | 'expired'",
  ).describe(
    "An approval is 'expired' when its run stopped waiting on it before it was decided. It cannot be decided while expired, and it is 'pending' again if the run waits on it again.",
  ),
  timeoutAt: type("string | null").describe(
    "Deadline after which the approval expires. Null records a hold-indefinitely approval with no deadline.",
  ),
  resolvedAt: "string | null",
  createdAt: "string",
  updatedAt: "string",
});

export const ApproveAction = type({
  scope: type("'once' | 'always'").configure({
    doc: "`once` allows only the suspended call. `always` also records a standing approval, so the run does not ask again for the same tool.",
  }),
});

export const RejectAction = type({
  // Optional so a plain one-time rejection (the default) stays a bare body.
  // Scope 'always' records a standing rejection: the tool's ask gate is set to
  // a standing deny for the run, so it is blocked without asking again.
  "scope?": "'once' | 'always'",
  "message?": "string",
});
