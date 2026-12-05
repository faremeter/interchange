// Shapes a workflow run's routing record into the wire run view -- one shaper,
// one resolver (`findRoutableById`) -- so a run renders through a single path.

import type {
  SessionStatus,
  WorkflowRunResponse,
  WorkflowRunStatus,
} from "@intx/types";
import type { RoutableRecord } from "@intx/hub-sessions";

import { ts } from "../format";

// A workflow run's lifecycle enum differs from the run-view enum the wire
// contract speaks. A `deployed` (pre-trigger) or `running` run is live and maps
// to the wire status of the same name; its terminal states map onto the view
// vocabulary: a clean finish or an operator stop both read as `stopped`, a
// failure as `error`.
export function mapRunStatusToViewStatus(status: string): WorkflowRunStatus {
  switch (status) {
    case "deployed":
      return "deployed";
    case "running":
      return "running";
    case "completed":
      return "stopped";
    case "cancelled":
      return "stopped";
    case "failed":
      return "error";
    default:
      throw new Error(`unmapped workflow_run status "${status}"`);
  }
}

// The record's status in the run-view vocabulary: a run's status mapped onto
// it. Route status guards (a stopped endpoint is gone) through this so a
// terminal run 410s exactly as a stopped run would.
export function viewStatusOf(record: RoutableRecord): WorkflowRunStatus {
  return mapRunStatusToViewStatus(record.status);
}

export function formatRunView(
  record: RoutableRecord,
  definitionName: string,
  runtimeStatus?: SessionStatus["status"],
): typeof WorkflowRunResponse.infer {
  const status = viewStatusOf(record);
  return {
    id: record.id,
    definitionId: record.definitionId,
    definitionName,
    tenantId: record.tenantId,
    address: record.address,
    status,
    publicKey: record.publicKey ?? null,
    kernelId: record.kernelId ?? null,
    sidecarId: record.sidecarId ?? null,
    createdAt: ts(record.createdAt),
    updatedAt: ts(record.updatedAt),
    endedAt: record.endedAt ? ts(record.endedAt) : null,
    failureCode: record.failureCode,
    failureMessage: record.failureMessage,
    ...(runtimeStatus !== undefined ? { runtimeStatus } : {}),
  };
}
