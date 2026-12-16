import { eq } from "drizzle-orm";

import {
  beginWorkflowHistoryDrain,
  deactivateRunPrincipals,
  expireDeploymentApprovals,
  expireRunApprovals,
  type DBExecutor,
  type WorkflowRunStore,
} from "@intx/db";
import { sidecarAllocation, workflowRun } from "@intx/db/schema";

import { getWorkflowRunEndedAt } from "./workflow-run-ended-at";

export type TerminalProjectionAnchor = {
  id: string;
  tenantId: string;
  definitionId: string;
  createdAt: Date;
};

/**
 * `projected` and `settled` both leave the row reflecting accepted history;
 * `foreign` means the run id belongs to another deployment and was ignored.
 * Every outcome is a final decision for the event.
 */
export type TerminalProjectionOutcome = "projected" | "settled" | "foreign";

/**
 * Project one accepted terminal event onto its `workflow_run` row. Pack
 * ingestion and lifecycle recovery both settle runs through this, so a run's
 * status, end time, principal, and approvals follow the same rules on either
 * path.
 */
export async function projectTerminalRun(
  tx: DBExecutor,
  runs: WorkflowRunStore,
  args: {
    anchor: TerminalProjectionAnchor;
    runId: string;
    status: "completed" | "failed" | "cancelled";
    terminalEvent: unknown;
    now: Date;
  },
): Promise<TerminalProjectionOutcome> {
  const { anchor, runId, status, terminalEvent, now } = args;
  // A run's end expires approvals, the anchor's those of the whole
  // deployment. It takes the deployment's allocation row first, as every
  // other path that ends a run or decides an approval does: none of them
  // then runs beside it, and their row locks cannot cross with its own.
  await tx
    .select({ id: sidecarAllocation.id })
    .from(sidecarAllocation)
    .where(eq(sidecarAllocation.anchorRunId, anchor.id))
    .for("update");
  // Lazily anchor the run before settling it. An internal run that parks only
  // on a plain signal gate never reaches `registerSignalCorrelation`, the sole
  // other path that mints an internal run row, so its terminal event can be the
  // first the hub sees of the run. A never-minted row is ordinary bookkeeping,
  // not a deployment-boundary violation, so mint it here against this
  // deployment's anchor rather than letting the ownership guard below mistake
  // absence for foreignness. The insert no-ops when any row already exists,
  // which keeps that guard authoritative for a row that exists and anchors
  // elsewhere. The principal is null: an internal run inherits its
  // deployment's grants and has none of its own.
  //
  // The mint necessarily precedes the ownership guard, so an id the hub has
  // never seen is claimed under THIS anchor before anything establishes it
  // belongs here. That ordering is required -- the guard reads the row the mint
  // may have to create -- and it is bounded rather than unbounded: internal run
  // ids are supplied by the sidecar and accepted verbatim, so the value is
  // caller-influenced, but it is a different population from the anchor ids
  // the hub mints itself, and nothing resolves an internal id without also
  // constraining the anchor or the tenant. The insert cannot take a row away
  // from another deployment; the worst it does is create one for an id that
  // deployment would otherwise have created later.
  //
  // A row minted here may be written long after the run ended, so it starts
  // at the terminal event's time rather than now; otherwise the end time
  // below would be clamped forward to the mint.
  await runs.createIfAbsent(
    {
      id: runId,
      anchorRunId: anchor.id,
      definitionId: anchor.definitionId,
      tenantId: anchor.tenantId,
      principalId: null,
      status: "running",
      createdAt: getWorkflowRunEndedAt(terminalEvent, anchor.createdAt, now),
    },
    tx,
  );
  const [ownedRun] = await tx
    .select({
      anchorRunId: workflowRun.anchorRunId,
      createdAt: workflowRun.createdAt,
    })
    .from(workflowRun)
    .where(eq(workflowRun.id, runId))
    .limit(1);
  if (ownedRun?.anchorRunId !== anchor.id) return "foreign";
  const endedAt = getWorkflowRunEndedAt(terminalEvent, ownedRun.createdAt, now);
  const won = await runs.markTerminal(runId, status, endedAt, tx);
  // The row exists (the mint above guarantees it) and belongs to this
  // deployment (the guard above), so no live row matched only because the run
  // is already terminal. Leave its settled status and `endedAt` alone.
  if (won === null) return "settled";
  // Deactivate the run's own principal, found by its run reference, so a
  // principal its run has not linked yet is deactivated too. Internal,
  // workflow-spawned runs have no principal and inherit the deployment's
  // grants, so there is nothing to deactivate. Deactivation is gated on
  // winning the flip -- the single claim point -- not on the principal's own
  // status.
  await deactivateRunPrincipals(tx, anchor.tenantId, [runId], now);
  // The anchor's end stops every run of the deployment from taking a
  // decision. It came from the deployment's own history, so the copy that
  // wrote it can still push what it writes after it, such as the receipt of
  // the mail the run handled, until the history closes; a later pack can
  // also settle a run the anchor's end left live.
  if (runId === anchor.id) {
    await expireDeploymentApprovals(tx, anchor.id, now);
    await beginWorkflowHistoryDrain(tx, anchor.id, now);
  } else await expireRunApprovals(tx, anchor.id, [runId], now);
  return "projected";
}
