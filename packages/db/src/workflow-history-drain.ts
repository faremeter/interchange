import { and, eq, isNull, sql, type SQL } from "drizzle-orm";

import type { DBExecutor } from "./client";
import { sidecarAllocation } from "./schema/sidecar-allocation";

/**
 * How long the Hub waits for history a copy committed after its deployment
 * ended before it goes on without it: for a copy that stopped on its own, and
 * for one whose history drains after its anchor run ended.
 */
export const WORKFLOW_HISTORY_WAIT_MS = 60_000;

type DrainColumns = Pick<
  typeof sidecarAllocation.$inferSelect,
  | "status"
  | "generation"
  | "historyDrainingGeneration"
  | "historyDrainingSince"
  | "historyClosedGeneration"
>;

/**
 * Where a deployment's history stands after its anchor run ended. `none`: no
 * drain began at the allocation's generation, because the Hub decided the
 * end itself, the drain closed, or the copy changed. `open`: the end came from
 * the history itself and the allocated copy at that generation can still push
 * for up to `WORKFLOW_HISTORY_WAIT_MS`. `expired`: that wait has passed and
 * nothing closed the drain; the Hub takes no more of the copy's history.
 */
export function workflowHistoryDrain(
  allocation: DrainColumns,
  now: Date,
): "none" | "open" | "expired" {
  if (
    allocation.status !== "allocated" ||
    allocation.historyDrainingGeneration !== allocation.generation ||
    allocation.historyDrainingSince === null ||
    allocation.historyClosedGeneration === allocation.generation
  )
    return "none";
  return now.getTime() - allocation.historyDrainingSince.getTime() <
    WORKFLOW_HISTORY_WAIT_MS
    ? "open"
    : "expired";
}

/** Whether the Hub still takes the deployment's history after its end. */
export function isWorkflowHistoryDraining(
  allocation: DrainColumns,
  now: Date,
): boolean {
  return workflowHistoryDrain(allocation, now) === "open";
}

/**
 * `isWorkflowHistoryDraining` over the `sidecar_allocation` row in scope, at
 * `now` from the same clock that began the drain.
 */
export function workflowHistoryDraining(now: Date): SQL {
  const cutoff = new Date(now.getTime() - WORKFLOW_HISTORY_WAIT_MS);
  return sql`(${sidecarAllocation.status} = 'allocated' and ${sidecarAllocation.historyDrainingGeneration} = ${sidecarAllocation.generation} and ${sidecarAllocation.historyClosedGeneration} is distinct from ${sidecarAllocation.generation} and ${sidecarAllocation.historyDrainingSince} > ${sql.param(cutoff, sidecarAllocation.historyDrainingSince)})`;
}

/**
 * Start the drain of a deployment's history at its allocation's current
 * generation, once the Hub has accepted the anchor run's end from that
 * history. A drain that already began is left as it is.
 */
export async function beginWorkflowHistoryDrain(
  tx: DBExecutor,
  anchorRunId: string,
  now: Date,
): Promise<void> {
  await tx
    .update(sidecarAllocation)
    .set({
      historyDrainingGeneration: sql`${sidecarAllocation.generation}`,
      historyDrainingSince: now,
    })
    .where(
      and(
        eq(sidecarAllocation.anchorRunId, anchorRunId),
        isNull(sidecarAllocation.historyDrainingGeneration),
      ),
    );
}

/** Close a draining history at `generation`; the Hub then takes no pack. */
export async function closeWorkflowHistory(
  tx: DBExecutor,
  allocationId: string,
  generation: number,
): Promise<void> {
  await tx
    .update(sidecarAllocation)
    .set({ historyClosedGeneration: generation })
    .where(
      and(
        eq(sidecarAllocation.id, allocationId),
        eq(sidecarAllocation.historyDrainingGeneration, generation),
      ),
    );
}
