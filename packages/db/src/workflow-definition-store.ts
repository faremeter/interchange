import { and, eq } from "drizzle-orm";

import { GrantWalkSnapshot } from "@intx/types";

import type { DBExecutor } from "./client";
import { workflowDefinition } from "./schema/workflow-definitions";
import { workflowRunLaunchSpec } from "./schema/workflow-run-launch-spec";

/**
 * The selector that keys a workflow definition's identity: the asset it
 * projects and the content hash of its wire projection. A single asset backs
 * many definitions distinguished by their wire hash, so both fields are
 * required to name exactly one definition.
 */
export type WorkflowDefinitionSelector = {
  assetId: string;
  wireHash: string;
};

/**
 * The definition a selector names, or null when no definition has been folded
 * for that `(assetId, wireHash)` pair. This is the single expression of the
 * deployment -> definition mapping (a deployment names its asset and wire hash);
 * the run backfill and the native-run insert sites both resolve through it.
 * Null on a miss is deliberate, not an error: a deployment whose selector the
 * run-once fold never covered has no definition yet, and its runs anchor on
 * `runId` until that gap closes.
 */
export async function resolveDefinitionIdForAsset(
  db: DBExecutor,
  selector: WorkflowDefinitionSelector,
): Promise<string | null> {
  const row = await db
    .select({ id: workflowDefinition.id })
    .from(workflowDefinition)
    .where(
      and(
        eq(workflowDefinition.assetId, selector.assetId),
        eq(workflowDefinition.wireHash, selector.wireHash),
      ),
    )
    .limit(1)
    .then((rows) => rows[0]);
  return row?.id ?? null;
}

/**
 * Read the immutable grant shape chosen by this deployment. Never falls back to
 * the shared version row, which a later approval overwrites; `null` means the
 * deployment has no snapshot and the caller fails closed.
 */
export async function loadDeploymentGrantSnapshot(
  db: DBExecutor,
  anchorRunId: string,
): Promise<GrantWalkSnapshot | null> {
  const [row] = await db
    .select({ snapshot: workflowRunLaunchSpec.grantSnapshot })
    .from(workflowRunLaunchSpec)
    .where(eq(workflowRunLaunchSpec.anchorRunId, anchorRunId))
    .limit(1);
  return row?.snapshot == null ? null : GrantWalkSnapshot.assert(row.snapshot);
}
