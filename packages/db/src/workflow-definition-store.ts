import { and, eq, ne, or } from "drizzle-orm";

import { GrantWalkSnapshot, type CredentialBinding } from "@intx/types";

import type { DBExecutor } from "./client";
import {
  workflowDefinition,
  workflowDefinitionVersion,
} from "./schema/workflow-definitions";
import {
  parseWorkflowDefinitionRow,
  parseWorkflowDefinitionVersionRow,
} from "./parse-row";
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
 * a version row, since a definition can have several with different grants;
 * `null` means the deployment has no snapshot and the caller fails closed.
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

/**
 * Record that a deployment uses this definition version: the definition is
 * deployed and the version is its current one. Call it in the transaction that
 * creates the deployment.
 */
export async function recordWorkflowDefinitionDeployed(
  tx: DBExecutor,
  args: { definitionId: string; definitionVersionId: string },
): Promise<void> {
  const [row] = await tx
    .select({ version: workflowDefinitionVersion.version })
    .from(workflowDefinitionVersion)
    .where(
      and(
        eq(workflowDefinitionVersion.id, args.definitionVersionId),
        eq(workflowDefinitionVersion.definitionId, args.definitionId),
      ),
    );
  if (row === undefined) {
    throw new Error(
      `Workflow definition ${args.definitionId} has no version ${args.definitionVersionId}`,
    );
  }
  const changed = await tx
    .update(workflowDefinition)
    .set({
      status: "deployed",
      currentVersion: row.version,
      updatedAt: new Date(),
    })
    .where(
      and(
        eq(workflowDefinition.id, args.definitionId),
        or(
          ne(workflowDefinition.status, "deployed"),
          ne(workflowDefinition.currentVersion, row.version),
        ),
      ),
    )
    .returning({ id: workflowDefinition.id });
  if (changed.length === 0) return;
  // Only after the definition row, whose lock keeps two concurrent deployments
  // from leaving two versions active.
  await tx
    .update(workflowDefinitionVersion)
    .set({ status: "inactive" })
    .where(
      and(
        eq(workflowDefinitionVersion.definitionId, args.definitionId),
        eq(workflowDefinitionVersion.status, "active"),
        ne(workflowDefinitionVersion.version, row.version),
      ),
    );
  await tx
    .update(workflowDefinitionVersion)
    .set({ status: "active" })
    .where(eq(workflowDefinitionVersion.id, args.definitionVersionId));
}

/** A definition version and everything the probe that reported it asked for. */
export type ProbedWorkflowDefinitionVersion = {
  readonly id: string;
  readonly definitionId: string;
  readonly assetId: string;
  readonly wireHash: string;
  readonly version: string;
  readonly grantSnapshot: GrantWalkSnapshot;
  readonly credentialBindings: readonly CredentialBinding[];
  readonly hubConsumers: readonly string[];
  readonly createdAt: Date;
};

/**
 * A version a probe reported, or null when the tenant has none with this id. A
 * version no probe has filled in, or whose definition was saved before the Hub
 * recorded who gets a Hub token, counts as none: it could not be reviewed in
 * full.
 */
export async function loadProbedDefinitionVersion(
  db: DBExecutor,
  tenantId: string,
  definitionVersionId: string,
): Promise<ProbedWorkflowDefinitionVersion | null> {
  const [row] = await db
    .select({
      definition: workflowDefinition,
      version: workflowDefinitionVersion,
    })
    .from(workflowDefinitionVersion)
    .innerJoin(
      workflowDefinition,
      eq(workflowDefinition.id, workflowDefinitionVersion.definitionId),
    )
    .where(
      and(
        eq(workflowDefinitionVersion.id, definitionVersionId),
        eq(workflowDefinition.tenantId, tenantId),
      ),
    );
  if (row === undefined) return null;
  const definition = parseWorkflowDefinitionRow(row.definition);
  const version = parseWorkflowDefinitionVersionRow(row.version);
  if (
    definition.assetId === null ||
    definition.wireHash === null ||
    definition.credentialBindings === null ||
    definition.hubConsumers === null ||
    version.grantSnapshot === null
  ) {
    return null;
  }
  return {
    id: version.id,
    definitionId: definition.id,
    assetId: definition.assetId,
    wireHash: definition.wireHash,
    version: version.version,
    grantSnapshot: version.grantSnapshot,
    credentialBindings: definition.credentialBindings,
    hubConsumers: definition.hubConsumers,
    createdAt: version.createdAt,
  };
}
