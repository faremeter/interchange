import { and, eq } from "drizzle-orm";

import {
  GrantWalkSnapshot,
  type GrantRequirement,
  type SidecarCustodian,
} from "@intx/types";

import type { DBExecutor } from "./client";
import {
  asset,
  sidecar,
  workflowDefinition,
  workflowRun,
  workflowRunLaunchSpec,
} from "./schema";

/** Work a sidecar may be asked to run. */
export type SidecarWork = {
  readonly tenantId: string;
  /** Who deployed it. */
  readonly principalId: string;
  /**
   * The creator whose authority its grant requirements delegate, null when
   * that creator is unknown. Absent when they delegate no creator authority.
   */
  readonly delegatedCreatorId?: string | null;
};

export function sidecarCustodian(row: {
  readonly custodianTenantId: string | null;
  readonly custodianPrincipalId: string | null;
}): SidecarCustodian {
  if (row.custodianTenantId === null) return { kind: "operator" };
  if (row.custodianPrincipalId === null) {
    return { kind: "tenant", tenantId: row.custodianTenantId };
  }
  return {
    kind: "principal",
    tenantId: row.custodianTenantId,
    principalId: row.custodianPrincipalId,
  };
}

export function describeCustodian(custodian: SidecarCustodian): string {
  switch (custodian.kind) {
    case "operator":
      return "the operator";
    case "tenant":
      return `tenant ${custodian.tenantId}`;
    case "principal":
      return `principal ${custodian.principalId}`;
  }
}

export async function readSidecarCustodian(
  tx: DBExecutor,
  sidecarId: string,
): Promise<SidecarCustodian> {
  const [row] = await tx
    .select({
      custodianTenantId: sidecar.custodianTenantId,
      custodianPrincipalId: sidecar.custodianPrincipalId,
    })
    .from(sidecar)
    .where(eq(sidecar.id, sidecarId));
  if (row === undefined) throw new Error(`Sidecar ${sidecarId} does not exist`);
  return sidecarCustodian(row);
}

/**
 * Whether a custodian's sidecar may run `work`. Whoever runs the machine can
 * act with all the authority the work holds, so a creator's authority goes
 * only to the creator's own sidecar.
 */
export function custodianMayRun(
  custodian: SidecarCustodian,
  work: SidecarWork,
): boolean {
  switch (custodian.kind) {
    case "operator":
      return true;
    case "tenant":
      return (
        work.tenantId === custodian.tenantId &&
        work.delegatedCreatorId === undefined
      );
    case "principal":
      return (
        work.tenantId === custodian.tenantId &&
        work.principalId === custodian.principalId &&
        (work.delegatedCreatorId === undefined ||
          work.delegatedCreatorId === custodian.principalId)
      );
  }
}

/**
 * The work a deployment puts on a sidecar, or undefined when `anchorRunId`
 * has no launch spec.
 */
export async function readDeploymentWork(
  tx: DBExecutor,
  args: { readonly tenantId: string; readonly anchorRunId: string },
): Promise<SidecarWork | undefined> {
  const [row] = await tx
    .select({
      deployerId: workflowRunLaunchSpec.sourceAuthorityPrincipalId,
      grantSnapshot: workflowRunLaunchSpec.grantSnapshot,
      definitionId: workflowRun.definitionId,
    })
    .from(workflowRunLaunchSpec)
    .innerJoin(
      workflowRun,
      eq(workflowRun.id, workflowRunLaunchSpec.anchorRunId),
    )
    .where(eq(workflowRunLaunchSpec.anchorRunId, args.anchorRunId));
  if (row === undefined) return undefined;
  const work = {
    tenantId: args.tenantId,
    principalId: row.deployerId,
  };
  // Without a snapshot what the work delegates is unknown, so only the
  // operator's sidecars may run it.
  if (row.grantSnapshot == null) return { ...work, delegatedCreatorId: null };
  return {
    ...work,
    ...(await readDelegatedCreator(tx, {
      tenantId: args.tenantId,
      definitionId: row.definitionId,
      requirements: GrantWalkSnapshot.assert(row.grantSnapshot)
        .grantRequirements,
    })),
  };
}

/**
 * Whose authority `requirements` delegate as the creator of the definition's
 * asset, read as the run does when it resolves them.
 */
export async function readDelegatedCreator(
  tx: DBExecutor,
  args: {
    readonly tenantId: string;
    readonly definitionId: string | null;
    readonly requirements: readonly GrantRequirement[];
  },
): Promise<Pick<SidecarWork, "delegatedCreatorId">> {
  if (!args.requirements.some((r) => r.source === "creator")) return {};
  if (args.definitionId === null) return { delegatedCreatorId: null };
  const [row] = await tx
    .select({ creatorPrincipalId: asset.creatorPrincipalId })
    .from(workflowDefinition)
    .innerJoin(
      asset,
      and(
        eq(asset.id, workflowDefinition.assetId),
        eq(asset.tenantId, args.tenantId),
      ),
    )
    .where(eq(workflowDefinition.id, args.definitionId));
  return { delegatedCreatorId: row?.creatorPrincipalId ?? null };
}
