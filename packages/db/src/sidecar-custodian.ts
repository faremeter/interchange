import { and, eq } from "drizzle-orm";

import {
  GrantWalkSnapshot,
  registeredSidecarHint,
  type GrantRequirement,
  type SidecarCustodian,
} from "@intx/types";

import type { DBExecutor } from "./client";
import {
  asset,
  principal,
  sidecar,
  workflowDefinition,
  workflowProbe,
  workflowRun,
  workflowRunLaunchSpec,
} from "./schema";

/** Work a sidecar may be asked to run. */
export type SidecarWork = {
  readonly tenantId: string;
  /**
   * Whom it is for: the person a deployment on registered sidecars acts
   * for, otherwise its deployer.
   */
  readonly principalId: string;
  /**
   * The creator whose authority its grant requirements delegate, null when
   * that creator is unknown. Absent when they delegate no creator authority.
   */
  readonly delegatedCreatorId?: string | null;
  /** Whether a tenant's sidecar had this work, or the run that deployed it. */
  readonly tenantSidecarsOnly: boolean;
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
 * only to the creator's own sidecar. They can also change the work's history
 * and deploy with its token, so work a tenant's sidecar had never goes to a
 * person's own machine.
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
        !work.tenantSidecarsOnly &&
        work.tenantId === custodian.tenantId &&
        work.principalId === custodian.principalId &&
        (work.delegatedCreatorId === undefined ||
          work.delegatedCreatorId === custodian.principalId)
      );
  }
}

/** Whether any registered sidecar may run `work`. */
export function registeredSidecarMayRun(work: SidecarWork): boolean {
  const { tenantId, principalId } = work;
  return (
    custodianMayRun({ kind: "principal", tenantId, principalId }, work) ||
    custodianMayRun({ kind: "tenant", tenantId }, work)
  );
}

/**
 * Whom a deployment is placed for: the person it acts for on registered
 * sidecars, otherwise its deployer. A run on registered sidecars may deploy
 * elsewhere, which still acts for that person, but whoever runs its machine
 * chose that code, so an operator's provisioner must not take it for theirs.
 */
export function deploymentPlacedFor(spec: {
  readonly placementHint: string | null;
  readonly deployerId: string;
  readonly actingForId: string | null;
}): string {
  return registeredSidecarHint(spec.placementHint ?? undefined) === null
    ? spec.deployerId
    : (spec.actingForId ?? spec.deployerId);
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
      actingForId: workflowRunLaunchSpec.actingForPrincipalId,
      placementHint: workflowRunLaunchSpec.placementHint,
      tenantSidecarsOnly: workflowRunLaunchSpec.tenantSidecarsOnly,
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
  if (
    registeredSidecarHint(row.placementHint ?? undefined) !== null &&
    row.actingForId === null
  ) {
    throw new Error(
      `Deployment ${args.anchorRunId} asks for registered sidecars but acts for no one`,
    );
  }
  const work = {
    tenantId: args.tenantId,
    principalId: deploymentPlacedFor(row),
    tenantSidecarsOnly: row.tenantSidecarsOnly,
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

/** The work a probe puts on a sidecar. It delegates no authority. */
export async function readProbeWork(
  tx: DBExecutor,
  probeId: string,
): Promise<SidecarWork | undefined> {
  const [row] = await tx
    .select({
      tenantId: workflowProbe.tenantId,
      principalId: workflowProbe.principalId,
      tenantSidecarsOnly: workflowProbe.tenantSidecarsOnly,
    })
    .from(workflowProbe)
    .where(eq(workflowProbe.id, probeId));
  return row;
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

/** What a run's deployment recorded when it was deployed and placed. */
export type RunDeploymentOrigin = {
  readonly onRegisteredSidecars: boolean;
  /**
   * Whom it acts for. Set on registered sidecars and on whatever a run there
   * deployed, null elsewhere.
   */
  readonly actingForId: string | null;
  readonly tenantSidecarsOnly: boolean;
};

/**
 * The origin of the deployment run principal `principalId` belongs to, null
 * for any other principal.
 */
export async function readRunDeploymentOrigin(
  tx: DBExecutor,
  principalId: string,
): Promise<RunDeploymentOrigin | null> {
  const [row] = await tx
    .select({
      placementHint: workflowRunLaunchSpec.placementHint,
      actingForId: workflowRunLaunchSpec.actingForPrincipalId,
      tenantSidecarsOnly: workflowRunLaunchSpec.tenantSidecarsOnly,
    })
    .from(principal)
    .innerJoin(
      workflowRun,
      and(
        eq(workflowRun.id, principal.refId),
        eq(workflowRun.tenantId, principal.tenantId),
      ),
    )
    .innerJoin(
      workflowRunLaunchSpec,
      eq(workflowRunLaunchSpec.anchorRunId, workflowRun.anchorRunId),
    )
    .where(and(eq(principal.id, principalId), eq(principal.kind, "workflow")));
  if (row === undefined) return null;
  return {
    onRegisteredSidecars:
      registeredSidecarHint(row.placementHint ?? undefined) !== null,
    actingForId: row.actingForId,
    tenantSidecarsOnly: row.tenantSidecarsOnly,
  };
}

/** Whom a deployment acts for, and whether it must stay off their own sidecars. */
export type ActingFor = {
  readonly principalId: string;
  readonly tenantSidecarsOnly: boolean;
};

export type ActingForResolution =
  | { readonly ok: true; readonly actingFor: ActingFor | null }
  | { readonly ok: false; readonly message: string };

/**
 * Whom a deployment acts for. A user who asks for registered sidecars acts
 * for themselves. A run acts for whoever its own deployment acts for, even
 * when it deploys elsewhere, since whoever runs its machine can deploy with
 * its token. Null when it acts for no one.
 *
 * Registered sidecars are refused to a run that is not on them itself, so
 * only a run a person already put there may put more work there, to any other
 * deployer that is not a user, and for a person who is no longer active.
 */
export async function resolveActingFor(
  tx: DBExecutor,
  args: {
    readonly tenantId: string;
    readonly deployerId: string;
    readonly placementHint: string | undefined;
  },
): Promise<ActingForResolution> {
  const asksForRegistered = registeredSidecarHint(args.placementHint) !== null;
  const [deployer] = await tx
    .select({ kind: principal.kind })
    .from(principal)
    .where(
      and(
        eq(principal.id, args.deployerId),
        eq(principal.tenantId, args.tenantId),
      ),
    );
  let actingFor: ActingFor | null = null;
  if (deployer?.kind === "workflow") {
    const run = await readRunDeploymentOrigin(tx, args.deployerId);
    if (asksForRegistered && run?.onRegisteredSidecars !== true) {
      return {
        ok: false,
        message:
          "Only a workflow that itself runs on registered sidecars may deploy onto them",
      };
    }
    if (run?.actingForId != null) {
      actingFor = {
        principalId: run.actingForId,
        tenantSidecarsOnly: run.tenantSidecarsOnly,
      };
    }
  } else if (deployer?.kind === "user" && asksForRegistered) {
    actingFor = { principalId: args.deployerId, tenantSidecarsOnly: false };
  }
  if (!asksForRegistered) return { ok: true, actingFor };
  if (actingFor === null) {
    return {
      ok: false,
      message: "Only a user or a workflow may deploy onto registered sidecars",
    };
  }
  const [person] = await tx
    .select({ status: principal.status })
    .from(principal)
    .where(
      and(
        eq(principal.id, actingFor.principalId),
        eq(principal.tenantId, args.tenantId),
      ),
    );
  if (person?.status !== "active") {
    return {
      ok: false,
      message: `Principal ${actingFor.principalId}, whom this deployment would act for, is not active`,
    };
  }
  return { ok: true, actingFor };
}
