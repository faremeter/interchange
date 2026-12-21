import { and, eq, inArray, isNull, ne, type SQL } from "drizzle-orm";

import {
  hostedSidecarAllocationStatuses,
  hostedWorkflowProbeStatuses,
  occupyingWorkflowProbeStatuses,
  type RetireIdleSidecarResult,
  type SidecarAllocationStatus,
  type SidecarDeploymentView,
  type SidecarProbeView,
  type SidecarView,
} from "@intx/types";
import type { SidecarCapacity } from "@intx/types/sidecar";

import type { DBExecutor } from "./client";
import {
  custodianMayRun,
  describeCustodian,
  readDeploymentWork,
  sidecarCustodian,
  type SidecarWork,
} from "./sidecar-custodian";
import {
  sidecar,
  sidecarAllocation,
  workflowProbe,
  workflowRun,
  workflowRunLaunchSpec,
} from "./schema";

/** A provisioner named a sidecar the Hub cannot place its work on. */
export class SidecarReuseRejectedError extends Error {
  readonly sidecarId: string;

  constructor(sidecarId: string, reason: string) {
    super(`Cannot place work on sidecar ${sidecarId}: ${reason}`);
    this.name = "SidecarReuseRejectedError";
    this.sidecarId = sidecarId;
  }
}

/** Placement must wait for a complete inventory from the current connection. */
export class SidecarInventoryUnavailableError extends Error {
  constructor(readonly sidecarId: string) {
    super(`Sidecar ${sidecarId} has no current inventory for placement`);
    this.name = "SidecarInventoryUnavailableError";
  }
}

export type SidecarProvisionerBinding = {
  readonly provisionerId: string;
  readonly provisionerApiVersion: 2;
  readonly provisionerBindingFingerprint: string;
};

/** A sidecar's durable confirmation that this incarnation cannot resume. */
export type RetainedSidecarIncarnation = {
  readonly allocationId: string;
  readonly generation: number;
};

export type SidecarInventory = {
  readonly capacity: SidecarCapacity;
  readonly retainedIncarnations: readonly RetainedSidecarIncarnation[];
};

export type SidecarAllocationStoreOptions = {
  /** Missing or undefined inventory blocks placement. */
  readonly getSidecarInventory?: (
    sidecarId: string,
  ) => SidecarInventory | undefined;
};

/**
 * The work a placement puts on a sidecar: a deployment, whose launch spec
 * names its deployer and the authority it delegates, or a probe and the
 * principal deploying it.
 */
type SidecarPlacementWork =
  | { readonly tenantId: string; readonly anchorRunId: string }
  | { readonly tenantId: string; readonly principalId: string };

/** Lock sidecars in ID order before locking the probe or allocation that moves. */
export async function lockSidecars(
  tx: DBExecutor,
  sidecarIds: readonly string[],
) {
  if (sidecarIds.length === 0) return [];
  return tx
    .select({ id: sidecar.id })
    .from(sidecar)
    .where(inArray(sidecar.id, [...sidecarIds]))
    .orderBy(sidecar.id)
    .for("update");
}

/**
 * Asserts that a provisioner may place a probe or allocation on `sidecarId`.
 * The sidecar must have been minted for the same provisioner binding, so a
 * provisioner cannot claim another backend's sidecar, and must have loaded the
 * same adapter manifest: a sidecar reads its manifest only at start, so work
 * never joins one that loaded another manifest. The sidecar may host nothing
 * but must not be retired, and its custodian must be allowed to run the work.
 * Locks the sidecar row.
 */
export async function assertSidecarReusable(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly binding: SidecarProvisionerBinding;
    readonly adapterManifestDigest: string;
    readonly placing: SidecarPlacementWork;
  },
): Promise<void> {
  const [row] = await tx
    .select({
      provisionerId: sidecar.provisionerId,
      provisionerApiVersion: sidecar.provisionerApiVersion,
      provisionerBindingFingerprint: sidecar.provisionerBindingFingerprint,
      adapterManifestDigest: sidecar.adapterManifestDigest,
      retiredAt: sidecar.retiredAt,
      custodianTenantId: sidecar.custodianTenantId,
      custodianPrincipalId: sidecar.custodianPrincipalId,
    })
    .from(sidecar)
    .where(eq(sidecar.id, args.sidecarId))
    .for("update");
  if (row === undefined) {
    throw new SidecarReuseRejectedError(args.sidecarId, "it does not exist");
  }
  if (row.retiredAt !== null) {
    throw new SidecarReuseRejectedError(
      args.sidecarId,
      "it was retired: no sidecar runs with this identity",
    );
  }
  if (
    row.provisionerId !== args.binding.provisionerId ||
    row.provisionerApiVersion !== args.binding.provisionerApiVersion ||
    row.provisionerBindingFingerprint !==
      args.binding.provisionerBindingFingerprint
  ) {
    throw new SidecarReuseRejectedError(
      args.sidecarId,
      `it was not started for provisioner ${args.binding.provisionerId} with the same binding`,
    );
  }
  if (row.adapterManifestDigest !== args.adapterManifestDigest) {
    throw new SidecarReuseRejectedError(
      args.sidecarId,
      "it booted with another adapter manifest",
    );
  }
  const custodian = sidecarCustodian(row);
  if (custodian.kind === "operator") return;
  if (!custodianMayRun(custodian, await placementWork(tx, args.placing))) {
    throw new SidecarReuseRejectedError(
      args.sidecarId,
      `its custodian, ${describeCustodian(custodian)}, may not run this work`,
    );
  }
}

async function placementWork(
  tx: DBExecutor,
  placing: SidecarPlacementWork,
): Promise<SidecarWork> {
  if ("principalId" in placing) return placing;
  const work = await readDeploymentWork(tx, placing);
  if (work === undefined) {
    throw new Error(
      `Deployment ${placing.anchorRunId} has no launch specification`,
    );
  }
  return work;
}

/**
 * Marks `sidecarId` as gone: reuse stops at once, its token once neither
 * current work nor cleanup is left. Call it before the write that ends the
 * caller's retries.
 */
export async function retireSidecar(
  tx: DBExecutor,
  args: { readonly sidecarId: string; readonly now: Date | SQL },
): Promise<void> {
  await tx
    .update(sidecar)
    .set({ retiredAt: args.now, updatedAt: args.now })
    .where(and(eq(sidecar.id, args.sidecarId), isNull(sidecar.retiredAt)));
}

export async function recordSidecarScope(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly scope: string;
    readonly now: Date | SQL;
  },
): Promise<void> {
  await tx
    .update(sidecar)
    .set({ scope: args.scope, updatedAt: args.now })
    .where(eq(sidecar.id, args.sidecarId));
}

/** What the Hub saw of a reported sidecar's work when it retired it. */
export type ProvisionerSidecarRetirement = {
  /** Allocated work on the sidecar still connected, which the report contradicts. */
  readonly connectedAllocationIds: readonly string[];
};

/** Whether this Hub holds a live connection for the allocation's generation. */
export type AllocationConnectionCheck = (target: {
  readonly allocationId: string;
  readonly generation: number;
}) => boolean;

function mintedFor(binding: SidecarProvisionerBinding) {
  return and(
    eq(sidecar.provisionerId, binding.provisionerId),
    eq(sidecar.provisionerApiVersion, binding.provisionerApiVersion),
    eq(
      sidecar.provisionerBindingFingerprint,
      binding.provisionerBindingFingerprint,
    ),
  );
}

async function lockSidecarMintedFor(
  tx: DBExecutor,
  sidecarId: string,
  binding: SidecarProvisionerBinding,
): Promise<boolean> {
  const [owned] = await tx
    .select({ id: sidecar.id })
    .from(sidecar)
    .where(and(eq(sidecar.id, sidecarId), mintedFor(binding)))
    .for("update");
  return owned !== undefined;
}

/**
 * Retires a sidecar its provisioner reports stopped. Returns null, retiring
 * nothing, when no sidecar with that id was minted for `binding`.
 */
export async function retireProvisionerSidecar(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly binding: SidecarProvisionerBinding;
    readonly endReconnectWindow: boolean;
    readonly isConnected: AllocationConnectionCheck;
    readonly now: Date | SQL;
  },
): Promise<ProvisionerSidecarRetirement | null> {
  if (!(await lockSidecarMintedFor(tx, args.sidecarId, args.binding)))
    return null;
  await retireSidecar(tx, { sidecarId: args.sidecarId, now: args.now });
  if (args.endReconnectWindow)
    return { connectedAllocationIds: await endReconnectWindow(tx, args) };
  const { connected } = await lockCurrentWork(tx, args);
  return { connectedAllocationIds: connected };
}

/**
 * Records that a sidecar's work gets no reconnect window: its allocated work
 * without a live connection reaches its connection deadline now, and work
 * that disconnects later gets none either. Returns the allocated work still
 * connected. The caller must already hold the sidecar's row lock: placements
 * lock a sidecar before its work, and this locks the work first.
 */
export async function endReconnectWindow(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly isConnected: AllocationConnectionCheck;
    readonly now: Date | SQL;
  },
): Promise<readonly string[]> {
  const { connected, disconnected } = await lockCurrentWork(tx, args);
  await tx
    .update(sidecar)
    .set({ reconnectWindowEndedAt: args.now, updatedAt: args.now })
    .where(
      and(
        eq(sidecar.id, args.sidecarId),
        isNull(sidecar.reconnectWindowEndedAt),
      ),
    );
  // Dropping the lease stops a reconciler still waiting on the old deadline,
  // like a lost connection does.
  if (disconnected.length > 0)
    await tx
      .update(sidecarAllocation)
      .set({
        connectDeadline: args.now,
        nextAttemptAt: args.now,
        reconciliationLeaseId: null,
        reconciliationLeaseExpiresAt: null,
        updatedAt: args.now,
      })
      .where(inArray(sidecarAllocation.id, disconnected));
  return connected;
}

async function lockCurrentWork(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly isConnected: AllocationConnectionCheck;
  },
): Promise<{ connected: string[]; disconnected: string[] }> {
  const allocated = await tx
    .select({
      allocationId: sidecarAllocation.id,
      generation: sidecarAllocation.generation,
    })
    .from(sidecarAllocation)
    .where(
      and(
        eq(sidecarAllocation.sidecarId, args.sidecarId),
        eq(sidecarAllocation.status, "allocated"),
        eq(
          sidecarAllocation.ensureAcceptedGeneration,
          sidecarAllocation.generation,
        ),
      ),
    )
    .for("update");
  // The deadline cannot tell: work still initializing keeps one while
  // connected, and a drop the Hub has not recorded yet has none.
  const connected: string[] = [];
  const disconnected: string[] = [];
  for (const target of allocated)
    (args.isConnected(target) ? connected : disconnected).push(
      target.allocationId,
    );
  return { connected, disconnected };
}

/**
 * Retires a sidecar only if nothing is left on it. The check and the write
 * share the lock placements take, so a placement either commits first and this
 * answers `in_use`, or comes later and is refused because the sidecar is
 * retired.
 *
 * A provisioner may call this from `destroy`, so the row being destroyed must
 * not count: the Hub confirms a connected copy removed before calling
 * `destroy`, and records a probe's result before releasing it.
 */
export async function retireIdleProvisionerSidecar(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly binding: SidecarProvisionerBinding;
    readonly now: Date | SQL;
  },
): Promise<RetireIdleSidecarResult> {
  if (!(await lockSidecarMintedFor(tx, args.sidecarId, args.binding)))
    return { kind: "not_owned" };
  const deployments = await tx
    .select({
      status: sidecarAllocation.status,
      deploymentCleanupConfirmed: sidecarAllocation.deploymentCleanupConfirmed,
    })
    .from(sidecarAllocation)
    .where(
      and(
        eq(sidecarAllocation.sidecarId, args.sidecarId),
        inArray(sidecarAllocation.status, [...hostedSidecarAllocationStatuses]),
      ),
    );
  if (deployments.some((deployment) => occupiesSidecar(deployment)))
    return { kind: "in_use" };
  const [probe] = await tx
    .select({ id: workflowProbe.id })
    .from(workflowProbe)
    .where(
      and(
        eq(workflowProbe.sidecarId, args.sidecarId),
        inArray(workflowProbe.status, [...occupyingWorkflowProbeStatuses]),
      ),
    )
    .limit(1);
  if (probe !== undefined) return { kind: "in_use" };
  await retireSidecar(tx, { sidecarId: args.sidecarId, now: args.now });
  return { kind: "retired" };
}

type SlotReservation = {
  readonly id: string;
  readonly status: SidecarAllocationStatus;
  readonly deploymentCleanupConfirmed: boolean;
  readonly ensureAcceptedGeneration: number | null;
};

// Placed work is on the sidecar; a copy being removed stays until confirmed.
function occupiesSidecar(
  row: Pick<SlotReservation, "status" | "deploymentCleanupConfirmed">,
): boolean {
  const placed = row.status === "provisioning" || row.status === "allocated";
  return placed || !row.deploymentCleanupConfirmed;
}

// An incarnation durably retained also frees the active slot.
function holdsActiveSlot(
  reservation: SlotReservation,
  inventory: SidecarInventory,
): boolean {
  if (!occupiesSidecar(reservation)) return false;
  return !inventory.retainedIncarnations.some(
    (incarnation) =>
      incarnation.allocationId === reservation.id &&
      incarnation.generation === reservation.ensureAcceptedGeneration,
  );
}

function hostedStatus<T extends string>(
  hosted: readonly T[],
  rowId: string,
  status: string,
): T {
  const match = hosted.find((candidate) => candidate === status);
  if (match === undefined)
    throw new Error(`Listed row ${rowId} has unlisted status ${status}`);
  return match;
}

function launchedBy(allocationId: string, principalId: string | null) {
  if (principalId === null)
    throw new Error(
      `Listed allocation ${allocationId} has no launch specification`,
    );
  return principalId;
}

/**
 * The sidecars minted for `binding` and what is on them: every one not retired,
 * and every retired one with work left, or only those of them `sidecarIds`
 * names. Call it in one snapshot, since adoption moves a hold from a probe row
 * to an allocation row in a single commit.
 */
export async function listProvisionerSidecars(
  tx: DBExecutor,
  args: {
    readonly binding: SidecarProvisionerBinding;
    readonly sidecarIds?: readonly string[];
  } & SidecarAllocationStoreOptions,
): Promise<readonly SidecarView[]> {
  if (args.sidecarIds?.length === 0) return [];
  const listed = and(
    mintedFor(args.binding),
    args.sidecarIds === undefined
      ? undefined
      : inArray(sidecar.id, [...args.sidecarIds]),
  );
  const sidecarColumns = {
    id: sidecar.id,
    retiredAt: sidecar.retiredAt,
    adapterManifestDigest: sidecar.adapterManifestDigest,
    scope: sidecar.scope,
  };
  const notRetired = await tx
    .select(sidecarColumns)
    .from(sidecar)
    .where(and(listed, isNull(sidecar.retiredAt)));
  const deployments = await tx
    .select({
      sidecar: sidecarColumns,
      allocation: {
        id: sidecarAllocation.id,
        generation: sidecarAllocation.generation,
        tenantId: sidecarAllocation.tenantId,
        anchorRunId: sidecarAllocation.anchorRunId,
        status: sidecarAllocation.status,
        deploymentCleanupConfirmed:
          sidecarAllocation.deploymentCleanupConfirmed,
        ensureAcceptedGeneration: sidecarAllocation.ensureAcceptedGeneration,
        externalRef: sidecarAllocation.externalRef,
      },
      run: {
        address: workflowRun.address,
        definitionId: workflowRun.definitionId,
        status: workflowRun.status,
      },
      principalId: workflowRunLaunchSpec.sourceAuthorityPrincipalId,
    })
    .from(sidecarAllocation)
    .innerJoin(sidecar, eq(sidecarAllocation.sidecarId, sidecar.id))
    .innerJoin(workflowRun, eq(sidecarAllocation.anchorRunId, workflowRun.id))
    // A deployment with no launch spec fails the list instead of vanishing
    // from it.
    .leftJoin(
      workflowRunLaunchSpec,
      eq(sidecarAllocation.anchorRunId, workflowRunLaunchSpec.anchorRunId),
    )
    .where(
      and(
        listed,
        inArray(sidecarAllocation.status, [...hostedSidecarAllocationStatuses]),
      ),
    );
  const probes = await tx
    .select({
      sidecar: sidecarColumns,
      probe: {
        id: workflowProbe.id,
        generation: workflowProbe.generation,
        tenantId: workflowProbe.tenantId,
        principalId: workflowProbe.principalId,
        status: workflowProbe.status,
        externalRef: workflowProbe.externalRef,
      },
    })
    .from(workflowProbe)
    .innerJoin(sidecar, eq(workflowProbe.sidecarId, sidecar.id))
    .where(
      and(
        listed,
        inArray(workflowProbe.status, [...hostedWorkflowProbeStatuses]),
      ),
    );

  const sidecars = new Map(notRetired.map((row) => [row.id, row]));
  for (const row of [...deployments, ...probes])
    sidecars.set(row.sidecar.id, row.sidecar);
  const deploymentsBySidecar = Map.groupBy(
    deployments,
    (row) => row.sidecar.id,
  );
  const probesBySidecar = Map.groupBy(probes, (row) => row.sidecar.id);

  return [...sidecars.values()].map((row) => {
    const onSidecar = deploymentsBySidecar.get(row.id) ?? [];
    // Read after the database reads: the connection may have changed meanwhile.
    const inventory = args.getSidecarInventory?.(row.id);
    return {
      sidecarId: row.id,
      retired: row.retiredAt !== null,
      adapterManifestDigest: row.adapterManifestDigest,
      ...(row.scope !== null ? { scope: row.scope } : {}),
      ...(inventory !== undefined
        ? {
            capacity: {
              maxActiveDeployments: inventory.capacity.maxActiveDeployments,
              activeDeployments: onSidecar.filter(({ allocation }) =>
                holdsActiveSlot(allocation, inventory),
              ).length,
            },
          }
        : {}),
      deployments: onSidecar.map(
        ({ allocation, run, principalId }): SidecarDeploymentView => ({
          allocationId: allocation.id,
          generation: allocation.generation,
          tenantId: allocation.tenantId,
          principalId: launchedBy(allocation.id, principalId),
          anchorRunId: allocation.anchorRunId,
          ...(run.address !== null ? { address: run.address } : {}),
          definitionId: run.definitionId,
          status: hostedStatus(
            hostedSidecarAllocationStatuses,
            allocation.id,
            allocation.status,
          ),
          runStatus: run.status,
          cleanupConfirmed: allocation.deploymentCleanupConfirmed,
          ...(allocation.externalRef !== null
            ? { externalRef: allocation.externalRef }
            : {}),
        }),
      ),
      probes: (probesBySidecar.get(row.id) ?? []).map(
        ({ probe }): SidecarProbeView => ({
          allocationId: probe.id,
          generation: probe.generation,
          tenantId: probe.tenantId,
          principalId: probe.principalId,
          status: hostedStatus(
            hostedWorkflowProbeStatuses,
            probe.id,
            probe.status,
          ),
          ...(probe.externalRef !== null
            ? { externalRef: probe.externalRef }
            : {}),
        }),
      ),
    };
  });
}

/**
 * Locks the sidecar so placements serialize, counting every reservation
 * except cleanup confirmed removed or an incarnation durably retained.
 * Unknown inventory blocks placement until the sidecar completes its hello.
 */
export async function assertSidecarHasRoom(
  tx: DBExecutor,
  args: {
    readonly sidecarId: string;
    readonly placing: { readonly allocationId: string };
  } & SidecarAllocationStoreOptions,
): Promise<void> {
  const [locked] = await lockSidecars(tx, [args.sidecarId]);
  if (locked === undefined) {
    throw new SidecarReuseRejectedError(args.sidecarId, "it does not exist");
  }
  const reservations = await tx
    .select({
      id: sidecarAllocation.id,
      status: sidecarAllocation.status,
      deploymentCleanupConfirmed: sidecarAllocation.deploymentCleanupConfirmed,
      ensureAcceptedGeneration: sidecarAllocation.ensureAcceptedGeneration,
    })
    .from(sidecarAllocation)
    .where(
      and(
        eq(sidecarAllocation.sidecarId, args.sidecarId),
        ne(sidecarAllocation.id, args.placing.allocationId),
        inArray(sidecarAllocation.status, [...hostedSidecarAllocationStatuses]),
      ),
    );
  // Read after the database wait: the connection may have changed meanwhile.
  const inventory = args.getSidecarInventory?.(args.sidecarId);
  if (inventory === undefined)
    throw new SidecarInventoryUnavailableError(args.sidecarId);
  const active = reservations.filter((reservation) =>
    holdsActiveSlot(reservation, inventory),
  ).length;
  if (active >= inventory.capacity.maxActiveDeployments) {
    throw new SidecarReuseRejectedError(
      args.sidecarId,
      `it already hosts ${String(active)} deployments occupying all active slots`,
    );
  }
}
