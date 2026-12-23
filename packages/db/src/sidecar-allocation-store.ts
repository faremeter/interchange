import { type } from "arktype";
import {
  and,
  asc,
  eq,
  gt,
  inArray,
  isNotNull,
  isNull,
  lte,
  notInArray,
  or,
  sql,
  type SQL,
} from "drizzle-orm";

import {
  sidecarAllocationStatuses,
  type RetireIdleSidecarResult,
  type SidecarAllocationStatus,
  type SidecarView,
} from "@intx/types";

import { expireDeploymentApprovals } from "./approval-store";
import type { DB, DBExecutor } from "./client";
import { deactivateRunPrincipals } from "./principal-store";
import {
  loadRunPrincipalActiveKey,
  recordRunPrincipalKey,
  retireRunPrincipalKey,
  runPrincipalHasActiveKey,
  runPrincipalHasHeldKey,
} from "./run-principal-key";
import { dropDeploymentRunTokenSecrets } from "./run-token-store";
import { createWorkflowPendingProjectionStore } from "./workflow-pending-projection-store";
import {
  type AllocationConnectionCheck,
  recordSidecarScope,
  listProvisionerSidecars,
  lockSidecars,
  placeDeploymentOnSidecar,
  type ProvisionerSidecarRetirement,
  retireIdleProvisionerSidecar,
  retireProvisionerSidecar,
  retireSidecar,
  type SidecarAllocationStoreOptions,
  type SidecarProvisionerBinding,
} from "./sidecar-reuse";
import { createWorkflowRunDispatchStore } from "./workflow-run-dispatch-store";
import { canExecuteWorkflowRun } from "./workflow-lifecycle-policy";
import {
  isLiveWorkflowRunStatus,
  liveWorkflowRunStatuses,
  sidecar,
  sidecarAllocation,
  sidecarAllocationAttempt,
  workflowRun,
  workflowRunLaunchSpec,
  type WorkflowRunCredentialRefs,
} from "./schema";

type DBHandle = DB["db"];
type SidecarAllocationRow = typeof sidecarAllocation.$inferSelect;

const SidecarAllocationStatusValidator = type.enumerated(
  ...sidecarAllocationStatuses,
);
const SidecarProvisionerApiVersion = type("2");

const activeStatuses = [
  "pending",
  "provisioning",
  "allocated",
  "replacing",
  "releasing",
] as const;

// Why the Hub fails a deployment whose sidecar reported it stopped.
export const SIDECAR_DEPLOYMENT_STOPPED_FAILURE_CODE =
  "sidecar_deployment_stopped";
export const SIDECAR_CLEANUP_UNCONFIRMED_FAILURE_CODE =
  "sidecar_cleanup_unconfirmed";
export const SIDECAR_PROVISIONER_RELEASE_FAILURE_CODE =
  "sidecar_provisioner_release_failed";
export const SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE =
  "sidecar_cleanup_retry_exhausted";
export const SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE =
  "sidecar_cleanup_disconnect_timeout";
export const SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE =
  "sidecar_cleanup_preparation_timeout";
// Records that a person, not cleanup, confirmed the copy and provider hold are gone.
export const SIDECAR_CLEANUP_OPERATOR_RELEASED_FAILURE_CODE =
  "sidecar_cleanup_operator_released";
// Codes that stopped cleanup itself. A completed release clears them, so an
// allocation keeps a workflow failure only if failed cleanup never replaced it;
// the runs record their own failure either way.
const CLEANUP_STOP_FAILURE_CODES: readonly string[] = [
  SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
  SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
  SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
];

export type SidecarAllocation = {
  readonly id: string;
  readonly anchorRunId: string;
  readonly tenantId: string;
  readonly provisionerId: string;
  readonly provisionerApiVersion: 2;
  readonly provisionerBindingFingerprint: string;
  readonly sidecarId?: string;
  /**
   * The digest of the adapter manifest that the Hub sent, or will send, in
   * the ensure for the current generation. For a row with a sidecar, it is
   * the manifest that the sidecar booted with.
   */
  readonly adapterManifestDigest: string;
  readonly status: SidecarAllocationStatus;
  readonly generation: number;
  readonly ensureAcceptedGeneration?: number;
  readonly externalRef?: string;
  readonly nextAttemptAt?: Date;
  readonly reconciliationLeaseId?: string;
  readonly reconciliationLeaseExpiresAt?: Date;
  /** Outstanding deploy attempt, retained after its reconciliation lease ends. */
  readonly initializationLeaseId?: string;
  /** Sidecar identities bound in the current provisioning sequence. */
  readonly ensureAttempts: number;
  readonly destroyAttempts: number;
  /** Confirmed removal for this cleanup generation, retained across retries. */
  readonly deploymentCleanupConfirmed: boolean;
  /** Confirmed provider release for this cleanup generation, retained across retries. */
  readonly providerHoldReleased: boolean;
  /** Also bounds waiting for a cleanup connection. */
  readonly connectDeadline?: Date;
  /** How long the sidecar may stay disconnected before the Hub fails it. */
  readonly maxDisconnectedMs: number;
  /** When the first deploy first failed before its deploy frame was sent. */
  readonly firstDeployFailedAt?: Date;
  readonly failureCode?: string;
  readonly failureMessage?: string;
  readonly createdAt: Date;
  readonly updatedAt: Date;
};

export type CreatePendingSidecarAllocationArgs = {
  readonly id: string;
  readonly anchorRunId: string;
  readonly tenantId: string;
  readonly provisionerId: string;
  readonly provisionerApiVersion: 2;
  readonly provisionerBindingFingerprint: string;
  readonly adapterManifestDigest: string;
  readonly maxDisconnectedMs: number;
  readonly now?: Date;
};

export type CreateAdoptedSidecarAllocationArgs =
  CreatePendingSidecarAllocationArgs & {
    readonly sidecarId: string;
    readonly generation: number;
    readonly externalRef?: string;
    readonly connectDeadline: Date;
  };

export type ClaimSidecarAllocationArgs = {
  readonly excludedAllocationIds?: readonly string[];
  readonly leaseId: string;
  readonly leaseDurationMs: number;
};

export type ParkSidecarReconciliationPolicy =
  | {
      readonly kind: "await-connection";
      readonly fallbackNextAttemptAt: Date;
    }
  | {
      readonly kind: "retry-after-error";
      readonly notBefore: Date;
    };

export type BindInitialSidecarArgs = {
  readonly allocationId: string;
  readonly expectedGeneration: number;
  readonly sidecarId: string;
  readonly tokenHashSha256: Uint8Array;
  /** The adapter manifest the ensure for this sidecar carries. */
  readonly adapterManifestDigest: string;
  readonly connectDeadline: Date;
  readonly expectedLeaseId?: string;
  readonly now?: Date;
};

export type BindReplacementSidecarArgs = {
  readonly allocationId: string;
  readonly generation: number;
  /** The provisioner the replacement runs under, the replaced one or another. */
  readonly binding: SidecarProvisionerBinding;
  readonly sidecarId: string;
  readonly tokenHashSha256: Uint8Array;
  /** The adapter manifest the ensure for this sidecar carries. */
  readonly adapterManifestDigest: string;
  readonly connectDeadline: Date;
  readonly expectedLeaseId?: string;
  readonly now?: Date;
};

/** An ensure that failed before its deployment first initialized. */
export type SidecarProvisioningAttempt = {
  /** The generation whose ensure failed. */
  readonly generation: number;
  readonly provisionerId: string;
  readonly code: string;
  readonly message: string;
  readonly retryable: boolean;
  /**
   * Whether the failed generation may have left capacity on its provisioner,
   * which is then destroyed before the next ensure. False for a rejection.
   */
  readonly cleanupRequired: boolean;
};

type ProvisioningAttemptsArgs = {
  readonly allocationId: string;
  readonly tenantId: string;
  readonly anchorRunId: string;
};

type HeldDeployment = {
  readonly allocationId: string;
  readonly anchorRunId: string;
  readonly standbyState: "paused" | "resuming";
  // Whether its pause asked for its copy to be removed.
  readonly releaseCapacity: boolean;
};

type FailedAllocationArgs = Omit<BeginSidecarReleaseArgs, "expectedStatus"> & {
  readonly expectedStatus: "provisioning" | "allocated" | "replacing";
  readonly onlyIfInitializationIncomplete?: boolean;
  readonly failureCode: string;
  readonly failureMessage: string;
};

export type RecordSidecarProvisioningAttemptArgs = ProvisioningAttemptsArgs & {
  readonly attempt: SidecarProvisioningAttempt;
  readonly now?: Date;
};

export type RebindRejectedSidecarAllocationArgs = {
  readonly allocationId: string;
  readonly expectedGeneration: number;
  readonly expectedLeaseId: string;
  /** The provisioner the next ensure goes to, the rejecting one or another. */
  readonly binding: SidecarProvisionerBinding;
  readonly nextAttemptAt: Date;
  readonly failureCode: string;
  readonly failureMessage: string;
  readonly now?: Date;
};

export type MarkSidecarAllocatedArgs = {
  readonly allocationId: string;
  readonly generation: number;
  /**
   * An existing sidecar the provisioner placed this generation on instead of
   * starting the one bound to it. The unused bound identity is deleted.
   */
  readonly sidecarId?: string;
  readonly externalRef?: string;
  /** The provisioner's scope for the sidecar; see `EnsureSidecarResult`. */
  readonly scope?: string;
  readonly expectedLeaseId?: string;
  readonly now?: Date;
};

export type ScheduleSidecarAllocationRetryArgs = {
  readonly allocationId: string;
  readonly expectedStatus: (typeof activeStatuses)[number];
  readonly expectedGeneration: number;
  readonly nextAttemptAt: Date;
  /** Minimum wait measured on the database clock, despite Hub clock skew. */
  readonly minimumDelayMs?: number;
  readonly expectedLeaseId?: string;
  readonly firstDeployFailedAt?: Date;
  readonly now?: Date;
} & (
  | {
      readonly attempt: "destroy";
      readonly failure?: never;
    }
  | {
      readonly attempt?: never;
      readonly failure?: {
        readonly code: string;
        readonly message: string;
      };
    }
);

export type BeginSidecarReplacementArgs = {
  readonly allocationId: string;
  readonly expectedStatus: "provisioning" | "allocated";
  readonly expectedGeneration: number;
  readonly expectedLeaseId: string;
  readonly onlyIfInitializationIncomplete?: boolean;
  readonly expectedInitializationLeaseId?: string;
  readonly nextAttemptAt: Date;
  /** Schedule a new sequence when the previous worker finished initialization. */
  readonly firstAttemptAt: Date;
  readonly failureCode: string;
  readonly failureMessage: string;
  readonly now?: Date;
};

/**
 * Unlinks a paused deployment whose pause released its capacity from its
 * sidecar. The caller holds no reconciliation lease.
 */
export type BeginSidecarUnlinkArgs = {
  readonly allocationId: string;
  readonly expectedGeneration: number;
  readonly reasonCode: string;
  readonly reasonMessage: string;
  readonly now?: Date;
};

/** Places an unlinked deployment again, for a wake; the caller holds no lease. */
export type BeginSidecarResumeArgs = {
  readonly allocationId: string;
  readonly expectedGeneration: number;
  readonly reasonCode: string;
  readonly reasonMessage: string;
  readonly now?: Date;
};

export type UnlinkPausedSidecarAllocationArgs = {
  readonly allocationId: string;
  readonly generation: number;
  readonly expectedLeaseId: string;
  readonly now?: Date;
};

export type BeginSidecarReleaseArgs = {
  readonly allocationId: string;
  readonly expectedStatus:
    | Exclude<(typeof activeStatuses)[number], "releasing">
    | "unlinked";
  readonly expectedGeneration: number;
  readonly failureCode?: string;
  readonly failureMessage?: string;
  readonly expectedLeaseId?: string;
  readonly expectedInitializationLeaseId?: string;
  readonly now?: Date;
};

export type FailStoppedSidecarDeploymentArgs = {
  readonly allocationId: string;
  readonly expectedGeneration: number;
  readonly expectedLeaseId: string;
  readonly failureCode: string;
  readonly failureMessage: string;
  readonly now?: Date;
};

export type BeginUnrecoverableSidecarReleaseArgs = {
  readonly allocationId: string;
  readonly expectedGeneration: number;
  readonly expectedLeaseId: string;
  readonly failureCode: string;
  readonly failureMessage: string;
  readonly now?: Date;
} & (
  | {
      readonly expectedStatus: "allocated" | "provisioning";
      readonly onlyIfInitializationIncomplete?: boolean;
      readonly expectedInitializationLeaseId?: string;
    }
  | {
      readonly expectedStatus: "replacing";
      readonly onlyIfInitializationIncomplete?: never;
      readonly expectedInitializationLeaseId?: never;
    }
);

export type MarkSidecarReleasedArgs = {
  readonly allocationId: string;
  readonly generation: number;
  readonly expectedLeaseId?: string;
  readonly now?: Date;
};

export type ReleaseStoppedSidecarCleanupArgs = {
  readonly tenantId: string;
  readonly anchorRunId: string;
  readonly generation: number;
  /** The principal that confirmed the copy and provider hold are gone. */
  readonly releasedBy: string;
  readonly now?: Date;
};

export type ReleaseStoppedSidecarCleanupResult =
  | { readonly kind: "released"; readonly allocation: SidecarAllocation }
  | { readonly kind: "already_released" }
  | { readonly kind: "not_found" }
  | { readonly kind: "not_stopped" }
  | { readonly kind: "generation_mismatch" };

export type MarkSidecarConnectionReadyArgs = {
  readonly allocationId: string;
  readonly generation: number;
  readonly expectedLeaseId?: string;
  readonly now?: Date;
};

export type MarkSidecarConnectionLostArgs = {
  readonly allocationId: string;
  readonly generation: number;
  readonly now?: Date;
  /** `now` plus the window a sidecar gets to connect the first time. */
  readonly firstConnectDeadline: Date;
};

export type ScheduleSidecarReconnectAfterHubStartArgs =
  MarkSidecarConnectionLostArgs;

export type ScheduleSidecarReconnectIfUnscheduledArgs =
  MarkSidecarConnectionLostArgs;

export type FailSidecarAllocationArgs = {
  readonly allocationId: string;
  readonly expectedStatus: "pending" | "provisioning" | "replacing";
  readonly expectedGeneration: number;
  readonly code: string;
  readonly message: string;
  readonly expectedLeaseId?: string;
  readonly now?: Date;
};

export type MarkSidecarDestroyFailedArgs = Omit<
  FailSidecarAllocationArgs,
  "expectedStatus"
> & {
  /** A connection-wait deadline is not a failed cleanup attempt. */
  readonly countAttempt?: boolean;
};

type InitializationArgs = {
  readonly allocationId: string;
  readonly generation: number;
  readonly anchorRunId: string;
  readonly tenantId: string;
  readonly leaseId: string;
  readonly signal: AbortSignal;
};

function allocationBinding(
  row: SidecarAllocationRow,
): SidecarProvisionerBinding {
  return {
    provisionerId: row.provisionerId,
    provisionerApiVersion: SidecarProvisionerApiVersion.assert(
      row.provisionerApiVersion,
    ),
    provisionerBindingFingerprint: row.provisionerBindingFingerprint,
  };
}

function parseSidecarAllocationRow(
  row: SidecarAllocationRow,
): SidecarAllocation {
  return {
    id: row.id,
    anchorRunId: row.anchorRunId,
    tenantId: row.tenantId,
    provisionerId: row.provisionerId,
    provisionerApiVersion: SidecarProvisionerApiVersion.assert(
      row.provisionerApiVersion,
    ),
    provisionerBindingFingerprint: row.provisionerBindingFingerprint,
    ...(row.sidecarId !== null ? { sidecarId: row.sidecarId } : {}),
    adapterManifestDigest: row.adapterManifestDigest,
    status: SidecarAllocationStatusValidator.assert(row.status),
    generation: row.generation,
    ...(row.ensureAcceptedGeneration !== null
      ? { ensureAcceptedGeneration: row.ensureAcceptedGeneration }
      : {}),
    ...(row.externalRef !== null ? { externalRef: row.externalRef } : {}),
    ...(row.nextAttemptAt !== null ? { nextAttemptAt: row.nextAttemptAt } : {}),
    ...(row.reconciliationLeaseId !== null
      ? { reconciliationLeaseId: row.reconciliationLeaseId }
      : {}),
    ...(row.reconciliationLeaseExpiresAt !== null
      ? { reconciliationLeaseExpiresAt: row.reconciliationLeaseExpiresAt }
      : {}),
    ...(row.initializationLeaseId !== null
      ? { initializationLeaseId: row.initializationLeaseId }
      : {}),
    ensureAttempts: row.ensureAttempts,
    destroyAttempts: row.destroyAttempts,
    deploymentCleanupConfirmed: row.deploymentCleanupConfirmed,
    providerHoldReleased: row.providerHoldReleased,
    ...(row.connectDeadline !== null
      ? { connectDeadline: row.connectDeadline }
      : {}),
    maxDisconnectedMs: row.maxDisconnectedMs,
    ...(row.firstDeployFailedAt !== null
      ? { firstDeployFailedAt: row.firstDeployFailedAt }
      : {}),
    ...(row.failureCode !== null ? { failureCode: row.failureCode } : {}),
    ...(row.failureMessage !== null
      ? { failureMessage: row.failureMessage }
      : {}),
    createdAt: row.createdAt,
    updatedAt: row.updatedAt,
  };
}

function databaseTimestamp(override?: Date) {
  return override ?? sql`now()`;
}

function deadlineTimestamp(now?: Date) {
  return now === undefined
    ? sql`now()`
    : sql`${sql.param(now, sidecarAllocation.connectDeadline)}::timestamp`;
}

// When a sidecar that lost its connection at `now` has stayed away for as
// long as its allocation allows.
function disconnectDeadline(now?: Date) {
  return sql`${deadlineTimestamp(now)} + ${sidecarAllocation.maxDisconnectedMs} * interval '1 millisecond'`;
}

// The disconnect limit covers a deployment once its first deploy completed;
// until then a lost sidecar gets only the first-connect window. Work on a
// sidecar whose reconnect window was ended, by its provisioner or because a
// registered sidecar was revoked or unregistered, gets no window at all.
function reconnectDeadline(
  args: MarkSidecarConnectionLostArgs,
  beforeFirstDeploy: SQL,
) {
  return sql`case when exists (select 1 from ${sidecar} where ${sidecar.id} = ${sidecarAllocation.sidecarId} and ${sidecar.reconnectWindowEndedAt} is not null) then ${deadlineTimestamp(args.now)} when ${runPrincipalHasActiveKey(sidecarAllocation.tenantId, sidecarAllocation.anchorRunId)} then ${disconnectDeadline(args.now)} else ${beforeFirstDeploy} end`;
}

function firstConnectDeadline(args: MarkSidecarConnectionLostArgs) {
  return sql`${sql.param(args.firstConnectDeadline, sidecarAllocation.connectDeadline)}::timestamp`;
}

// Whether the deployment is paused or being placed again after a pause, so
// losing its capacity keeps it paused instead of failing its runs: every run
// is at rest, the Hub holds the history they stopped at, and a wake places
// the deployment again. Taken after the allocation lock and under the anchor
// lock, the order pack ingestion takes them in, so a pause answer or a wake
// request cannot commit in between.
async function heldForWake(
  tx: DBExecutor,
  allocationId: string,
): Promise<HeldDeployment | null> {
  const [locked] = await tx
    .select({ anchorRunId: sidecarAllocation.anchorRunId })
    .from(sidecarAllocation)
    .where(eq(sidecarAllocation.id, allocationId))
    .for("update");
  if (locked === undefined) return null;
  const [anchor] = await tx
    .select({
      status: workflowRun.status,
      cancellationRequestedAt: workflowRun.cancellationRequestedAt,
      standbyState: workflowRun.standbyState,
      standbyReleaseCapacity: workflowRun.standbyReleaseCapacity,
    })
    .from(workflowRun)
    .where(eq(workflowRun.id, locked.anchorRunId))
    .for("no key update");
  if (
    anchor === undefined ||
    !isLiveWorkflowRunStatus(anchor.status) ||
    anchor.cancellationRequestedAt !== null
  )
    return null;
  return anchor.standbyState === "paused" || anchor.standbyState === "resuming"
    ? {
        allocationId,
        anchorRunId: locked.anchorRunId,
        standbyState: anchor.standbyState,
        releaseCapacity: anchor.standbyReleaseCapacity,
      }
    : null;
}

// Whoever runs a registered sidecar's machine has seen the secrets of the run
// tokens it was sent, so a deployment leaving one gets new ones. Only
// registration gives a sidecar a tenant or principal custodian.
async function dropRunTokenSecretsLeavingSidecar(
  tx: DBExecutor,
  allocation: {
    readonly sidecarId: string | null;
    readonly anchorRunId: string;
  },
): Promise<void> {
  if (allocation.sidecarId === null) return;
  const [row] = await tx
    .select({ custodianTenantId: sidecar.custodianTenantId })
    .from(sidecar)
    .where(eq(sidecar.id, allocation.sidecarId));
  if (row !== undefined && row.custodianTenantId !== null)
    await dropDeploymentRunTokenSecrets(tx, allocation.anchorRunId);
}

/** Cleanup that waits for its sidecar, or stopped. */
export const cleanupWaitingOnSidecar = or(
  and(
    inArray(sidecarAllocation.status, ["releasing", "replacing"]),
    eq(sidecarAllocation.deploymentCleanupConfirmed, false),
  ),
  and(
    eq(sidecarAllocation.status, "destroy_failed"),
    inArray(sidecarAllocation.failureCode, CLEANUP_STOP_FAILURE_CODES),
  ),
);

// Wakes disconnected cleanup now, but keeps failure backoff and the
// replacement delay before the old provider hold is released.
const cleanupWakeAt = sql`case
  when ${sidecarAllocation.status} in ('releasing', 'replacing')
    and (${sidecarAllocation.destroyAttempts} > 0 or
      (${sidecarAllocation.status} = 'replacing' and not ${sidecarAllocation.providerHoldReleased}))
    and ${sidecarAllocation.nextAttemptAt} is not null
    and ${sidecarAllocation.nextAttemptAt} is distinct from ${sidecarAllocation.connectDeadline}
  then ${sidecarAllocation.nextAttemptAt}
  else now()
end`;

/**
 * Wakes each cleanup on a retired or revoked `sidecarId` that waits for the
 * sidecar or stopped, since its provisioner now confirms removal without the
 * machine. The lease is dropped too, so a pass that started before cannot
 * write a new wait or give up on the sidecar.
 */
export async function wakeCleanupWaitingOnSidecar(
  tx: DBExecutor,
  sidecarId: string,
): Promise<void> {
  const waiting = await tx
    .select({ id: sidecarAllocation.id, status: sidecarAllocation.status })
    .from(sidecarAllocation)
    .where(
      and(eq(sidecarAllocation.sidecarId, sidecarId), cleanupWaitingOnSidecar),
    )
    .for("update");
  for (const allocation of waiting) {
    const stopped = allocation.status === "destroy_failed";
    let status = allocation.status;
    if (stopped)
      status =
        (await heldForWake(tx, allocation.id)) === null
          ? "releasing"
          : "replacing";
    await tx
      .update(sidecarAllocation)
      .set({
        status,
        // A new retry budget, since removal no longer needs the machine.
        ...(stopped ? { destroyAttempts: 0 } : {}),
        connectDeadline: null,
        nextAttemptAt: cleanupWakeAt,
        reconciliationLeaseId: null,
        reconciliationLeaseExpiresAt: null,
        updatedAt: sql`now()`,
      })
      .where(eq(sidecarAllocation.id, allocation.id));
  }
}

// A report, revocation or unregister that ends the sidecar's reconnect window
// holds its row until it commits. Waiting for it lets the deadline written
// next see it.
async function shareAllocationSidecar(tx: DBExecutor, allocationId: string) {
  await tx
    .select({ id: sidecar.id })
    .from(sidecar)
    .where(
      inArray(
        sidecar.id,
        tx
          .select({ sidecarId: sidecarAllocation.sidecarId })
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, allocationId)),
      ),
    )
    .for("share");
}

function leaseCondition(expectedLeaseId?: string) {
  return expectedLeaseId === undefined
    ? []
    : [
        eq(sidecarAllocation.reconciliationLeaseId, expectedLeaseId),
        gt(
          sidecarAllocation.reconciliationLeaseExpiresAt,
          sql`clock_timestamp()`,
        ),
      ];
}

// Stores used only for lifecycle updates cannot accidentally place work without
// the connection's current retained-inventory proof, or report capacity.
export function createSidecarAllocationStore(
  db: DBHandle,
): Omit<
  SidecarAllocationStore,
  "markAllocated" | "createAdopted" | "listProvisionerSidecars"
>;
export function createSidecarAllocationStore(
  db: DBHandle,
  options: Required<SidecarAllocationStoreOptions>,
): SidecarAllocationStore;
export function createSidecarAllocationStore(
  db: DBHandle,
  options?: Required<SidecarAllocationStoreOptions>,
) {
  return buildSidecarAllocationStore(db, options);
}

function buildSidecarAllocationStore(
  db: DBHandle,
  options: SidecarAllocationStoreOptions = {},
) {
  const workflowRunDispatchStore = createWorkflowRunDispatchStore(db);
  const pendingProjections = createWorkflowPendingProjectionStore(db);

  async function lockAllocationWithSidecars(
    tx: DBExecutor,
    condition: SQL | undefined,
    destinationSidecarId?: string,
  ) {
    const [candidate] = await tx
      .select({ sidecarId: sidecarAllocation.sidecarId })
      .from(sidecarAllocation)
      .where(condition);
    if (candidate === undefined) return undefined;
    await lockSidecars(
      tx,
      [candidate.sidecarId, destinationSidecarId].filter((id) => id != null),
    );
    // A move changes status or generation, so rechecking the condition rejects
    // work whose binding moved while the sidecar lock was awaited.
    const [allocation] = await tx
      .select()
      .from(sidecarAllocation)
      .where(condition)
      .for("update");
    return allocation;
  }

  function initializationConditions(
    args: InitializationArgs,
    expectedMarker: string | null,
    { requireCurrentLease = true }: { requireCurrentLease?: boolean } = {},
  ) {
    return and(
      eq(sidecarAllocation.id, args.allocationId),
      eq(sidecarAllocation.anchorRunId, args.anchorRunId),
      eq(sidecarAllocation.tenantId, args.tenantId),
      eq(sidecarAllocation.status, "allocated"),
      eq(sidecarAllocation.generation, args.generation),
      eq(sidecarAllocation.ensureAcceptedGeneration, args.generation),
      ...(requireCurrentLease ? leaseCondition(args.leaseId) : []),
      expectedMarker === null
        ? isNull(sidecarAllocation.initializationLeaseId)
        : eq(sidecarAllocation.initializationLeaseId, expectedMarker),
    );
  }

  async function writeInitialization(
    args: InitializationArgs,
    completion?: {
      readonly publicKey: string;
      readonly credentialRefs: WorkflowRunCredentialRefs;
    },
  ): Promise<boolean> {
    args.signal.throwIfAborted();
    return db.transaction(async (tx) => {
      const condition = initializationConditions(
        args,
        completion === undefined ? null : args.leaseId,
      );
      const [allocation] = await tx
        .select({ id: sidecarAllocation.id })
        .from(sidecarAllocation)
        .where(condition)
        .for("update");
      args.signal.throwIfAborted();
      if (allocation === undefined) return false;
      if (completion !== undefined) {
        const recorded = await recordRunPrincipalKey(
          tx,
          args.tenantId,
          args.anchorRunId,
          completion.publicKey,
        );
        if (!recorded) throw new Error("Initialization anchor is missing");
        // A woken deployment still holds its paused copy's refs, and this
        // copy's replace them, empty ones included.
        await tx
          .update(workflowRun)
          .set({ credentialRefs: completion.credentialRefs })
          .where(eq(workflowRun.id, args.anchorRunId));
        // A woken deployment runs again once the capacity its provisioner
        // placed it on has deployed it, and its held input is delivered from
        // then on. A JS date, as for every standby change.
        await tx
          .update(workflowRun)
          .set({
            standbyState: null,
            standbyStateAt: new Date(),
            standbyWakeAt: null,
            standbyReason: null,
          })
          .where(
            and(
              eq(workflowRun.id, args.anchorRunId),
              eq(workflowRun.standbyState, "resuming"),
            ),
          );
      }
      // Check the lease again: ownership can expire while the transaction holds
      // the allocation lock, such as while a completion waits on the anchor
      // row, and the completion's anchor write then rolls back with this one.
      const [updated] = await tx
        .update(sidecarAllocation)
        .set({
          initializationLeaseId: completion === undefined ? args.leaseId : null,
          // Completion proves the first connection succeeded. A later disconnect
          // acquires this same row lock and starts its own deadline.
          ...(completion === undefined ? {} : { connectDeadline: null }),
        })
        .where(condition)
        .returning({ id: sidecarAllocation.id });
      args.signal.throwIfAborted();
      if (updated === undefined)
        throw new Error("Initialization lease expired");
      return true;
    });
  }

  // A wake that could not place the deployment leaves it paused, saying why,
  // so it can be woken again. The next wake places it anew. A JS date, as
  // for every standby change.
  async function endFailedWake(
    tx: DBExecutor,
    { allocationId, anchorRunId }: HeldDeployment,
    failure: { readonly code: string; readonly message: string },
    now: Date | undefined,
  ): Promise<void> {
    await clearProvisioningAttempts(tx, allocationId);
    await tx
      .update(workflowRun)
      .set({
        standbyState: "paused",
        standbyStateAt: now ?? new Date(),
        standbyReason: `The wake could not place the deployment, which stays paused: ${failure.message}`,
      })
      .where(
        and(
          eq(workflowRun.id, anchorRunId),
          eq(workflowRun.standbyState, "resuming"),
        ),
      );
  }

  // Leaves a deployment with no capacity, holding nothing on any sidecar or
  // provider, until a wake places it again.
  async function writeUnlinked(
    tx: DBExecutor,
    condition: SQL | undefined,
    reason: { readonly code: string; readonly message: string },
    now: Date | SQL,
  ): Promise<SidecarAllocationRow | undefined> {
    const [updated] = await tx
      .update(sidecarAllocation)
      .set({
        status: "unlinked",
        sidecarId: null,
        externalRef: null,
        ensureAcceptedGeneration: null,
        initializationLeaseId: null,
        deploymentCleanupConfirmed: true,
        providerHoldReleased: true,
        nextAttemptAt: null,
        reconciliationLeaseId: null,
        reconciliationLeaseExpiresAt: null,
        connectDeadline: null,
        failureCode: reason.code,
        failureMessage: reason.message,
        updatedAt: now,
      })
      .where(condition)
      .returning();
    return updated;
  }

  async function initializationCompleted(
    tx: DBExecutor,
    args: {
      readonly allocationId: string;
      readonly expectedGeneration: number;
      readonly expectedLeaseId?: string;
    },
  ): Promise<boolean> {
    const [allocation] = await tx
      .select({
        tenantId: sidecarAllocation.tenantId,
        anchorRunId: sidecarAllocation.anchorRunId,
        initializationLeaseId: sidecarAllocation.initializationLeaseId,
      })
      .from(sidecarAllocation)
      .where(
        and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
        ),
      )
      .for("update");
    if (allocation === undefined || allocation.initializationLeaseId !== null)
      return false;
    // Read the key after acquiring the allocation lock, so a completion that
    // committed while we waited is visible even if its response was lost.
    return (
      (await loadRunPrincipalActiveKey(
        tx,
        allocation.tenantId,
        allocation.anchorRunId,
      )) !== null
    );
  }

  // Null once the deployment has initialized: from then on its provisioner is
  // kept, so its earlier failures no longer matter. A wake places a paused
  // deployment anew, so until it initializes again its failures count.
  async function loadProvisioningAttempts(
    executor: DBExecutor,
    args: ProvisioningAttemptsArgs,
    record?: (executor: DBExecutor) => Promise<unknown>,
  ): Promise<readonly SidecarProvisioningAttempt[] | null> {
    if (
      (await runPrincipalHasHeldKey(
        executor,
        args.tenantId,
        args.anchorRunId,
      )) &&
      !(await isResuming(executor, args.anchorRunId))
    )
      return null;
    await record?.(executor);
    return executor
      .select({
        generation: sidecarAllocationAttempt.generation,
        provisionerId: sidecarAllocationAttempt.provisionerId,
        code: sidecarAllocationAttempt.code,
        message: sidecarAllocationAttempt.message,
        retryable: sidecarAllocationAttempt.retryable,
        cleanupRequired: sidecarAllocationAttempt.cleanupRequired,
      })
      .from(sidecarAllocationAttempt)
      .where(eq(sidecarAllocationAttempt.allocationId, args.allocationId))
      .orderBy(asc(sidecarAllocationAttempt.generation));
  }

  async function isResuming(
    executor: DBExecutor,
    anchorRunId: string,
  ): Promise<boolean> {
    const [anchor] = await executor
      .select({ standbyState: workflowRun.standbyState })
      .from(workflowRun)
      .where(eq(workflowRun.id, anchorRunId));
    return anchor?.standbyState === "resuming";
  }

  // The chooser hears of the failed ensures of the placement it is choosing
  // for, and not of those of an earlier one.
  async function clearProvisioningAttempts(
    tx: DBExecutor,
    allocationId: string,
  ): Promise<void> {
    await tx
      .delete(sidecarAllocationAttempt)
      .where(eq(sidecarAllocationAttempt.allocationId, allocationId));
  }

  // Removes the copy and releases its provider hold. For an awake deployment
  // the reconciler then asks for capacity again; a paused one is left
  // unlinked, and one being woken is placed through its provisioner chooser.
  // `endWake` ends a wake whose new copy failed, which leaves the deployment
  // paused.
  async function replace(
    tx: DBExecutor,
    args: Omit<BeginSidecarReplacementArgs, "expectedLeaseId"> & {
      readonly expectedLeaseId?: string;
    },
    endWake?: { readonly code: string; readonly message: string },
  ): Promise<SidecarAllocation | null> {
    const now = databaseTimestamp(args.now);
    const initialized = await initializationCompleted(tx, args);
    if (args.onlyIfInitializationIncomplete && initialized) return null;
    const held = await heldForWake(tx, args.allocationId);
    const endsWake = endWake !== undefined && held?.standbyState === "resuming";
    // An unlink never asks for capacity, so the provisioning budget, its
    // failed ensures and the first-deploy window start again with the wake
    // that places it.
    const restart = initialized || held?.standbyState === "paused" || endsWake;
    // The digest stays: the row still names the sidecar being destroyed,
    // which hosts it for reuse until `destroy` returns, and
    // `bindReplacementSidecar` records the digest of the next sidecar.
    const [updated] = await tx
      .update(sidecarAllocation)
      .set({
        status: "replacing",
        generation: args.expectedGeneration + 1,
        destroyAttempts: 0,
        // Provider acceptance alone does not complete a provisioning sequence.
        // Preserve its budget until a worker has actually initialized.
        ensureAttempts: restart ? 0 : sidecarAllocation.ensureAttempts,
        // A deployed copy's next deploy is a restore, which gets its own time
        // to fail before the Hub gives up on it.
        firstDeployFailedAt: restart
          ? null
          : sidecarAllocation.firstDeployFailedAt,
        deploymentCleanupConfirmed: sql`${sidecarAllocation.ensureAcceptedGeneration} is null`,
        providerHoldReleased: false,
        initializationLeaseId: null,
        ensureAcceptedGeneration: null,
        nextAttemptAt: initialized ? args.firstAttemptAt : args.nextAttemptAt,
        reconciliationLeaseId: null,
        reconciliationLeaseExpiresAt: null,
        connectDeadline: null,
        failureCode: args.failureCode,
        failureMessage: args.failureMessage,
        updatedAt: now,
      })
      .where(
        and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, args.expectedStatus),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
          // A caller without a lease cannot interrupt an active reconciler,
          // but a proven refusal of the initialization it runs can.
          ...(args.expectedLeaseId === undefined &&
          args.expectedInitializationLeaseId === undefined
            ? [
                or(
                  isNull(sidecarAllocation.reconciliationLeaseExpiresAt),
                  lte(
                    sidecarAllocation.reconciliationLeaseExpiresAt,
                    sql`clock_timestamp()`,
                  ),
                ),
              ]
            : []),
          ...(args.expectedInitializationLeaseId !== undefined
            ? [
                eq(
                  sidecarAllocation.initializationLeaseId,
                  args.expectedInitializationLeaseId,
                ),
              ]
            : []),
        ),
      )
      .returning();
    if (updated === undefined) return null;
    if (restart) await clearProvisioningAttempts(tx, updated.id);
    await dropRunTokenSecretsLeavingSidecar(tx, updated);

    // The run principal's active key is durable proof that this
    // allocation generation completed restore and deployment. Retire
    // the key and clear the credential refs with the generation advance
    // so a replacement cannot mistake stale local sidecar state for a
    // restored workflow. Leftover refs are the previous attempt, and a
    // first grant commit would freeze them. The replacement records the
    // key its sidecar reports, which is the retired key again when it
    // reuses the replaced sidecar's disk. The refs update holds the
    // anchor row lock that retiring the key requires, which `heldForWake`
    // already holds for a paused deployment. That one keeps its refs, so a
    // first trigger during the pause commits grants from the paused copy's
    // resolution, as one just before the pause would have.
    if (held === null)
      await tx
        .update(workflowRun)
        .set({ credentialRefs: null })
        .where(eq(workflowRun.id, updated.anchorRunId));
    await retireRunPrincipalKey(tx, updated.tenantId, updated.anchorRunId);
    // A paused deployment stays paused, and a wake places it once the copy
    // is gone.
    if (held !== null) {
      if (endsWake) await endFailedWake(tx, held, endWake, args.now);
      return parseSidecarAllocationRow(updated);
    }
    // The replacement copy starts awake: a standby or pause still wanted is
    // carried out there, a wake has nothing left to do, and an automatic
    // standby still being confirmed is dropped for a fresh check. A JS
    // date, since an answer is matched against this value read back,
    // which drops microseconds.
    const standbyChangedAt = args.now ?? new Date();
    await tx
      .update(workflowRun)
      .set({
        standbyState: "entering",
        standbyStateAt: standbyChangedAt,
        standbyWakeAt: null,
        standbyReason:
          "The deployment moved to replacement capacity, which starts awake",
      })
      .where(
        and(
          eq(workflowRun.id, updated.anchorRunId),
          eq(workflowRun.standbyState, "standby"),
        ),
      );
    await tx
      .update(workflowRun)
      .set({
        standbyState: null,
        standbyStateAt: standbyChangedAt,
      })
      .where(
        and(
          eq(workflowRun.id, updated.anchorRunId),
          inArray(workflowRun.standbyState, ["waking", "confirming"]),
        ),
      );

    return parseSidecarAllocationRow(updated);
  }

  async function insertSidecarIdentity(
    tx: DBExecutor,
    args: {
      sidecarId: string;
      tokenHashSha256: Uint8Array;
      binding: SidecarProvisionerBinding;
      adapterManifestDigest: string;
      now: Date | ReturnType<typeof sql>;
    },
  ): Promise<void> {
    await tx.insert(sidecar).values({
      id: args.sidecarId,
      url: null,
      tokenHashSha256: args.tokenHashSha256,
      ...args.binding,
      adapterManifestDigest: args.adapterManifestDigest,
      status: "offline",
      createdAt: args.now,
      updatedAt: args.now,
    });
  }

  // Lifecycle settles a pending cancellation and its dispatches together after
  // accepted history is recovered. The release already fences delivery.
  async function settleReleasedDispatches(
    tx: DBExecutor,
    anchorRunId: string,
    now: Date | SQL,
  ): Promise<void> {
    if (await hasPendingCancellation(tx, anchorRunId)) return;
    await workflowRunDispatchStore.abandonUnsettled(
      anchorRunId,
      "workflow_capacity_released",
      "Workflow capacity was released before delivery could be confirmed",
      now,
      tx,
    );
  }

  // Locks the anchor whether or not a cancellation is pending. A request
  // takes only the anchor lock, so a caller that read without it could
  // see no request, let one commit, and then fail the run under it.
  async function hasPendingCancellation(
    tx: DBExecutor,
    anchorRunId: string,
  ): Promise<boolean> {
    const [anchor] = await tx
      .select({
        status: workflowRun.status,
        cancellationRequestedAt: workflowRun.cancellationRequestedAt,
      })
      .from(workflowRun)
      .where(eq(workflowRun.id, anchorRunId))
      .for("no key update");
    return (
      anchor !== undefined &&
      isLiveWorkflowRunStatus(anchor.status) &&
      anchor.cancellationRequestedAt !== null
    );
  }

  async function failRunningRuns(
    tx: DBExecutor,
    anchorRunId: string,
    now: Date | ReturnType<typeof sql>,
    failure: { readonly code: string; readonly message: string },
  ): Promise<void> {
    // The first failure of a live deployment is the one its runs failed for.
    await tx
      .update(workflowRun)
      .set({ failureCode: failure.code, failureMessage: failure.message })
      .where(
        and(
          eq(workflowRun.id, anchorRunId),
          isNull(workflowRun.failureCode),
          inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
        ),
      );
    // A pending projection means accepted history may already hold some of
    // these runs' outcomes. Record when the deployment was lost and fail the
    // runs once that history is reconciled.
    if (await pendingProjections.hasAny(anchorRunId, tx)) {
      await tx
        .update(workflowRun)
        .set({ infrastructureFailedAt: now })
        .where(
          and(
            eq(workflowRun.id, anchorRunId),
            isNull(workflowRun.infrastructureFailedAt),
          ),
        );
      return;
    }
    const failed = await failLiveRuns(tx, anchorRunId, now, failure);
    // A failure deferred earlier has nothing left to fail, and applying it
    // later would drop the reason these runs failed for.
    await settleDeferredFailure(tx, anchorRunId, failed);
  }

  // History reconciled meanwhile may have settled the anchor, and then the
  // deferred failure is not why it ended.
  async function settleDeferredFailure(
    tx: DBExecutor,
    anchorRunId: string,
    failed: readonly string[],
  ): Promise<void> {
    await tx
      .update(workflowRun)
      .set({
        infrastructureFailedAt: null,
        ...(failed.includes(anchorRunId)
          ? {}
          : { failureCode: null, failureMessage: null }),
      })
      .where(
        and(
          eq(workflowRun.id, anchorRunId),
          isNotNull(workflowRun.infrastructureFailedAt),
        ),
      );
  }

  async function failLiveRuns(
    tx: DBExecutor,
    anchorRunId: string,
    now: Date | ReturnType<typeof sql>,
    failure?: { readonly code: string; readonly message: string },
  ): Promise<string[]> {
    // Every run failed here carries the deployment's reason: the one its anchor
    // holds, which a deferred failure kept there, or else the one given.
    const [anchor] = await tx
      .select({
        code: workflowRun.failureCode,
        message: workflowRun.failureMessage,
      })
      .from(workflowRun)
      .where(eq(workflowRun.id, anchorRunId));
    const reason =
      anchor?.code != null
        ? { code: anchor.code, message: anchor.message }
        : failure;
    // Fail every live run anchored here -- both "running" runs and a "deployed"
    // anchor torn down before its first trigger -- so a release settles them.
    const failedRuns = await tx
      .update(workflowRun)
      .set({
        status: "failed",
        endedAt: now,
        ...(reason !== undefined
          ? {
              failureCode: sql`coalesce(${workflowRun.failureCode}, ${reason.code})`,
              failureMessage: sql`coalesce(${workflowRun.failureMessage}, ${reason.message})`,
            }
          : {}),
      })
      .where(
        and(
          eq(workflowRun.anchorRunId, anchorRunId),
          inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
        ),
      )
      .returning({ id: workflowRun.id, tenantId: workflowRun.tenantId });
    const [failedRun] = failedRuns;
    if (failedRun !== undefined) {
      await deactivateRunPrincipals(
        tx,
        failedRun.tenantId,
        failedRuns.map(({ id }) => id),
        now,
      );
      // The deployment ends here, so every approval of it expires, one of
      // a run that ended earlier included.
      await expireDeploymentApprovals(tx, anchorRunId, now);
    }
    return failedRuns.map(({ id }) => id);
  }

  async function beginRelease(
    args: BeginSidecarReleaseArgs,
    tx?: DBExecutor,
  ): Promise<SidecarAllocation | null> {
    if (tx === undefined)
      return db.transaction((released) => beginRelease(args, released));
    const now = databaseTimestamp(args.now);
    const [updated] = await tx
      .update(sidecarAllocation)
      .set({
        status: "releasing",
        generation: args.expectedGeneration + 1,
        destroyAttempts: 0,
        // Replacement clears ensure acceptance before removing the old copy.
        // Preserve that cleanup obligation when release interrupts replacement.
        // An unlinked deployment holds nothing.
        deploymentCleanupConfirmed: sql`case when ${sidecarAllocation.status} in ('replacing', 'unlinked') then ${sidecarAllocation.deploymentCleanupConfirmed} else ${sidecarAllocation.ensureAcceptedGeneration} is null end`,
        // Abandoning replacement does not create another provider hold.
        providerHoldReleased: sql`case when ${sidecarAllocation.status} in ('replacing', 'unlinked') then ${sidecarAllocation.providerHoldReleased} else false end`,
        initializationLeaseId: null,
        nextAttemptAt: now,
        reconciliationLeaseId: null,
        reconciliationLeaseExpiresAt: null,
        // Preserve the disconnect window for an initialized deployment or
        // replacement cleanup, which has already retired the run's key.
        // A first-connect deadline does not bound subsequent cleanup waiting.
        connectDeadline: sql`case when ${sidecarAllocation.status} = 'replacing' or ${runPrincipalHasActiveKey(sidecarAllocation.tenantId, sidecarAllocation.anchorRunId)} then ${sidecarAllocation.connectDeadline} else null end`,
        // Placement and initialization retry diagnostics are not release causes.
        // Preserve a recorded workflow failure, or the reason supplied by release.
        failureCode:
          args.failureCode ??
          sql`(select ${workflowRun.failureCode} from ${workflowRun} where ${workflowRun.id} = ${sidecarAllocation.anchorRunId})`,
        failureMessage:
          args.failureMessage ??
          (args.failureCode === undefined
            ? sql`(select ${workflowRun.failureMessage} from ${workflowRun} where ${workflowRun.id} = ${sidecarAllocation.anchorRunId})`
            : null),
        updatedAt: now,
      })
      .where(
        and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, args.expectedStatus),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
          // An ordinary caller cannot interrupt an active reconciler. A
          // definitive initialization refusal instead owns the exact attempt
          // marker, which outlives a disconnect's reconciliation lease.
          ...(args.expectedLeaseId === undefined &&
          args.expectedInitializationLeaseId === undefined
            ? [
                or(
                  isNull(sidecarAllocation.reconciliationLeaseExpiresAt),
                  lte(
                    sidecarAllocation.reconciliationLeaseExpiresAt,
                    sql`clock_timestamp()`,
                  ),
                ),
              ]
            : []),
          ...(args.expectedInitializationLeaseId !== undefined
            ? [
                eq(
                  sidecarAllocation.initializationLeaseId,
                  args.expectedInitializationLeaseId,
                ),
              ]
            : []),
        ),
      )
      .returning();
    if (updated === undefined) return null;
    // Release can leave the runs live, tokens and all, until their history
    // settles.
    await dropRunTokenSecretsLeavingSidecar(tx, updated);
    return parseSidecarAllocationRow(updated);
  }

  async function releaseFailedAllocation(
    tx: DBExecutor,
    args: FailedAllocationArgs,
  ): Promise<SidecarAllocation | null> {
    const held = await heldForWake(tx, args.allocationId);
    if (held !== null) return removeHeldCopy(tx, args, held);
    const now = databaseTimestamp(args.now);
    let releasing: SidecarAllocation | null;
    if (args.expectedStatus === "replacing") {
      // This generation already fences the old copy for cleanup. Giving up
      // replacement must preserve its proofs, attempts and disconnect window.
      const [updated] = await tx
        .update(sidecarAllocation)
        .set({
          status: "releasing",
          failureCode: args.failureCode,
          failureMessage: args.failureMessage,
          nextAttemptAt: now,
          reconciliationLeaseId: null,
          reconciliationLeaseExpiresAt: null,
          updatedAt: now,
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.status, args.expectedStatus),
            eq(sidecarAllocation.generation, args.expectedGeneration),
            ...leaseCondition(args.expectedLeaseId),
          ),
        )
        .returning();
      releasing =
        updated === undefined ? null : parseSidecarAllocationRow(updated);
    } else {
      releasing = await beginRelease(args, tx);
    }
    if (releasing === null) return null;
    // Confirmed removal leaves the requested cancellation and its dispatches
    // to lifecycle after accepted-history recovery.
    if (
      releasing.deploymentCleanupConfirmed &&
      (await hasPendingCancellation(tx, releasing.anchorRunId))
    )
      return releasing;
    await failRunningRuns(tx, releasing.anchorRunId, now, {
      code: args.failureCode,
      message: args.failureMessage,
    });
    await workflowRunDispatchStore.abandonUnsettled(
      releasing.anchorRunId,
      args.failureCode,
      args.failureMessage,
      now,
      tx,
    );
    return releasing;
  }

  // A paused deployment's runs are at rest with their history on the Hub, so
  // a failure removes its copy as a pause does instead of failing them, and
  // a wake in progress ends. A replacement already removing capacity carries
  // on, with nothing left to place afterwards.
  async function removeHeldCopy(
    tx: DBExecutor,
    args: FailedAllocationArgs,
    held: HeldDeployment,
  ): Promise<SidecarAllocation | null> {
    const failure = { code: args.failureCode, message: args.failureMessage };
    if (args.expectedStatus !== "replacing") {
      const at = args.now ?? new Date();
      return replace(
        tx,
        {
          ...args,
          expectedStatus: args.expectedStatus,
          nextAttemptAt: at,
          firstAttemptAt: at,
          now: at,
        },
        failure,
      );
    }
    const now = databaseTimestamp(args.now);
    const [updated] = await tx
      .update(sidecarAllocation)
      .set({
        ensureAttempts: 0,
        firstDeployFailedAt: null,
        failureCode: failure.code,
        failureMessage: failure.message,
        nextAttemptAt: now,
        reconciliationLeaseId: null,
        reconciliationLeaseExpiresAt: null,
        updatedAt: now,
      })
      .where(
        and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, "replacing"),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
        ),
      )
      .returning();
    if (updated === undefined) return null;
    if (held.standbyState === "resuming")
      await endFailedWake(tx, held, failure, args.now);
    return parseSidecarAllocationRow(updated);
  }

  async function insertAdopted(
    tx: DBExecutor,
    args: CreateAdoptedSidecarAllocationArgs,
  ): Promise<SidecarAllocation> {
    // Adopting a probe places a deployment on its sidecar, so it is held to
    // the same reuse and room checks as a placement through `markAllocated`.
    await placeDeploymentOnSidecar(tx, {
      ...options,
      sidecarId: args.sidecarId,
      binding: {
        provisionerId: args.provisionerId,
        provisionerApiVersion: args.provisionerApiVersion,
        provisionerBindingFingerprint: args.provisionerBindingFingerprint,
      },
      adapterManifestDigest: args.adapterManifestDigest,
      deployment: {
        allocationId: args.id,
        tenantId: args.tenantId,
        anchorRunId: args.anchorRunId,
      },
    });
    const createdAt = databaseTimestamp(args.now);
    const [inserted] = await tx
      .insert(sidecarAllocation)
      .values({
        id: args.id,
        anchorRunId: args.anchorRunId,
        tenantId: args.tenantId,
        provisionerId: args.provisionerId,
        provisionerApiVersion: args.provisionerApiVersion,
        provisionerBindingFingerprint: args.provisionerBindingFingerprint,
        sidecarId: args.sidecarId,
        adapterManifestDigest: args.adapterManifestDigest,
        status: "allocated",
        generation: args.generation,
        ensureAcceptedGeneration: args.generation,
        ...(args.externalRef !== undefined
          ? { externalRef: args.externalRef }
          : {}),
        connectDeadline: args.connectDeadline,
        maxDisconnectedMs: args.maxDisconnectedMs,
        nextAttemptAt: createdAt,
        createdAt,
        updatedAt: createdAt,
      })
      .returning();
    if (inserted === undefined) {
      throw new Error(
        `sidecarAllocationStore.createAdopted: insert returned no row for ${args.id}`,
      );
    }
    return parseSidecarAllocationRow(inserted);
  }

  return {
    beginInitialization(args: InitializationArgs) {
      return writeInitialization(args);
    },

    async completeInitialization(
      args: InitializationArgs & {
        readonly publicKey: string;
        readonly credentialRefs: WorkflowRunCredentialRefs;
      },
    ): Promise<boolean> {
      return writeInitialization(args, args);
    },

    async clearUnsentInitialization(
      args: InitializationArgs,
    ): Promise<boolean> {
      // No signal gate: the sole caller invokes this only for a proven-unsent
      // frame, which is reachable precisely when the attempt was cancelled.
      // The WHERE clause is the guard. Marker equality proves no newer
      // attempt began, and generation/status equality proves the allocation
      // did not move on. The reconciliation lease is deliberately not
      // required: a disconnect nulls the lease while leaving this attempt's
      // marker behind, and only this attempt's own clear may remove it.
      const [updated] = await db
        .update(sidecarAllocation)
        .set({ initializationLeaseId: null })
        .where(
          initializationConditions(args, args.leaseId, {
            requireCurrentLease: false,
          }),
        )
        .returning({ id: sidecarAllocation.id });
      return updated !== undefined;
    },

    async rejectInitialization(
      args: InitializationArgs & { readonly message: string },
    ): Promise<SidecarAllocation | null> {
      // Like an unsent rollback, a proven refusal remains valid after lease
      // cancellation. Lock the attempt marker before changing either the
      // allocation or its runs; a completion or newer generation wins otherwise.
      return db.transaction(async (tx) => {
        const [allocation] = await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(
            initializationConditions(args, args.leaseId, {
              requireCurrentLease: false,
            }),
          )
          .for("update");
        if (allocation === undefined) return null;
        return releaseFailedAllocation(tx, {
          allocationId: args.allocationId,
          expectedStatus: "allocated",
          expectedGeneration: args.generation,
          expectedInitializationLeaseId: args.leaseId,
          failureCode: "sidecar_deployment_rejected",
          failureMessage: args.message,
        });
      });
    },

    async createPending(
      args: CreatePendingSidecarAllocationArgs,
      tx?: DBExecutor,
    ): Promise<SidecarAllocation> {
      const executor = tx ?? db;
      const [anchor] = await executor
        .select({
          tenantId: workflowRun.tenantId,
          anchorRunId: workflowRun.anchorRunId,
          status: workflowRun.status,
        })
        .from(workflowRun)
        .where(eq(workflowRun.id, args.anchorRunId))
        .limit(1);
      if (anchor === undefined) {
        throw new Error(
          `sidecarAllocationStore.createPending: anchor run ${args.anchorRunId} does not exist`,
        );
      }
      if (
        anchor.tenantId !== args.tenantId ||
        anchor.anchorRunId !== args.anchorRunId
      ) {
        throw new Error(
          `sidecarAllocationStore.createPending: run ${args.anchorRunId} is not an anchor for tenant ${args.tenantId}`,
        );
      }
      if (!isLiveWorkflowRunStatus(anchor.status)) {
        throw new Error(
          `sidecarAllocationStore.createPending: anchor run ${args.anchorRunId} is ${anchor.status}, expected a live run`,
        );
      }
      const launchSpec = await executor.query.workflowRunLaunchSpec.findFirst({
        columns: { anchorRunId: true },
        where: eq(workflowRunLaunchSpec.anchorRunId, args.anchorRunId),
      });
      if (launchSpec === undefined) {
        throw new Error(
          `sidecarAllocationStore.createPending: anchor run ${args.anchorRunId} has no launch specification`,
        );
      }
      if (args.provisionerApiVersion !== 2) {
        throw new Error(
          "sidecarAllocationStore.createPending: unsupported API version",
        );
      }
      const now = databaseTimestamp(args.now);
      const [inserted] = await executor
        .insert(sidecarAllocation)
        .values({
          id: args.id,
          anchorRunId: args.anchorRunId,
          tenantId: args.tenantId,
          provisionerId: args.provisionerId,
          provisionerApiVersion: args.provisionerApiVersion,
          provisionerBindingFingerprint: args.provisionerBindingFingerprint,
          adapterManifestDigest: args.adapterManifestDigest,
          status: "pending",
          generation: 0,
          maxDisconnectedMs: args.maxDisconnectedMs,
          nextAttemptAt: now,
          createdAt: now,
          updatedAt: now,
        })
        .returning();
      if (inserted === undefined) {
        throw new Error(
          `sidecarAllocationStore.createPending: insert returned no row for ${args.id}`,
        );
      }
      return parseSidecarAllocationRow(inserted);
    },

    async createAdopted(
      args: CreateAdoptedSidecarAllocationArgs,
      tx?: DBExecutor,
    ): Promise<SidecarAllocation> {
      return tx === undefined
        ? db.transaction((inner) => insertAdopted(inner, args))
        : insertAdopted(tx, args);
    },

    async bindInitialSidecar(
      args: BindInitialSidecarArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction(async (tx) => {
        const [allocation] = await tx
          .select()
          .from(sidecarAllocation)
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              ...leaseCondition(args.expectedLeaseId),
            ),
          )
          .limit(1)
          .for("update");
        if (
          allocation === undefined ||
          allocation.status !== "pending" ||
          allocation.generation !== args.expectedGeneration ||
          (args.expectedLeaseId !== undefined &&
            allocation.reconciliationLeaseId !== args.expectedLeaseId)
        ) {
          return null;
        }
        const now = databaseTimestamp(args.now);
        await insertSidecarIdentity(tx, {
          sidecarId: args.sidecarId,
          tokenHashSha256: args.tokenHashSha256,
          binding: allocationBinding(allocation),
          adapterManifestDigest: args.adapterManifestDigest,
          now,
        });
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            sidecarId: args.sidecarId,
            adapterManifestDigest: args.adapterManifestDigest,
            status: "provisioning",
            generation: args.expectedGeneration + 1,
            ensureAttempts: sql`${sidecarAllocation.ensureAttempts} + 1`,
            deploymentCleanupConfirmed: false,
            providerHoldReleased: false,
            ensureAcceptedGeneration: null,
            externalRef: null,
            connectDeadline: args.connectDeadline,
            nextAttemptAt: now,
            failureCode: null,
            failureMessage: null,
            updatedAt: now,
          })
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              eq(sidecarAllocation.status, "pending"),
              eq(sidecarAllocation.generation, args.expectedGeneration),
              ...leaseCondition(args.expectedLeaseId),
            ),
          )
          .returning();
        if (updated === undefined) {
          throw new Error(
            `sidecarAllocationStore.bindInitialSidecar: locked allocation ${args.allocationId} changed before update`,
          );
        }
        return parseSidecarAllocationRow(updated);
      });
    },

    async bindReplacementSidecar(
      args: BindReplacementSidecarArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, "replacing"),
          eq(sidecarAllocation.generation, args.generation),
          eq(sidecarAllocation.deploymentCleanupConfirmed, true),
          eq(sidecarAllocation.providerHoldReleased, true),
          ...leaseCondition(args.expectedLeaseId),
        );
        const allocation = await lockAllocationWithSidecars(tx, condition);
        if (allocation === undefined) return null;
        const now = databaseTimestamp(args.now);
        await insertSidecarIdentity(tx, {
          sidecarId: args.sidecarId,
          tokenHashSha256: args.tokenHashSha256,
          binding: args.binding,
          adapterManifestDigest: args.adapterManifestDigest,
          now,
        });
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            ...args.binding,
            sidecarId: args.sidecarId,
            adapterManifestDigest: args.adapterManifestDigest,
            status: "provisioning",
            // A delayed cleanup hello must not match the replacement binding.
            generation: args.generation + 1,
            ensureAttempts: sql`${sidecarAllocation.ensureAttempts} + 1`,
            deploymentCleanupConfirmed: false,
            providerHoldReleased: false,
            ensureAcceptedGeneration: null,
            externalRef: null,
            connectDeadline: args.connectDeadline,
            nextAttemptAt: now,
            destroyAttempts: sql`${sidecarAllocation.destroyAttempts} + 1`,
            failureCode: null,
            failureMessage: null,
            updatedAt: now,
          })
          .where(condition)
          .returning();
        if (updated === undefined) {
          throw new Error(
            `sidecarAllocationStore.bindReplacementSidecar: locked allocation ${args.allocationId} changed before update`,
          );
        }
        return parseSidecarAllocationRow(updated);
      });
    },

    /**
     * Returns a generation whose ensure was rejected to `pending` under the
     * provisioner chosen for its next ensure. A rejected ensure started
     * nothing, so no cleanup precedes that ensure; the caller has retired the
     * rejected sidecar identity.
     */
    async rebindAfterEnsureRejection(
      args: RebindRejectedSidecarAllocationArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, "provisioning"),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
        );
        if ((await lockAllocationWithSidecars(tx, condition)) === undefined)
          return null;
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            ...args.binding,
            sidecarId: null,
            status: "pending",
            // A late hello of the rejected generation must not match the next.
            generation: args.expectedGeneration + 1,
            connectDeadline: null,
            nextAttemptAt: args.nextAttemptAt,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            failureCode: args.failureCode,
            failureMessage: args.failureMessage,
            updatedAt: databaseTimestamp(args.now),
          })
          .where(condition)
          .returning();
        if (updated === undefined) {
          throw new Error(
            `sidecarAllocationStore.rebindAfterEnsureRejection: locked allocation ${args.allocationId} changed before update`,
          );
        }
        return parseSidecarAllocationRow(updated);
      });
    },

    /**
     * Records the provisioner's acceptance of a generation. Throws
     * `SidecarReuseRejectedError` when it placed the generation on a sidecar
     * it cannot reuse, or `SidecarInventoryUnavailableError` while inventory is
     * unknown. Either failure leaves the allocation unchanged.
     */
    async markAllocated(
      args: MarkSidecarAllocatedArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, "provisioning"),
          eq(sidecarAllocation.generation, args.generation),
          ...leaseCondition(args.expectedLeaseId),
        );
        const allocation = await lockAllocationWithSidecars(
          tx,
          condition,
          args.sidecarId,
        );
        if (allocation === undefined) return null;
        const boundSidecarId = allocation.sidecarId;
        const reusedSidecarId =
          args.sidecarId !== undefined && args.sidecarId !== boundSidecarId
            ? args.sidecarId
            : undefined;
        if (reusedSidecarId !== undefined) {
          await placeDeploymentOnSidecar(tx, {
            ...options,
            sidecarId: reusedSidecarId,
            binding: allocationBinding(allocation),
            adapterManifestDigest: allocation.adapterManifestDigest,
            deployment: {
              allocationId: allocation.id,
              tenantId: allocation.tenantId,
              anchorRunId: allocation.anchorRunId,
            },
          });
        }
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            status: "allocated",
            ...(reusedSidecarId !== undefined
              ? { sidecarId: reusedSidecarId }
              : {}),
            ensureAcceptedGeneration: args.generation,
            externalRef: args.externalRef ?? null,
            nextAttemptAt: sidecarAllocation.connectDeadline,
            failureCode: null,
            failureMessage: null,
            updatedAt: databaseTimestamp(args.now),
          })
          .where(condition)
          .returning();
        if (updated === undefined) {
          throw new Error(
            `sidecarAllocationStore.markAllocated: locked allocation ${args.allocationId} changed before update`,
          );
        }
        if (reusedSidecarId !== undefined && boundSidecarId !== null) {
          await tx.delete(sidecar).where(eq(sidecar.id, boundSidecarId));
        }
        if (args.scope !== undefined && updated.sidecarId !== null)
          await recordSidecarScope(tx, {
            sidecarId: updated.sidecarId,
            scope: args.scope,
            now: databaseTimestamp(args.now),
          });
        return parseSidecarAllocationRow(updated);
      });
    },

    async scheduleRetry(
      args: ScheduleSidecarAllocationRetryArgs,
    ): Promise<SidecarAllocation | null> {
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          nextAttemptAt:
            args.minimumDelayMs === undefined
              ? args.nextAttemptAt
              : sql`greatest(${sql.param(args.nextAttemptAt, sidecarAllocation.nextAttemptAt)}, clock_timestamp() + (${args.minimumDelayMs} * interval '1 millisecond'))`,
          reconciliationLeaseId: null,
          reconciliationLeaseExpiresAt: null,
          ...(args.attempt === "destroy"
            ? { destroyAttempts: sql`${sidecarAllocation.destroyAttempts} + 1` }
            : {}),
          ...(args.failure !== undefined
            ? {
                failureCode: args.failure.code,
                failureMessage: args.failure.message,
              }
            : {}),
          ...(args.firstDeployFailedAt !== undefined
            ? { firstDeployFailedAt: args.firstDeployFailedAt }
            : {}),
          updatedAt: databaseTimestamp(args.now),
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.status, args.expectedStatus),
            eq(sidecarAllocation.generation, args.expectedGeneration),
            ...leaseCondition(args.expectedLeaseId),
          ),
        )
        .returning();
      return updated === undefined ? null : parseSidecarAllocationRow(updated);
    },

    async confirmDeploymentCleanup(args: {
      readonly allocationId: string;
      readonly generation: number;
      readonly expectedLeaseId: string;
      readonly now?: Date;
    }): Promise<boolean> {
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          deploymentCleanupConfirmed: true,
          connectDeadline: null,
          updatedAt: databaseTimestamp(args.now),
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.generation, args.generation),
            inArray(sidecarAllocation.status, ["releasing", "replacing"]),
            ...leaseCondition(args.expectedLeaseId),
          ),
        )
        .returning({ id: sidecarAllocation.id });
      return updated !== undefined;
    },

    /** Records that no sidecar runs with `sidecarId`; see `retireSidecar`. */
    async retireSidecar(args: {
      readonly sidecarId: string;
      readonly now?: Date;
    }): Promise<void> {
      await db.transaction((tx) =>
        retireSidecar(tx, {
          sidecarId: args.sidecarId,
          now: databaseTimestamp(args.now),
        }),
      );
    },

    /**
     * Records a failed ensure of a deployment that has never initialized and
     * returns its failed ensures, oldest first. Returns null, recording
     * nothing, for a deployment that has. A generation already recorded keeps
     * its first record.
     */
    async recordProvisioningAttempt(
      args: RecordSidecarProvisioningAttemptArgs,
    ): Promise<readonly SidecarProvisioningAttempt[] | null> {
      return db.transaction((tx) =>
        loadProvisioningAttempts(tx, args, (executor) =>
          executor
            .insert(sidecarAllocationAttempt)
            .values({
              allocationId: args.allocationId,
              ...args.attempt,
              createdAt: databaseTimestamp(args.now),
            })
            .onConflictDoNothing(),
        ),
      );
    },

    /**
     * The failed ensures of the placement under way, oldest first: a
     * deployment's first, or a wake's. Null for a deployment that has
     * initialized and is not being woken.
     */
    async listProvisioningAttempts(
      args: ProvisioningAttemptsArgs,
    ): Promise<readonly SidecarProvisioningAttempt[] | null> {
      return loadProvisioningAttempts(db, args);
    },

    /** See `retireProvisionerSidecar`. */
    async retireProvisionerSidecar(args: {
      readonly sidecarId: string;
      readonly binding: SidecarProvisionerBinding;
      readonly endReconnectWindow: boolean;
      readonly isConnected: AllocationConnectionCheck;
      readonly now?: Date;
    }): Promise<ProvisionerSidecarRetirement | null> {
      return db.transaction((tx) =>
        retireProvisionerSidecar(tx, {
          sidecarId: args.sidecarId,
          binding: args.binding,
          endReconnectWindow: args.endReconnectWindow,
          isConnected: args.isConnected,
          now: databaseTimestamp(args.now),
        }),
      );
    },

    /** See `retireIdleProvisionerSidecar`. */
    async retireIdleProvisionerSidecar(args: {
      readonly sidecarId: string;
      readonly binding: SidecarProvisionerBinding;
      readonly now?: Date;
    }): Promise<RetireIdleSidecarResult> {
      return db.transaction((tx) =>
        retireIdleProvisionerSidecar(tx, {
          sidecarId: args.sidecarId,
          binding: args.binding,
          now: databaseTimestamp(args.now),
        }),
      );
    },

    /** See `listProvisionerSidecars`. */
    async listProvisionerSidecars(
      binding: SidecarProvisionerBinding,
      filter: { readonly sidecarIds?: readonly string[] } = {},
    ): Promise<readonly SidecarView[]> {
      // Copy only `sidecarIds`: keys a provisioner adds pass validation and must
      // not override the Hub's options.
      const { sidecarIds } = filter;
      return db.transaction(
        (tx) =>
          listProvisionerSidecars(tx, {
            ...options,
            ...(sidecarIds === undefined ? {} : { sidecarIds }),
            binding,
          }),
        { isolationLevel: "repeatable read", accessMode: "read only" },
      );
    },

    async confirmProviderRelease(args: {
      readonly allocationId: string;
      readonly generation: number;
      readonly expectedLeaseId: string;
      readonly now?: Date;
    }): Promise<boolean> {
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          providerHoldReleased: true,
          updatedAt: databaseTimestamp(args.now),
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.generation, args.generation),
            inArray(sidecarAllocation.status, ["releasing", "replacing"]),
            ...leaseCondition(args.expectedLeaseId),
          ),
        )
        .returning({ id: sidecarAllocation.id });
      return updated !== undefined;
    },

    /** Record observed cleanup connectivity without releasing the reconciliation lease. */
    async recordCleanupConnection(args: {
      readonly allocationId: string;
      readonly generation: number;
      readonly expectedLeaseId: string;
      readonly connected: boolean;
      readonly now?: Date;
    }): Promise<SidecarAllocation | null> {
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          connectDeadline: args.connected
            ? null
            : sql`coalesce(${sidecarAllocation.connectDeadline}, ${disconnectDeadline(args.now)})`,
          updatedAt: databaseTimestamp(args.now),
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            inArray(sidecarAllocation.status, ["releasing", "replacing"]),
            eq(sidecarAllocation.generation, args.generation),
            ...leaseCondition(args.expectedLeaseId),
          ),
        )
        .returning();
      return updated === undefined ? null : parseSidecarAllocationRow(updated);
    },

    // Provisioning is replaced because nothing has run. An allocated
    // generation is replaced only when the caller names that status: a
    // parked run, whose committed log is enough to continue.
    async beginReplacement(
      args: BeginSidecarReplacementArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction((tx) => replace(tx, args));
    },

    /**
     * Begin removing the copy of a paused deployment whose pause asked for
     * its capacity to be released. The reconciler removes it and releases the
     * provider hold as for a replacement, and then leaves the deployment
     * `unlinked`. Null when the deployment is not paused with a release asked
     * of it, or the allocation is not an allocated generation of
     * `expectedGeneration`. A wake's new copy is never removed here: the
     * deployment is `resuming` while it is placed.
     */
    async beginUnlink(
      args: BeginSidecarUnlinkArgs,
      tx: DBExecutor,
    ): Promise<SidecarAllocation | null> {
      const held = await heldForWake(tx, args.allocationId);
      if (held?.standbyState !== "paused" || !held.releaseCapacity) return null;
      const at = args.now ?? new Date();
      return replace(tx, {
        allocationId: args.allocationId,
        expectedStatus: "allocated",
        expectedGeneration: args.expectedGeneration,
        nextAttemptAt: at,
        firstAttemptAt: at,
        failureCode: args.reasonCode,
        failureMessage: args.reasonMessage,
        now: at,
      });
    },

    /**
     * Place an unlinked deployment again for its wake. It resumes as a
     * replacement whose cleanup is done: the reconciler asks the chooser for
     * a provisioner and restores the runs there from the Hub's history. Its
     * earlier failed ensures are dropped, so the chooser sees only those of
     * this wake.
     */
    async beginResume(
      args: BeginSidecarResumeArgs,
      tx: DBExecutor,
    ): Promise<SidecarAllocation | null> {
      const now = databaseTimestamp(args.now);
      const [updated] = await tx
        .update(sidecarAllocation)
        .set({
          status: "replacing",
          generation: args.expectedGeneration + 1,
          ensureAttempts: 0,
          destroyAttempts: 0,
          firstDeployFailedAt: null,
          deploymentCleanupConfirmed: true,
          providerHoldReleased: true,
          nextAttemptAt: now,
          failureCode: args.reasonCode,
          failureMessage: args.reasonMessage,
          updatedAt: now,
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.status, "unlinked"),
            eq(sidecarAllocation.generation, args.expectedGeneration),
          ),
        )
        .returning();
      if (updated === undefined) return null;
      await clearProvisioningAttempts(tx, updated.id);
      return parseSidecarAllocationRow(updated);
    },

    /**
     * Leave a paused deployment whose copy is removed and whose provider hold
     * is released `unlinked`, keeping why it was removed. Returns
     * `not_paused` when the deployment is no longer paused, and null when the
     * allocation moved on.
     */
    async unlinkPausedDeployment(
      args: UnlinkPausedSidecarAllocationArgs,
    ): Promise<"unlinked" | "not_paused" | null> {
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, "replacing"),
          eq(sidecarAllocation.generation, args.generation),
          eq(sidecarAllocation.deploymentCleanupConfirmed, true),
          eq(sidecarAllocation.providerHoldReleased, true),
          ...leaseCondition(args.expectedLeaseId),
        );
        const allocation = await lockAllocationWithSidecars(tx, condition);
        if (allocation === undefined) return null;
        const held = await heldForWake(tx, args.allocationId);
        if (held?.standbyState !== "paused") return "not_paused";
        // A cleanup that stopped and then resumed is not why the copy went.
        const reason =
          allocation.failureCode === null ||
          CLEANUP_STOP_FAILURE_CODES.includes(allocation.failureCode)
            ? {
                code: "workflow_paused",
                message: "The deployment was paused and its copy removed",
              }
            : {
                code: allocation.failureCode,
                message: allocation.failureMessage ?? allocation.failureCode,
              };
        const unlinked = await writeUnlinked(
          tx,
          condition,
          reason,
          databaseTimestamp(args.now),
        );
        return unlinked === undefined ? null : "unlinked";
      });
    },

    beginRelease,

    /**
     * Fail the live runs of a deployment its sidecar reported stopped, and
     * keep the capacity: the stopped copy's files stay for inspection until
     * the retention for failed runs releases them. The allocation then rests
     * on its connection as a ready one does, keeping the reason it failed. A
     * paused deployment's copy is removed instead and the deployment stays
     * paused, as is one being woken, whose wake ends; its allocation comes
     * back `replacing`, at its next generation. Null when the allocation is
     * not the allocated generation the caller named.
     */
    async failStoppedDeployment(
      args: FailStoppedSidecarDeploymentArgs,
    ): Promise<SidecarAllocation | null> {
      const now = databaseTimestamp(args.now);
      return db.transaction(async (tx) => {
        if ((await heldForWake(tx, args.allocationId)) !== null) {
          const at = args.now ?? new Date();
          const replacing = await replace(
            tx,
            {
              allocationId: args.allocationId,
              expectedStatus: "allocated",
              expectedGeneration: args.expectedGeneration,
              expectedLeaseId: args.expectedLeaseId,
              nextAttemptAt: at,
              firstAttemptAt: at,
              failureCode: args.failureCode,
              failureMessage: args.failureMessage,
              now: at,
            },
            { code: args.failureCode, message: args.failureMessage },
          );
          return replacing;
        }
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            failureCode: args.failureCode,
            failureMessage: args.failureMessage,
            updatedAt: now,
          })
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              eq(sidecarAllocation.status, "allocated"),
              eq(sidecarAllocation.generation, args.expectedGeneration),
              ...leaseCondition(args.expectedLeaseId),
            ),
          )
          .returning({ anchorRunId: sidecarAllocation.anchorRunId });
        if (updated === undefined) return null;
        await failRunningRuns(tx, updated.anchorRunId, now, {
          code: args.failureCode,
          message: args.failureMessage,
        });
        await workflowRunDispatchStore.abandonUnsettled(
          updated.anchorRunId,
          args.failureCode,
          args.failureMessage,
          now,
          tx,
        );
        // Settles it as `markConnectionReady` does, under the same conditions.
        // An allocation whose ensure is not accepted or whose initialization is
        // still in flight keeps its schedule and lease, so the work that owns
        // it settles it.
        await tx
          .update(sidecarAllocation)
          .set({
            connectDeadline: null,
            nextAttemptAt: null,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            updatedAt: now,
          })
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              eq(sidecarAllocation.status, "allocated"),
              eq(sidecarAllocation.generation, args.expectedGeneration),
              eq(
                sidecarAllocation.ensureAcceptedGeneration,
                args.expectedGeneration,
              ),
              isNull(sidecarAllocation.initializationLeaseId),
              ...leaseCondition(args.expectedLeaseId),
            ),
          );
        const [settled] = await tx
          .select()
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, args.allocationId));
        return settled === undefined
          ? null
          : parseSidecarAllocationRow(settled);
      });
    },

    async beginUnrecoverableRelease(
      args: BeginUnrecoverableSidecarReleaseArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction(async (tx) => {
        if (
          args.onlyIfInitializationIncomplete &&
          (await initializationCompleted(tx, args))
        )
          return null;
        return releaseFailedAllocation(tx, args);
      });
    },

    async markReleased(
      args: MarkSidecarReleasedArgs,
    ): Promise<SidecarAllocation | null> {
      const now = databaseTimestamp(args.now);
      const cleanupFailure = inArray(
        sidecarAllocation.failureCode,
        CLEANUP_STOP_FAILURE_CODES,
      );
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, "releasing"),
          eq(sidecarAllocation.generation, args.generation),
          // An allocation that never bound capacity has nothing to clean up.
          or(
            isNull(sidecarAllocation.sidecarId),
            and(
              eq(sidecarAllocation.deploymentCleanupConfirmed, true),
              eq(sidecarAllocation.providerHoldReleased, true),
            ),
          ),
          ...leaseCondition(args.expectedLeaseId),
        );
        if ((await lockAllocationWithSidecars(tx, condition)) === undefined)
          return null;
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            status: "released",
            deploymentCleanupConfirmed: true,
            providerHoldReleased: true,
            failureCode: sql`case when ${cleanupFailure} then null else ${sidecarAllocation.failureCode} end`,
            failureMessage: sql`case when ${cleanupFailure} then null else ${sidecarAllocation.failureMessage} end`,
            nextAttemptAt: null,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            connectDeadline: null,
            destroyAttempts: sql`${sidecarAllocation.destroyAttempts} + 1`,
            updatedAt: now,
          })
          .where(condition)
          .returning();
        if (updated === undefined) return null;
        await settleReleasedDispatches(tx, updated.anchorRunId, now);
        return parseSidecarAllocationRow(updated);
      });
    },

    /**
     * Releases an allocation whose automatic cleanup stopped, on a principal's
     * word that its copy and provider hold are gone. Nothing here verifies that;
     * the caller owns the claim, and the row records who made it.
     */
    async releaseStoppedCleanup(
      args: ReleaseStoppedSidecarCleanupArgs,
    ): Promise<ReleaseStoppedSidecarCleanupResult> {
      const now = databaseTimestamp(args.now);
      return db.transaction(async (tx) => {
        const owned = and(
          eq(sidecarAllocation.anchorRunId, args.anchorRunId),
          eq(sidecarAllocation.tenantId, args.tenantId),
        );
        const condition = and(
          owned,
          eq(sidecarAllocation.status, "destroy_failed"),
          eq(sidecarAllocation.generation, args.generation),
        );
        const stopped = await lockAllocationWithSidecars(tx, condition);
        // A paused deployment stays paused, its input held for its wake.
        if (
          stopped !== undefined &&
          (await heldForWake(tx, stopped.id)) !== null
        ) {
          const unlinked = await writeUnlinked(
            tx,
            condition,
            {
              code: SIDECAR_CLEANUP_OPERATOR_RELEASED_FAILURE_CODE,
              message: `Released by ${args.releasedBy} after cleanup stopped with ${stopped.failureCode ?? "no recorded code"}: ${stopped.failureMessage ?? "no recorded message"}`,
            },
            now,
          );
          if (unlinked === undefined)
            throw new Error(
              `Allocation ${stopped.id} changed while locked for release`,
            );
          return {
            kind: "released",
            allocation: parseSidecarAllocationRow(unlinked),
          };
        }
        if (stopped !== undefined) {
          const [updated] = await tx
            .update(sidecarAllocation)
            .set({
              status: "released",
              deploymentCleanupConfirmed: true,
              providerHoldReleased: true,
              failureCode: SIDECAR_CLEANUP_OPERATOR_RELEASED_FAILURE_CODE,
              failureMessage: `Released by ${args.releasedBy} after cleanup stopped with ${stopped.failureCode ?? "no recorded code"}: ${stopped.failureMessage ?? "no recorded message"}`,
              nextAttemptAt: null,
              reconciliationLeaseId: null,
              reconciliationLeaseExpiresAt: null,
              connectDeadline: null,
              updatedAt: now,
            })
            .where(condition)
            .returning();
          if (updated === undefined)
            throw new Error(
              `Allocation ${stopped.id} changed while locked for release`,
            );
          await settleReleasedDispatches(tx, updated.anchorRunId, now);
          return {
            kind: "released",
            allocation: parseSidecarAllocationRow(updated),
          };
        }
        // Under read committed, this statement sees a release that a
        // concurrent request committed while this one waited on the lock.
        const [current] = await tx
          .select({
            status: sidecarAllocation.status,
            generation: sidecarAllocation.generation,
            failureCode: sidecarAllocation.failureCode,
          })
          .from(sidecarAllocation)
          .where(owned);
        if (current === undefined) return { kind: "not_found" };
        if (current.generation !== args.generation)
          return { kind: "generation_mismatch" };
        // Released is terminal, and an unlinked deployment's generation
        // changes only with its wake, so a repeated request finds the release
        // already made.
        if (
          (current.status === "released" || current.status === "unlinked") &&
          current.failureCode === SIDECAR_CLEANUP_OPERATOR_RELEASED_FAILURE_CODE
        )
          return { kind: "already_released" };
        return { kind: "not_stopped" };
      });
    },

    /**
     * End the live runs of a paused deployment whose cleanup stopped, once it
     * is cancelled or expires. They fail with the cleanup's reason, as the
     * runs of any deployment whose cleanup stops do, and its input is
     * abandoned; the capacity still waits for the sidecar or an operator.
     */
    async failStoppedCleanupRuns(
      args: {
        readonly allocationId: string;
        readonly generation: number;
        readonly now?: Date;
      },
      tx: DBExecutor,
    ): Promise<boolean> {
      const now = databaseTimestamp(args.now);
      const [stopped] = await tx
        .select({
          anchorRunId: sidecarAllocation.anchorRunId,
          failureCode: sidecarAllocation.failureCode,
          failureMessage: sidecarAllocation.failureMessage,
        })
        .from(sidecarAllocation)
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.status, "destroy_failed"),
            eq(sidecarAllocation.generation, args.generation),
          ),
        )
        .for("update");
      if (stopped === undefined) return false;
      if (stopped.failureCode === null)
        throw new Error(
          `Allocation ${args.allocationId} stopped its cleanup without a recorded reason`,
        );
      const failure = {
        code: stopped.failureCode,
        message: stopped.failureMessage ?? stopped.failureCode,
      };
      await failRunningRuns(tx, stopped.anchorRunId, now, failure);
      await workflowRunDispatchStore.abandonUnsettled(
        stopped.anchorRunId,
        failure.code,
        failure.message,
        now,
        tx,
      );
      return true;
    },

    async markDestroyFailed(
      args: MarkSidecarDestroyFailedArgs,
    ): Promise<SidecarAllocation | null> {
      const now = databaseTimestamp(args.now);
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          inArray(sidecarAllocation.status, ["replacing", "releasing"]),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
        );
        const allocation = await lockAllocationWithSidecars(tx, condition);
        if (allocation === undefined) return null;
        const held = await heldForWake(tx, args.allocationId);
        // Preserve the workflow's cause before the allocation code becomes
        // the cleanup outcome recorded on the allocation.
        const workflowFailure =
          allocation.status === "releasing" &&
          allocation.failureCode !== null &&
          !CLEANUP_STOP_FAILURE_CODES.includes(allocation.failureCode)
            ? {
                code: allocation.failureCode,
                message: allocation.failureMessage ?? allocation.failureCode,
              }
            : { code: args.code, message: args.message };
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            status: "destroy_failed",
            failureCode: args.code,
            failureMessage: args.message,
            nextAttemptAt: null,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            connectDeadline: null,
            ...(args.countAttempt === false
              ? {}
              : {
                  destroyAttempts: sql`${sidecarAllocation.destroyAttempts} + 1`,
                }),
            updatedAt: now,
          })
          .where(condition)
          .returning();
        if (updated === undefined) return null;

        // A paused deployment's runs are at rest with their history on the
        // Hub, so it stays paused, holding its input, until an operator
        // confirms the capacity is gone; a wake in progress ends.
        if (held !== null) {
          if (held.standbyState === "resuming")
            await endFailedWake(tx, held, args, args.now);
          return parseSidecarAllocationRow(updated);
        }
        // Once removal is proven, lifecycle owns the requested cancellation
        // and its dispatches after accepted-history recovery. Provider cleanup
        // can still fail.
        if (
          !updated.deploymentCleanupConfirmed ||
          !(await hasPendingCancellation(tx, updated.anchorRunId))
        ) {
          await failRunningRuns(tx, updated.anchorRunId, now, workflowFailure);
          await workflowRunDispatchStore.abandonUnsettled(
            updated.anchorRunId,
            args.code,
            args.message,
            now,
            tx,
          );
        }
        return parseSidecarAllocationRow(updated);
      });
    },

    async failWithoutInfrastructure(
      args: FailSidecarAllocationArgs,
      tx?: DBExecutor,
    ): Promise<SidecarAllocation | null> {
      const now = databaseTimestamp(args.now);
      const fail = async (
        executor: DBExecutor,
      ): Promise<SidecarAllocation | null> => {
        const condition = and(
          eq(sidecarAllocation.id, args.allocationId),
          eq(sidecarAllocation.status, args.expectedStatus),
          eq(sidecarAllocation.generation, args.expectedGeneration),
          ...leaseCondition(args.expectedLeaseId),
          ...(args.expectedStatus === "replacing"
            ? [
                eq(sidecarAllocation.deploymentCleanupConfirmed, true),
                eq(sidecarAllocation.providerHoldReleased, true),
              ]
            : []),
        );
        if (
          (await lockAllocationWithSidecars(executor, condition)) === undefined
        )
          return null;
        // Nothing remains on a sidecar or provider, so a paused deployment,
        // or one whose wake this ends, is left unlinked for its next wake.
        const held = await heldForWake(executor, args.allocationId);
        if (held !== null) {
          const unlinked = await writeUnlinked(executor, condition, args, now);
          if (unlinked === undefined) return null;
          if (held.standbyState === "resuming")
            await endFailedWake(executor, held, args, args.now);
          return parseSidecarAllocationRow(unlinked);
        }
        const [updated] = await executor
          .update(sidecarAllocation)
          .set({
            status: "failed",
            failureCode: args.code,
            failureMessage: args.message,
            nextAttemptAt: null,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            connectDeadline: null,
            updatedAt: now,
          })
          .where(condition)
          .returning();
        if (updated === undefined) return null;

        // No infrastructure remains to stop; lifecycle can finish cancellation.
        if (await hasPendingCancellation(executor, updated.anchorRunId))
          return parseSidecarAllocationRow(updated);
        await failRunningRuns(executor, updated.anchorRunId, now, {
          code: args.code,
          message: args.message,
        });
        await workflowRunDispatchStore.abandonUnsettled(
          updated.anchorRunId,
          args.code,
          args.message,
          now,
          executor,
        );
        return parseSidecarAllocationRow(updated);
      };
      return tx === undefined ? db.transaction(fail) : fail(tx);
    },

    /**
     * Apply an infrastructure failure deferred while accepted history was
     * unreconciled: fail the runs still live at the recorded time. Returns
     * false while a pending projection remains.
     */
    async applyDeferredInfrastructureFailure(
      anchorRunId: string,
      tx: DBExecutor,
    ): Promise<boolean> {
      const [anchor] = await tx
        .select({ failedAt: workflowRun.infrastructureFailedAt })
        .from(workflowRun)
        .where(eq(workflowRun.id, anchorRunId));
      if (anchor?.failedAt == null) return true;
      if (await pendingProjections.hasAny(anchorRunId, tx)) return false;
      const failed = await failLiveRuns(tx, anchorRunId, anchor.failedAt);
      await settleDeferredFailure(tx, anchorRunId, failed);
      return true;
    },

    async hasRunnableAnchor(
      anchorRunId: string,
      now = new Date(),
    ): Promise<boolean> {
      const run = await db.query.workflowRun.findFirst({
        where: and(
          eq(workflowRun.id, anchorRunId),
          eq(workflowRun.anchorRunId, anchorRunId),
        ),
        columns: {
          status: true,
          expiresAt: true,
          cancellationRequestedAt: true,
        },
      });
      return run !== undefined && canExecuteWorkflowRun(run, now);
    },

    /** The anchor run's standby state; null while it is awake or missing. */
    async getAnchorStandbyState(anchorRunId: string) {
      const run = await db.query.workflowRun.findFirst({
        where: and(
          eq(workflowRun.id, anchorRunId),
          eq(workflowRun.anchorRunId, anchorRunId),
        ),
        columns: { standbyState: true },
      });
      return run?.standbyState ?? null;
    },

    async findById(id: string): Promise<SidecarAllocation | null> {
      const row = await db.query.sidecarAllocation.findFirst({
        where: eq(sidecarAllocation.id, id),
      });
      return row === undefined ? null : parseSidecarAllocationRow(row);
    },

    async findByAnchorRunId(
      anchorRunId: string,
    ): Promise<SidecarAllocation | null> {
      const row = await db.query.sidecarAllocation.findFirst({
        where: eq(sidecarAllocation.anchorRunId, anchorRunId),
      });
      return row === undefined ? null : parseSidecarAllocationRow(row);
    },

    async claimNextReconcilable(
      args: ClaimSidecarAllocationArgs,
    ): Promise<SidecarAllocation | null> {
      return db.transaction(async (tx) => {
        const [candidate] = await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(
            and(
              inArray(sidecarAllocation.status, activeStatuses),
              lte(sidecarAllocation.nextAttemptAt, sql`now()`),
              ...(args.excludedAllocationIds !== undefined &&
              args.excludedAllocationIds.length > 0
                ? [
                    notInArray(sidecarAllocation.id, [
                      ...args.excludedAllocationIds,
                    ]),
                  ]
                : []),
              or(
                isNull(sidecarAllocation.reconciliationLeaseExpiresAt),
                lte(sidecarAllocation.reconciliationLeaseExpiresAt, sql`now()`),
              ),
            ),
          )
          .orderBy(
            asc(sidecarAllocation.nextAttemptAt),
            asc(sidecarAllocation.createdAt),
          )
          .limit(1)
          .for("update", { skipLocked: true });
        if (candidate === undefined) return null;
        const [claimed] = await tx
          .update(sidecarAllocation)
          .set({
            reconciliationLeaseId: args.leaseId,
            reconciliationLeaseExpiresAt: sql`now() + (${args.leaseDurationMs} * interval '1 millisecond')`,
          })
          .where(eq(sidecarAllocation.id, candidate.id))
          .returning();
        return claimed === undefined
          ? null
          : parseSidecarAllocationRow(claimed);
      });
    },

    async extendReconciliationLease(
      allocationId: string,
      leaseId: string,
      leaseDurationMs: number,
    ): Promise<boolean> {
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          reconciliationLeaseExpiresAt: sql`clock_timestamp() + (${leaseDurationMs} * interval '1 millisecond')`,
        })
        .where(
          and(
            eq(sidecarAllocation.id, allocationId),
            ...leaseCondition(leaseId),
          ),
        )
        .returning({ id: sidecarAllocation.id });
      return updated !== undefined;
    },

    async isReconciliationLeaseCurrent(
      allocationId: string,
      generation: number,
      leaseId: string,
    ): Promise<boolean> {
      const [allocation] = await db
        .select({ id: sidecarAllocation.id })
        .from(sidecarAllocation)
        .where(
          and(
            eq(sidecarAllocation.id, allocationId),
            eq(sidecarAllocation.generation, generation),
            ...leaseCondition(leaseId),
          ),
        )
        .limit(1);
      return allocation !== undefined;
    },

    async markConnectionReady(
      args: MarkSidecarConnectionReadyArgs,
    ): Promise<SidecarAllocation | null> {
      // A stopped deployment the Hub failed stays connected until retention
      // releases it, and a later ready pass must not erase why it failed.
      const keepsReason = sql`${sidecarAllocation.failureCode} = ${SIDECAR_DEPLOYMENT_STOPPED_FAILURE_CODE}`;
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          connectDeadline: null,
          nextAttemptAt: null,
          reconciliationLeaseId: null,
          reconciliationLeaseExpiresAt: null,
          failureCode: sql`case when ${keepsReason} then ${sidecarAllocation.failureCode} end`,
          failureMessage: sql`case when ${keepsReason} then ${sidecarAllocation.failureMessage} end`,
          updatedAt: databaseTimestamp(args.now),
        })
        .where(
          and(
            eq(sidecarAllocation.id, args.allocationId),
            eq(sidecarAllocation.status, "allocated"),
            eq(sidecarAllocation.generation, args.generation),
            eq(sidecarAllocation.ensureAcceptedGeneration, args.generation),
            isNull(sidecarAllocation.initializationLeaseId),
            ...leaseCondition(args.expectedLeaseId),
          ),
        )
        .returning();
      return updated === undefined ? null : parseSidecarAllocationRow(updated);
    },

    async markConnectionLost(
      args: MarkSidecarConnectionLostArgs,
    ): Promise<SidecarAllocation | null> {
      const connectDeadline = reconnectDeadline(
        args,
        firstConnectDeadline(args),
      );
      return db.transaction(async (tx) => {
        await shareAllocationSidecar(tx, args.allocationId);
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            connectDeadline,
            nextAttemptAt: connectDeadline,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            updatedAt: databaseTimestamp(args.now),
          })
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              eq(sidecarAllocation.status, "allocated"),
              eq(sidecarAllocation.generation, args.generation),
              eq(sidecarAllocation.ensureAcceptedGeneration, args.generation),
            ),
          )
          .returning();
        return updated === undefined
          ? null
          : parseSidecarAllocationRow(updated);
      });
    },

    // No sidecar could connect while the Hub was down, so every generation gets
    // a fresh window from Hub start, unless the deadline it already has before
    // its first deploy completed is later.
    async scheduleReconnectAfterHubStart(
      args: ScheduleSidecarReconnectAfterHubStartArgs,
    ): Promise<SidecarAllocation | null> {
      const connectDeadline = reconnectDeadline(
        args,
        sql`greatest(${sidecarAllocation.connectDeadline}, ${firstConnectDeadline(args)})`,
      );
      return db.transaction(async (tx) => {
        await shareAllocationSidecar(tx, args.allocationId);
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            connectDeadline,
            nextAttemptAt: connectDeadline,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            updatedAt: databaseTimestamp(args.now),
          })
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              eq(sidecarAllocation.status, "allocated"),
              eq(sidecarAllocation.generation, args.generation),
              eq(sidecarAllocation.ensureAcceptedGeneration, args.generation),
            ),
          )
          .returning();
        return updated === undefined
          ? null
          : parseSidecarAllocationRow(updated);
      });
    },

    async scheduleReconnectIfUnscheduled(
      args: ScheduleSidecarReconnectIfUnscheduledArgs,
    ): Promise<SidecarAllocation | null> {
      const connectDeadline = reconnectDeadline(
        args,
        firstConnectDeadline(args),
      );
      return db.transaction(async (tx) => {
        await shareAllocationSidecar(tx, args.allocationId);
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            connectDeadline: sql`coalesce(${sidecarAllocation.connectDeadline}, ${connectDeadline})`,
            nextAttemptAt: sql`coalesce(${sidecarAllocation.connectDeadline}, ${connectDeadline})`,
            updatedAt: databaseTimestamp(args.now),
          })
          .where(
            and(
              eq(sidecarAllocation.id, args.allocationId),
              eq(sidecarAllocation.status, "allocated"),
              eq(sidecarAllocation.generation, args.generation),
              eq(sidecarAllocation.ensureAcceptedGeneration, args.generation),
              isNull(sidecarAllocation.nextAttemptAt),
              isNull(sidecarAllocation.reconciliationLeaseId),
              isNull(sidecarAllocation.reconciliationLeaseExpiresAt),
            ),
          )
          .returning();
        return updated === undefined
          ? null
          : parseSidecarAllocationRow(updated);
      });
    },

    async parkReconciliation(
      allocationId: string,
      leaseId: string,
      policy: ParkSidecarReconciliationPolicy,
    ): Promise<boolean> {
      const fallbackNextAttemptAt =
        policy.kind === "await-connection"
          ? policy.fallbackNextAttemptAt
          : policy.notBefore;
      const fallback = sql.param(
        fallbackNextAttemptAt,
        sidecarAllocation.nextAttemptAt,
      );
      const nextAttemptAt =
        policy.kind === "await-connection"
          ? sql`case when ${sidecarAllocation.connectDeadline} is null then ${fallback} else coalesce(${sidecarAllocation.nextAttemptAt}, ${sidecarAllocation.connectDeadline}) end`
          : sql`greatest(coalesce(${sidecarAllocation.nextAttemptAt}, ${sidecarAllocation.connectDeadline}, ${fallback}), ${fallback})`;
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          nextAttemptAt,
          reconciliationLeaseId: null,
          reconciliationLeaseExpiresAt: null,
        })
        .where(
          and(
            eq(sidecarAllocation.id, allocationId),
            ...leaseCondition(leaseId),
          ),
        )
        .returning({ id: sidecarAllocation.id });
      return updated !== undefined;
    },

    /**
     * Resume a timeout or an unchanged parked wait, without reviving its
     * workflow. A paused deployment's timed-out cleanup is its unlink, which
     * resumes as one and leaves the deployment unlinked.
     */
    async resumeCleanupAfterDisconnect(
      allocationId: string,
      generation: number,
      parked?: { readonly deadline: Date; readonly destroyAttempts: number },
    ): Promise<boolean> {
      return db.transaction(async (tx) => {
        const condition = and(
          eq(sidecarAllocation.id, allocationId),
          eq(sidecarAllocation.generation, generation),
          or(
            and(
              eq(sidecarAllocation.status, "destroy_failed"),
              eq(
                sidecarAllocation.failureCode,
                SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
              ),
            ),
            parked === undefined
              ? undefined
              : and(
                  inArray(sidecarAllocation.status, ["releasing", "replacing"]),
                  eq(sidecarAllocation.connectDeadline, parked.deadline),
                  eq(sidecarAllocation.nextAttemptAt, parked.deadline),
                  eq(sidecarAllocation.destroyAttempts, parked.destroyAttempts),
                  or(
                    isNull(sidecarAllocation.reconciliationLeaseExpiresAt),
                    lte(
                      sidecarAllocation.reconciliationLeaseExpiresAt,
                      sql`clock_timestamp()`,
                    ),
                  ),
                ),
          ),
        );
        const [stopped] = await tx
          .select({ status: sidecarAllocation.status })
          .from(sidecarAllocation)
          .where(condition)
          .for("update");
        if (stopped === undefined) return false;
        let status = stopped.status;
        if (status === "destroy_failed") {
          const held = await heldForWake(tx, allocationId);
          status = held === null ? "releasing" : "replacing";
        }
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            status,
            connectDeadline: null,
            nextAttemptAt: sql`now()`,
            updatedAt: sql`now()`,
          })
          .where(condition)
          .returning({ id: sidecarAllocation.id });
        return updated !== undefined;
      });
    },

    async wakeReconciliation(
      allocationId: string,
      generation: number,
      {
        connected = false,
        preserveRetryBackoff = false,
      }: {
        readonly connected?: boolean;
        readonly preserveRetryBackoff?: boolean;
      } = {},
    ): Promise<boolean> {
      const [updated] = await db
        .update(sidecarAllocation)
        .set({
          nextAttemptAt: preserveRetryBackoff ? cleanupWakeAt : sql`now()`,
          // A reconnect ends an initialized copy's disconnect window before
          // the readiness pass. Preserve the first-connect limit until deploy
          // completes; repeated hellos must not extend initialization forever.
          ...(connected
            ? {
                connectDeadline: sql`case when ${sidecarAllocation.status} in ('releasing', 'replacing') or ${runPrincipalHasActiveKey(sidecarAllocation.tenantId, sidecarAllocation.anchorRunId)} then null else ${sidecarAllocation.connectDeadline} end`,
              }
            : {}),
        })
        .where(
          and(
            eq(sidecarAllocation.id, allocationId),
            eq(sidecarAllocation.generation, generation),
            inArray(sidecarAllocation.status, activeStatuses),
          ),
        )
        .returning({ id: sidecarAllocation.id });
      return updated !== undefined;
    },

    /** Active work and the failed cleanups that connection repair can resume. */
    async listForConnectionRepair(): Promise<SidecarAllocation[]> {
      const rows = await db
        .select()
        .from(sidecarAllocation)
        .where(
          or(
            inArray(sidecarAllocation.status, activeStatuses),
            and(
              eq(sidecarAllocation.status, "destroy_failed"),
              eq(
                sidecarAllocation.failureCode,
                SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
              ),
            ),
          ),
        );
      return rows.map(parseSidecarAllocationRow);
    },

    /** Includes failed cleanup obligations whose fences must survive a restart. */
    async listActive(): Promise<SidecarAllocation[]> {
      const rows = await db
        .select()
        .from(sidecarAllocation)
        .where(
          or(
            inArray(sidecarAllocation.status, activeStatuses),
            eq(sidecarAllocation.status, "destroy_failed"),
          ),
        );
      return rows.map(parseSidecarAllocationRow);
    },
  };
}

export type SidecarAllocationStore = ReturnType<
  typeof buildSidecarAllocationStore
>;
