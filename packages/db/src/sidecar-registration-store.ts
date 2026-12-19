import {
  and,
  eq,
  exists,
  inArray,
  isNotNull,
  isNull,
  or,
  sql,
  type SQL,
} from "drizzle-orm";

import {
  hostedWorkflowProbeStatuses,
  type SidecarCustodian,
} from "@intx/types";

import type { DB, DBExecutor } from "./client";
import { dropSidecarRunTokenSecrets } from "./run-token-store";
import {
  principal,
  runToken,
  sidecar,
  sidecarAllocation,
  workflowProbe,
  workflowRun,
} from "./schema";
import {
  cleanupWaitingOnSidecar,
  wakeCleanupWaitingOnSidecar,
} from "./sidecar-allocation-store";
import {
  custodianMayRun,
  sidecarCustodian,
  type SidecarWork,
} from "./sidecar-custodian";
import {
  endReconnectWindow,
  mintedFor,
  type AllocationConnectionCheck,
  type SidecarProvisionerBinding,
} from "./sidecar-reuse";

/**
 * A registered sidecar's custodian; the operator's sidecars come only from
 * provisioners.
 */
export type RegisteringCustodian = Exclude<
  SidecarCustodian,
  { readonly kind: "operator" }
>;

export type RegisterSidecarArgs = {
  readonly sidecarId: string;
  readonly tokenHashSha256: Uint8Array;
  readonly custodian: RegisteringCustodian;
  readonly registeredByPrincipalId: string;
  readonly labels: readonly string[];
  readonly binding: SidecarProvisionerBinding;
  /** The adapter manifest handed to the sidecar with its token. */
  readonly adapterManifestDigest: string;
};

export type RegisteredSidecar = {
  readonly sidecarId: string;
  readonly custodian: RegisteringCustodian;
  /** Null once the principal who registered it is deleted. */
  readonly registeredByPrincipalId: string | null;
};

/** The registration of a sidecar row, or null for the operator's sidecar. */
export function registeredSidecar(row: {
  readonly id: string;
  readonly custodianTenantId: string | null;
  readonly custodianPrincipalId: string | null;
  readonly registeredByPrincipalId: string | null;
}): RegisteredSidecar | null {
  const custodian = sidecarCustodian(row);
  if (custodian.kind === "operator") return null;
  return {
    sidecarId: row.id,
    custodian,
    registeredByPrincipalId: row.registeredByPrincipalId,
  };
}

/**
 * The registered sidecars `principalId` may see and remove: their own, or
 * with `allInTenant`, every one in the tenant, so one whose custodian left can
 * still be removed.
 */
export function visibleRegisteredSidecars(args: {
  readonly tenantId: string;
  readonly principalId: string;
  readonly allInTenant: boolean;
}): SQL {
  const inTenant = eq(sidecar.custodianTenantId, args.tenantId);
  const visible = args.allInTenant
    ? inTenant
    : and(inTenant, eq(sidecar.custodianPrincipalId, args.principalId));
  return and(visible, isNull(sidecar.retiredAt)) ?? sql`false`;
}

/**
 * Locks the sidecars that deleting `principalId` deletes with it and returns
 * their ids, or null while a probe is on one, which would lose its sidecar.
 */
export async function lockPersonalSidecars(
  tx: DBExecutor,
  args: { readonly tenantId: string; readonly principalId: string },
): Promise<readonly string[] | null> {
  const personal = await tx
    .select({ id: sidecar.id })
    .from(sidecar)
    .where(
      and(
        eq(sidecar.custodianTenantId, args.tenantId),
        eq(sidecar.custodianPrincipalId, args.principalId),
      ),
    )
    .orderBy(sidecar.id)
    .for("update");
  const sidecarIds = personal.map(({ id }) => id);
  if (sidecarIds.length === 0) return sidecarIds;
  const [probe] = await tx
    .select({ id: workflowProbe.id })
    .from(workflowProbe)
    .where(
      and(
        inArray(workflowProbe.sidecarId, sidecarIds),
        inArray(workflowProbe.status, [...hostedWorkflowProbeStatuses]),
      ),
    )
    .limit(1);
  return probe === undefined ? sidecarIds : null;
}

/**
 * Sidecars a tenant or a principal runs themselves, such as on their own
 * machine. The Hub mints them under the built-in provisioner that places work
 * on them, and their custodian bounds what they may see.
 */
export function createSidecarRegistrationStore(db: DB["db"]) {
  return {
    async register(args: RegisterSidecarArgs): Promise<void> {
      const now = sql`now()`;
      await db.insert(sidecar).values({
        id: args.sidecarId,
        url: null,
        tokenHashSha256: args.tokenHashSha256,
        ...args.binding,
        adapterManifestDigest: args.adapterManifestDigest,
        custodianTenantId: args.custodian.tenantId,
        custodianPrincipalId:
          args.custodian.kind === "principal"
            ? args.custodian.principalId
            : null,
        registeredByPrincipalId: args.registeredByPrincipalId,
        labels: [...args.labels],
        status: "offline",
        createdAt: now,
        updatedAt: now,
      });
    },

    /**
     * The live sidecars registered under `binding` that may run `work`, and
     * carry `label` when one is given.
     */
    async placeable(args: {
      readonly binding: SidecarProvisionerBinding;
      readonly work: SidecarWork;
      readonly label?: string;
    }): Promise<readonly RegisteredSidecar[]> {
      const rows = await db
        .select({
          id: sidecar.id,
          custodianTenantId: sidecar.custodianTenantId,
          custodianPrincipalId: sidecar.custodianPrincipalId,
          registeredByPrincipalId: sidecar.registeredByPrincipalId,
        })
        .from(sidecar)
        .where(
          and(
            mintedFor(args.binding),
            isNull(sidecar.retiredAt),
            eq(sidecar.custodianTenantId, args.work.tenantId),
            ...(args.label !== undefined
              ? [sql`${args.label} = any(${sidecar.labels})`]
              : []),
          ),
        );
      return rows.flatMap((row) => {
        const registered = registeredSidecar(row);
        return registered !== null &&
          custodianMayRun(registered.custodian, args.work)
          ? [registered]
          : [];
      });
    },

    /** The ids in `sidecarIds` that no sidecar row has. */
    async listDeleted(
      sidecarIds: readonly string[],
    ): Promise<readonly string[]> {
      if (sidecarIds.length === 0) return [];
      const rows = await db
        .select({ id: sidecar.id })
        .from(sidecar)
        .where(inArray(sidecar.id, [...sidecarIds]));
      const remaining = new Set(rows.map(({ id }) => id));
      return sidecarIds.filter((sidecarId) => !remaining.has(sidecarId));
    },

    /**
     * The registered sidecars whose registrar the Hub must check again: every
     * one in `connectedSidecarIds`, and every live one hosting current work
     * or cleanup that waits for it.
     */
    async listForRevocationCheck(
      connectedSidecarIds: readonly string[],
    ): Promise<
      readonly (RegisteredSidecar & {
        readonly retired: boolean;
        readonly reconnectWindowEnded: boolean;
      })[]
    > {
      const rows = await db
        .select({
          id: sidecar.id,
          custodianTenantId: sidecar.custodianTenantId,
          custodianPrincipalId: sidecar.custodianPrincipalId,
          registeredByPrincipalId: sidecar.registeredByPrincipalId,
          retiredAt: sidecar.retiredAt,
          reconnectWindowEndedAt: sidecar.reconnectWindowEndedAt,
        })
        .from(sidecar)
        .where(
          and(
            isNotNull(sidecar.custodianTenantId),
            or(
              connectedSidecarIds.length > 0
                ? inArray(sidecar.id, [...connectedSidecarIds])
                : undefined,
              and(
                isNull(sidecar.retiredAt),
                exists(
                  db
                    .select({ id: sidecarAllocation.id })
                    .from(sidecarAllocation)
                    .where(
                      and(
                        eq(sidecarAllocation.sidecarId, sidecar.id),
                        or(
                          eq(sidecarAllocation.status, "allocated"),
                          cleanupWaitingOnSidecar,
                        ),
                      ),
                    ),
                ),
              ),
            ),
          ),
        );
      return rows.flatMap((row) => {
        const registered = registeredSidecar(row);
        return registered === null
          ? []
          : [
              {
                ...registered,
                retired: row.retiredAt !== null,
                reconnectWindowEnded: row.reconnectWindowEndedAt !== null,
              },
            ];
      });
    },

    /**
     * Ends the reconnect window of a revoked sidecar's work, which will not
     * come back on it, drops its runs' token secrets and wakes its waiting
     * cleanup, but keeps the sidecar registered. A window already ended
     * records the revocation again, so a reopen authorized before it leaves
     * the window ended.
     */
    async closeReconnectWindow(args: {
      readonly sidecarId: string;
      readonly isConnected: AllocationConnectionCheck;
    }): Promise<void> {
      const now = sql`now()`;
      await db.transaction(async (tx) => {
        const [live] = await tx
          .select({ reconnectWindowEndedAt: sidecar.reconnectWindowEndedAt })
          .from(sidecar)
          .where(
            and(
              eq(sidecar.id, args.sidecarId),
              isNotNull(sidecar.custodianTenantId),
              isNull(sidecar.retiredAt),
            ),
          )
          .for("update");
        if (live === undefined) return;
        if (live.reconnectWindowEndedAt !== null) {
          await tx
            .update(sidecar)
            .set({ reconnectWindowEndedAt: now, updatedAt: now })
            .where(eq(sidecar.id, args.sidecarId));
          return;
        }
        await endReconnectWindow(tx, {
          sidecarId: args.sidecarId,
          isConnected: args.isConnected,
          now,
        });
        // Revoked, the sidecar is no longer needed to confirm cleanup.
        await wakeCleanupWaitingOnSidecar(tx, args.sidecarId);
        await dropSidecarRunTokenSecrets(tx, args.sidecarId);
      });
    },

    /**
     * The addresses of the runs placed on `sidecarIds` that hold a Hub token
     * without a secret, though their sidecar may take work: a revocation
     * dropped it, and the sidecar was allowed work again before the run left.
     */
    async listRunsMissingTokenSecrets(
      sidecarIds: readonly string[],
    ): Promise<readonly string[]> {
      if (sidecarIds.length === 0) return [];
      const rows = await db
        .selectDistinct({ address: workflowRun.address })
        .from(sidecar)
        .innerJoin(
          sidecarAllocation,
          and(
            eq(sidecarAllocation.sidecarId, sidecar.id),
            eq(sidecarAllocation.status, "allocated"),
          ),
        )
        .innerJoin(
          workflowRun,
          eq(workflowRun.anchorRunId, sidecarAllocation.anchorRunId),
        )
        .innerJoin(
          principal,
          and(
            eq(principal.kind, "workflow"),
            eq(principal.refId, workflowRun.id),
            eq(principal.tenantId, workflowRun.tenantId),
          ),
        )
        .innerJoin(
          runToken,
          and(
            eq(runToken.principalId, principal.id),
            isNull(runToken.sealedToken),
          ),
        )
        .where(
          and(
            inArray(sidecar.id, [...sidecarIds]),
            isNotNull(sidecar.custodianTenantId),
            isNull(sidecar.retiredAt),
            isNull(sidecar.reconnectWindowEndedAt),
          ),
        );
      return rows.flatMap(({ address }) => (address === null ? [] : [address]));
    },

    /** The database's time, for `reopenReconnectWindow`. */
    async readTime(): Promise<string> {
      const [clock] = await db
        .select({ now: sql<string>`now()::text` })
        .from(sql`(values (1)) as clock`);
      if (clock === undefined) throw new Error("The database returned no time");
      return clock.now;
    },

    /**
     * Restores the reconnect window of a sidecar that may take work again,
     * unless it was revoked after `authorizedSince`, a `readTime` taken
     * before the authorization that says it may. Returns whether the window
     * is open.
     */
    async reopenReconnectWindow(
      sidecarId: string,
      authorizedSince: string,
    ): Promise<boolean> {
      const live = and(
        eq(sidecar.id, sidecarId),
        isNotNull(sidecar.custodianTenantId),
        isNull(sidecar.retiredAt),
      );
      const [reopened] = await db
        .update(sidecar)
        .set({ reconnectWindowEndedAt: null, updatedAt: sql`now()` })
        .where(
          and(
            live,
            sql`${sidecar.reconnectWindowEndedAt} <= ${authorizedSince}::timestamptz`,
          ),
        )
        .returning({ id: sidecar.id });
      if (reopened !== undefined) return true;
      const [open] = await db
        .select({ id: sidecar.id })
        .from(sidecar)
        .where(and(live, isNull(sidecar.reconnectWindowEndedAt)));
      return open !== undefined;
    },

    /**
     * Retires a registered sidecar the caller may see, ends the reconnect
     * window of its work, which will not come back on it, and drops its runs'
     * token secrets. Returns false when there is no such sidecar.
     */
    async unregister(args: {
      readonly sidecarId: string;
      readonly tenantId: string;
      readonly principalId: string;
      readonly allInTenant: boolean;
      readonly isConnected: AllocationConnectionCheck;
    }): Promise<boolean> {
      return db.transaction(async (tx) => {
        const [visible] = await tx
          .select({ id: sidecar.id })
          .from(sidecar)
          .where(
            and(
              eq(sidecar.id, args.sidecarId),
              visibleRegisteredSidecars(args),
            ),
          )
          .for("update");
        if (visible === undefined) return false;
        const now = sql`now()`;
        await tx
          .update(sidecar)
          .set({ retiredAt: now, updatedAt: now })
          .where(eq(sidecar.id, args.sidecarId));
        await endReconnectWindow(tx, {
          sidecarId: args.sidecarId,
          isConnected: args.isConnected,
          now,
        });
        // Retired, the sidecar is no longer needed to confirm cleanup, and
        // the caller cannot unregister it again to retry.
        await wakeCleanupWaitingOnSidecar(tx, args.sidecarId);
        await dropSidecarRunTokenSecrets(tx, args.sidecarId);
        return true;
      });
    },
  };
}

export type SidecarRegistrationStore = ReturnType<
  typeof createSidecarRegistrationStore
>;
