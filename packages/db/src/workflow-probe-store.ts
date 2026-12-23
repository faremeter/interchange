import { and, eq, inArray, isNull, sql, type SQL } from "drizzle-orm";

import type { WorkflowProbeResultFrame } from "@intx/types/sidecar";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";

import type { DB, DBExecutor } from "./client";
import { sidecar, workflowProbe, type WorkflowProbeStatus } from "./schema";
import {
  assertSidecarReusable,
  recordSidecarScope,
  lockSidecars,
  retireSidecar,
} from "./sidecar-reuse";

type DBHandle = DB["db"];
type WorkflowProbeResult = Omit<WorkflowProbeResultFrame, "type" | "requestId">;
type WorkflowProbeRow = typeof workflowProbe.$inferSelect;

export type WorkflowProbe = WorkflowProbeRow;

export type CreateWorkflowProbeArgs = {
  readonly id: string;
  readonly tenantId: string;
  /**
   * Whom the probed deployment is for: its deployer, or the person a
   * deployment on registered sidecars acts for.
   */
  readonly principalId: string;
  readonly tenantSidecarsOnly: boolean;
  readonly definitionAssetId: string;
  readonly source: WorkflowDefinitionSource;
  readonly entry: string;
  readonly pin?: string;
  readonly provisionerId: string;
  readonly provisionerApiVersion: 2;
  readonly provisionerBindingFingerprint: string;
  /** The adapter manifest the probe's ensure carries. */
  readonly adapterManifestDigest: string;
  readonly now?: Date;
};

export type BindWorkflowProbeSidecarArgs = {
  readonly probeId: string;
  readonly sidecarId: string;
  readonly tokenHashSha256: Uint8Array;
  readonly now?: Date;
};

const activeStatuses = [
  "pending",
  "provisioning",
  "probing",
  "releasing",
] as const satisfies readonly WorkflowProbeStatus[];

function timestamp(now?: Date) {
  return now ?? sql`now()`;
}

export function createWorkflowProbeStore(db: DBHandle) {
  async function lockProbeWithSidecars(
    tx: DBExecutor,
    condition: SQL | undefined,
    destinationSidecarId?: string,
  ) {
    const [candidate] = await tx
      .select({ sidecarId: workflowProbe.sidecarId })
      .from(workflowProbe)
      .where(condition);
    if (candidate === undefined) return undefined;
    await lockSidecars(
      tx,
      [candidate.sidecarId, destinationSidecarId].filter((id) => id != null),
    );
    // Do not transition a probe that moved to another sidecar while we waited.
    const [probe] = await tx
      .select()
      .from(workflowProbe)
      .where(
        and(
          condition,
          candidate.sidecarId === null
            ? isNull(workflowProbe.sidecarId)
            : eq(workflowProbe.sidecarId, candidate.sidecarId),
        ),
      )
      .for("update");
    return probe;
  }

  return {
    async create(
      args: CreateWorkflowProbeArgs,
      tx?: DBExecutor,
    ): Promise<WorkflowProbe> {
      const createdAt = timestamp(args.now);
      const [created] = await (tx ?? db)
        .insert(workflowProbe)
        .values({
          id: args.id,
          tenantId: args.tenantId,
          principalId: args.principalId,
          tenantSidecarsOnly: args.tenantSidecarsOnly,
          definitionAssetId: args.definitionAssetId,
          source: args.source,
          entry: args.entry,
          ...(args.pin !== undefined ? { pin: args.pin } : {}),
          provisionerId: args.provisionerId,
          provisionerApiVersion: args.provisionerApiVersion,
          provisionerBindingFingerprint: args.provisionerBindingFingerprint,
          adapterManifestDigest: args.adapterManifestDigest,
          createdAt,
          updatedAt: createdAt,
        })
        .returning();
      if (created === undefined) {
        throw new Error(`Failed to create workflow probe ${args.id}`);
      }
      return created;
    },

    async bindSidecar(
      args: BindWorkflowProbeSidecarArgs,
      tx?: DBExecutor,
    ): Promise<WorkflowProbe | null> {
      const bind = async (executor: DBExecutor) => {
        const updatedAt = timestamp(args.now);
        const [probe] = await executor
          .select({
            status: workflowProbe.status,
            provisionerId: workflowProbe.provisionerId,
            provisionerApiVersion: workflowProbe.provisionerApiVersion,
            provisionerBindingFingerprint:
              workflowProbe.provisionerBindingFingerprint,
            adapterManifestDigest: workflowProbe.adapterManifestDigest,
          })
          .from(workflowProbe)
          .where(eq(workflowProbe.id, args.probeId))
          .limit(1)
          .for("update");
        if (probe?.status !== "pending") return null;
        await executor.insert(sidecar).values({
          id: args.sidecarId,
          url: null,
          tokenHashSha256: args.tokenHashSha256,
          provisionerId: probe.provisionerId,
          provisionerApiVersion: probe.provisionerApiVersion,
          provisionerBindingFingerprint: probe.provisionerBindingFingerprint,
          adapterManifestDigest: probe.adapterManifestDigest,
          status: "offline",
          createdAt: updatedAt,
          updatedAt,
        });
        const [updated] = await executor
          .update(workflowProbe)
          .set({
            sidecarId: args.sidecarId,
            status: "provisioning",
            updatedAt,
          })
          .where(eq(workflowProbe.id, args.probeId))
          .returning();
        return updated ?? null;
      };
      return tx === undefined ? db.transaction(bind) : bind(tx);
    },

    /**
     * Records the provisioner's acceptance of a probe. `sidecarId` names an
     * existing sidecar the provisioner placed the probe on instead of starting
     * the one bound to it; the unused bound identity is deleted. Throws
     * `SidecarReuseRejectedError` when that sidecar cannot be reused, leaving
     * the probe unchanged.
     */
    async markProbing(args: {
      probeId: string;
      sidecarId?: string;
      externalRef?: string;
      scope?: string;
      now?: Date;
    }): Promise<WorkflowProbe | null> {
      return db.transaction(async (tx) => {
        const condition = and(
          eq(workflowProbe.id, args.probeId),
          eq(workflowProbe.status, "provisioning"),
        );
        const probe = await lockProbeWithSidecars(
          tx,
          condition,
          args.sidecarId,
        );
        if (probe === undefined) return null;
        const boundSidecarId = probe.sidecarId;
        const reusedSidecarId =
          args.sidecarId !== undefined && args.sidecarId !== boundSidecarId
            ? args.sidecarId
            : undefined;
        if (reusedSidecarId !== undefined) {
          await assertSidecarReusable(tx, {
            sidecarId: reusedSidecarId,
            binding: {
              provisionerId: probe.provisionerId,
              provisionerApiVersion: probe.provisionerApiVersion,
              provisionerBindingFingerprint:
                probe.provisionerBindingFingerprint,
            },
            adapterManifestDigest: probe.adapterManifestDigest,
            placing: probe,
          });
        }
        const [updated] = await tx
          .update(workflowProbe)
          .set({
            status: "probing",
            ...(reusedSidecarId !== undefined
              ? { sidecarId: reusedSidecarId }
              : {}),
            ...(args.externalRef !== undefined
              ? { externalRef: args.externalRef }
              : {}),
            updatedAt: timestamp(args.now),
          })
          .where(condition)
          .returning();
        if (updated === undefined) {
          throw new Error(
            `Workflow probe ${args.probeId} changed before it was marked probing`,
          );
        }
        if (reusedSidecarId !== undefined && boundSidecarId !== null) {
          await tx.delete(sidecar).where(eq(sidecar.id, boundSidecarId));
        }
        if (args.scope !== undefined && updated.sidecarId !== null)
          await recordSidecarScope(tx, {
            sidecarId: updated.sidecarId,
            scope: args.scope,
            now: timestamp(args.now),
          });
        return updated;
      });
    },

    /** Records that no sidecar runs with `sidecarId`; see `retireSidecar`. */
    async retireSidecar(args: {
      sidecarId: string;
      now?: Date;
    }): Promise<void> {
      await db.transaction((tx) =>
        retireSidecar(tx, {
          sidecarId: args.sidecarId,
          now: timestamp(args.now),
        }),
      );
    },

    async recordResult(
      probeId: string,
      result: WorkflowProbeResult,
      now?: Date,
    ): Promise<WorkflowProbe | null> {
      const [updated] = await db
        .update(workflowProbe)
        .set({ result, updatedAt: timestamp(now) })
        .where(
          and(
            eq(workflowProbe.id, probeId),
            eq(workflowProbe.status, "probing"),
          ),
        )
        .returning();
      return updated ?? null;
    },

    async transition(
      probeId: string,
      from: readonly WorkflowProbeStatus[],
      to: WorkflowProbeStatus,
      opts?: {
        failureCode?: string;
        failureMessage?: string;
        now?: Date;
        /**
         * For succeeded/failed, do not already hold the probe row lock unless
         * this transaction locked its sidecar first. Acquire multiple sidecar
         * locks in ID order before locking probe rows, including through writes.
         */
        tx?: DBExecutor;
      },
    ): Promise<WorkflowProbe | null> {
      const removesHolder = to === "succeeded" || to === "failed";
      const transition = async (tx: DBExecutor) => {
        const condition = and(
          eq(workflowProbe.id, probeId),
          inArray(workflowProbe.status, [...from]),
        );
        if (
          removesHolder &&
          (await lockProbeWithSidecars(tx, condition)) === undefined
        )
          return null;
        const [updated] = await tx
          .update(workflowProbe)
          .set({
            status: to,
            ...(opts?.failureCode !== undefined
              ? { failureCode: opts.failureCode }
              : {}),
            ...(opts?.failureMessage !== undefined
              ? { failureMessage: opts.failureMessage }
              : {}),
            updatedAt: timestamp(opts?.now),
          })
          .where(condition)
          .returning();
        return updated ?? null;
      };
      return opts?.tx === undefined && removesHolder
        ? db.transaction(transition)
        : transition(opts?.tx ?? db);
    },

    async get(probeId: string): Promise<WorkflowProbe | null> {
      return (
        (await db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, probeId),
        })) ?? null
      );
    },

    async listActive(): Promise<WorkflowProbe[]> {
      return db.query.workflowProbe.findMany({
        where: inArray(workflowProbe.status, [...activeStatuses]),
      });
    },

    async listReleasing(): Promise<WorkflowProbe[]> {
      return db.query.workflowProbe.findMany({
        where: eq(workflowProbe.status, "releasing"),
      });
    },
  };
}

export type WorkflowProbeStore = ReturnType<typeof createWorkflowProbeStore>;
