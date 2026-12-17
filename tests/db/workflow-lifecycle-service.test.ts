import type { WorkflowStandbyState } from "@intx/types";
import { DEFAULT_SIDECAR_CAPACITY } from "@intx/types/sidecar";
import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";
import { eq, inArray, sql } from "drizzle-orm";

import { createLogCapture } from "@intx/log/testing";
import { drizzle } from "drizzle-orm/postgres-js";

import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedPendingApproval,
  seedPrincipal,
  seedRunPrincipalKey,
  seedTenants,
  seedRunToken,
} from "@intx/test-harness/seed";
import {
  createSidecarAllocationStore,
  createWorkflowRunDispatchStore,
  loadRunPrincipalActiveKey,
  retireRunPrincipalKey,
  SidecarReuseRejectedError,
  SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
  SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
  SIDECAR_CLEANUP_OPERATOR_RELEASED_FAILURE_CODE,
  withExecutableWorkflowRun,
  WORKFLOW_HISTORY_WAIT_MS,
} from "@intx/db";
import * as dbSchema from "@intx/db/schema";
import {
  approval,
  principal,
  sidecar,
  sidecarAllocation,
  workflowDefinition,
  workflowPendingProjection,
  workflowRun,
  runToken,
} from "@intx/db/schema";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import {
  createReconciliationScheduler,
  createSidecarAllocationReconciler,
  createSidecarPluginRegistry,
  createWorkflowHistoryReceiveTracker,
  createWorkflowLifecycleService,
  SidecarIdentityValidationError,
  SidecarNotConnectedError,
  WorkflowControlHistoryPendingError,
  WorkflowControlInitializingError,
  WorkflowControlNotConnectedError,
  WorkflowControlNotIdleError,
  WorkflowControlRejectedError,
  WorkflowControlTimeoutError,
  WorkflowControlUnconfirmedError,
  WorkflowControlUnreachableError,
  type WorkflowRunEvent,
  type WorkflowLifecycleServiceDeps,
  type WorkflowRunReader,
} from "@intx/hub-sessions";
import {
  NO_STANDBY_ROUTER,
  NO_DISPATCH_RECOVERY,
} from "./sidecar-test-helpers";

const MANIFEST_DIGEST = "1".repeat(64);

describe.skipIf(!harnessDbEnvAvailable())(
  "durable workflow capacity release",
  () => {
    let h: TestDb;
    let current: Date;
    let events: WorkflowRunEvent[];
    // Run ids committed to each deployment's workflow-run repository.
    let repoRuns: Map<string, string[]>;
    const createdAt = new Date(Date.now() - 3_600_000);
    const runId = "run_lifecycle";
    const tenantId = "tnt_lifecycle";
    const allocationId = "allocation_lifecycle";

    function service(
      options: Partial<
        Pick<
          WorkflowLifecycleServiceDeps,
          | "db"
          | "sendControl"
          | "historyReceives"
          | "cancelGraceMs"
          | "standbyRouter"
          | "onStandbyCommandSettled"
        >
      > & {
        runReader?: Partial<WorkflowRunReader>;
        retentionRouter?: Partial<
          WorkflowLifecycleServiceDeps["retentionRouter"]
        >;
      } = {},
    ) {
      const configuredReader = {
        listRunIds: async (repoId: { id: string }) =>
          repoRuns.get(repoId.id) ?? [],
        readRunEvents: async () => events,
        ...options.runReader,
      };
      return createWorkflowLifecycleService({
        ...options,
        standbyRouter: options.standbyRouter ?? NO_STANDBY_ROUTER,
        db: options.db ?? h.db,
        dispatchProjection: NO_DISPATCH_RECOVERY,
        retentionRouter: {
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          getRetentionCandidates: () => [],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "kept",
          retainAllocation: async () => "kept",
          stopTerminalAllocation: async () => undefined,
          ...options.retentionRouter,
        },
        historyReceives:
          options.historyReceives ?? createWorkflowHistoryReceiveTracker(),
        runReader: {
          ...configuredReader,
          readLatestRunEvents:
            options.runReader?.readLatestRunEvents ??
            (async (repoId, ref, include) => {
              const latest = new Map<string, WorkflowRunEvent | null>();
              for (const id of await configuredReader.listRunIds(repoId, ref)) {
                if (!include(id)) continue;
                latest.set(
                  id,
                  (await configuredReader.readRunEvents(repoId, ref, id)).at(
                    -1,
                  ) ?? null,
                );
              }
              return { tip: "test-tip", events: latest };
            }),
          resolveRefTip:
            options.runReader?.resolveRefTip ?? (async () => "test-tip"),
          hasRepository:
            options.runReader?.hasRepository ?? (async () => false),
        },
        now: () => current,
        cancelGraceMs: options.cancelGraceMs ?? 1_000,
      });
    }

    // The release of a copy whose history drain nothing closed is visible
    // only as a warning.
    const logs = createLogCapture();
    const unclosedRelease = `Releasing ${runId} without comparing`;
    const unclosedReleases = () =>
      logs
        .records()
        .filter(
          (record) =>
            record.level === "warning" &&
            record.message.includes(unclosedRelease),
        );

    beforeAll(async () => {
      logs.install();
      h = await createTestDb();
    });
    afterAll(async () => {
      await h.close();
      logs.restore();
    });
    beforeEach(async () => {
      logs.reset();
      await h.reset();
      current = new Date(createdAt.getTime() + 1_000);
      events = [];
      repoRuns = new Map([[repoOf(runId), [runId]]]);
      await seedTenants(h.db, [{ id: tenantId }]);
      await h.db
        .insert(workflowDefinition)
        .values({ id: "definition", tenantId, name: "Example" });
      await seedPrincipal(h.db, {
        id: "principal",
        tenantId,
        kind: "workflow",
        refId: runId,
        status: "active",
      });
      await h.db.insert(workflowRun).values({
        id: runId,
        tenantId,
        definitionId: "definition",
        anchorRunId: runId,
        principalId: "principal",
        status: "running",
        address: `${runId}@example.test`,
        createdAt,
        lifecyclePolicy: {
          capacityRetention: { completed: "0s", failed: "15m" },
        },
      });
      await h.db.insert(sidecar).values({
        id: "sidecar",
        tokenHashSha256: new Uint8Array(32),
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:1",
        adapterManifestDigest: MANIFEST_DIGEST,
      });
      await h.db.insert(sidecarAllocation).values({
        id: allocationId,
        tenantId,
        anchorRunId: runId,
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:1",
        adapterManifestDigest: MANIFEST_DIGEST,
        maxDisconnectedMs: 900_000,
        sidecarId: "sidecar",
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
      });
    });

    function repoOf(id: string) {
      return workflowRunRepoIdForAddress(`${id}@example.test`).id;
    }

    function complete(type: "RunCompleted" | "RunFailed") {
      events = [{ seq: 1, type, body: { type, at: current.toISOString() } }];
    }

    // Record the key the deployment's sidecar minted, as a completed first
    // deploy does. A key is unique, so each deployment gets its own.
    async function recordRunKey(id: string): Promise<void> {
      await seedRunPrincipalKey(h.db, tenantId, id, `key-${id}`);
    }

    // The deployment's terminal control, once the Hub confirms it, closes a
    // history that drains after an end the Hub took from that history.
    async function closeHistory(): Promise<void> {
      await h.db
        .update(sidecarAllocation)
        .set({ historyClosedGeneration: sql`${sidecarAllocation.generation}` })
        .where(eq(sidecarAllocation.id, allocationId));
    }

    // A receive whose run-status projection failed leaves this row behind.
    async function leavePending(
      anchorRunId = runId,
      id = `wpp_${anchorRunId}`,
      age = 60_000,
      historyRequired = true,
    ) {
      await h.db.insert(workflowPendingProjection).values({
        id,
        anchorRunId,
        createdAt: new Date(current.getTime() - age),
        historyRequired,
      });
      return id;
    }

    async function pendingIds() {
      const rows = await h.db
        .select({ id: workflowPendingProjection.id })
        .from(workflowPendingProjection);
      return rows.map((row) => row.id);
    }

    async function addChild(id: string) {
      repoRuns.get(repoOf(runId))?.push(id);
      await seedPrincipal(h.db, {
        id: `principal_${id}`,
        tenantId,
        kind: "workflow",
        refId: id,
        status: "active",
      });
      await h.db.insert(workflowRun).values({
        id,
        tenantId,
        definitionId: "definition",
        anchorRunId: runId,
        principalId: `principal_${id}`,
        status: "running",
        createdAt,
      });
    }

    function childHistory(histories: Record<string, WorkflowRunEvent[]>) {
      return {
        readRunEvents: async (_repo: unknown, _ref: string, id: string) =>
          histories[id] ?? [],
      };
    }

    async function runStates() {
      const rows = await h.db
        .select({ id: workflowRun.id, status: workflowRun.status })
        .from(workflowRun)
        .where(eq(workflowRun.anchorRunId, runId));
      return Object.fromEntries(rows.map((row) => [row.id, row.status]));
    }

    async function addRun(id: string, expiresAt?: Date) {
      repoRuns.set(repoOf(id), [id]);
      await h.db.insert(workflowRun).values({
        id,
        tenantId,
        definitionId: "definition",
        anchorRunId: id,
        status: "running",
        address: `${id}@example.test`,
        createdAt,
        lifecyclePolicy: { capacityRetention: { completed: "0s" } },
        ...(expiresAt === undefined ? {} : { expiresAt }),
      });
      await h.db.insert(sidecar).values({
        id: `sidecar_${id}`,
        tokenHashSha256: new Uint8Array(
          await crypto.subtle.digest("SHA-256", new TextEncoder().encode(id)),
        ),
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:1",
        adapterManifestDigest: MANIFEST_DIGEST,
      });
      await h.db.insert(sidecarAllocation).values({
        id: `allocation_${id}`,
        tenantId,
        anchorRunId: id,
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:1",
        adapterManifestDigest: MANIFEST_DIGEST,
        maxDisconnectedMs: 900_000,
        sidecarId: `sidecar_${id}`,
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
      });
    }

    test("the shared scheduler bounds expired runs to eight and refills a free slot independently", async () => {
      await expire();
      for (let index = 0; index < 9; index += 1)
        await addRun(`run_lifecycle_${String(index)}`, current);
      const started: string[] = [];
      const actions: string[] = [];
      const releases = new Map<string, () => void>();
      const firstWave = Promise.withResolvers<undefined>();
      const ninth = Promise.withResolvers<undefined>();
      const finished = Promise.withResolvers<undefined>();
      const tasks: Promise<boolean>[] = [];
      let closing = false;
      let active = 0;
      let peak = 0;
      let completed = 0;
      const lifecycle = service({
        sendControl: async (_target, command) => {
          started.push(command.runId);
          actions.push(command.action);
          if (started.length === 8) firstWave.resolve(undefined);
          if (started.length === 9) ninth.resolve(undefined);
          if (closing) return;
          const release = Promise.withResolvers<undefined>();
          releases.set(command.runId, () => release.resolve(undefined));
          await release.promise;
        },
      });
      const scheduler = createReconciliationScheduler({
        name: "workflow lifecycle test",
        reconcileNext() {
          active += 1;
          peak = Math.max(peak, active);
          const task = lifecycle.reconcileNext().then(
            (worked) => {
              active -= 1;
              if (worked) completed += 1;
              if (completed === 10) finished.resolve(undefined);
              return worked;
            },
            (error: unknown) => {
              active -= 1;
              throw error;
            },
          );
          tasks.push(task);
          return task;
        },
      });
      scheduler.start();
      try {
        await firstWave.promise;
        expect(started).toHaveLength(8);
        scheduler.wake();
        scheduler.wake();
        const second = started[1];
        if (second === undefined) throw new Error("Missing second worker");
        releases.get(second)?.();
        await ninth.promise;
        expect(completed).toBe(1);
        expect(started).toHaveLength(9);
        closing = true;
        for (const release of releases.values()) release();
        await finished.promise;
        expect(peak).toBe(8);
        expect(new Set(started).size).toBe(10);
        expect(actions).toEqual(Array.from({ length: 10 }, () => "cancel"));
        expect(await lifecycle.reconcileNext()).toBe(false);
      } finally {
        scheduler.stop();
        closing = true;
        for (const release of releases.values()) release();
        await Promise.all(tasks);
      }
    });

    test("a stalled history read leaves admission free while other runs progress", async () => {
      await addRun("run_z");
      await leavePending();
      await leavePending("run_z");
      const entered = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const reads: string[] = [];
      const lifecycle = service({
        runReader: {
          readRunEvents: async (_repo, _ref, id) => {
            reads.push(id);
            if (id === runId) {
              entered.resolve(undefined);
              await release.promise;
            }
            return [];
          },
        },
      });
      const blocked = lifecycle.reconcileNext();
      try {
        await entered.promise;
        expect(
          await withExecutableWorkflowRun(
            h.db,
            {
              allocationId,
              generation: 1,
              sidecarId: "sidecar",
              tenantId,
              anchorRunId: runId,
              workflowRunAddress: `${runId}@example.test`,
            },
            () => true,
          ),
        ).toBe(true);
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(await lifecycle.reconcileNext()).toBe(false);
        // The stalled run is still due but stays excluded while it is active.
        await leavePending("run_z", "wpp_run_z_later");
        current = new Date(current.getTime() + 1_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(reads).toEqual([runId, "run_z", "run_z"]);
      } finally {
        release.resolve(undefined);
        await blocked;
      }
      current = new Date(current.getTime() + 1_000);
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(reads).toEqual([runId, "run_z", "run_z"]);
      expect(await pendingIds()).toEqual([]);
    });

    test("a slow pack receive does not hold the sweep on a live run with nothing due", async () => {
      // The receive holding the allocation lock outlived its projection's
      // grace, so its own pending row makes the run a candidate.
      const historyReceives = createWorkflowHistoryReceiveTracker();
      const pending = await leavePending();
      historyReceives.begin(pending);
      const locked = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const receive = h.db.transaction(async (tx) => {
        await tx
          .select()
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, allocationId))
          .for("update");
        locked.resolve(undefined);
        await release.promise;
      });
      const actions: string[] = [];
      const lifecycle = service({
        historyReceives,
        sendControl: async (_target, command) => {
          actions.push(command.action);
        },
      });
      try {
        await Promise.race([
          locked.promise,
          receive.then(() => {
            throw new Error("Receive ended before locking");
          }),
        ]);
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(actions).toEqual([]);
      } finally {
        release.resolve(undefined);
        await receive;
        historyReceives.end(pending);
      }
    });

    test("a live run is left alone until it expires", async () => {
      await h.db
        .update(workflowRun)
        .set({ expiresAt: new Date(current.getTime() + 60_000) })
        .where(eq(workflowRun.id, runId));
      const actions: string[] = [];
      const lifecycle = service({
        sendControl: async (_target, command) => {
          actions.push(command.action);
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(false);
      current = new Date(current.getTime() + 60_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(actions).toEqual(["cancel"]);
    });

    test("retained capacity is not locked before its release time", async () => {
      const releaseAt = new Date(current.getTime() + 900_000);
      await h.db
        .update(workflowRun)
        .set({
          status: "failed",
          endedAt: current,
          capacityReleaseAt: releaseAt,
        })
        .where(eq(workflowRun.id, runId));
      const locked = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const writer = h.db.transaction(async (tx) => {
        await tx
          .select()
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, allocationId))
          .for("update");
        locked.resolve(undefined);
        await release.promise;
      });
      const lifecycle = service();
      try {
        await Promise.race([
          locked.promise,
          writer.then(() => {
            throw new Error("Writer ended before locking");
          }),
        ]);
        expect(await lifecycle.reconcileNext()).toBe(false);
      } finally {
        release.resolve(undefined);
        await writer;
      }
      current = releaseAt;
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("a terminal copy without a retention deadline transfers once and keeps its allocation", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: null,
        })
        .where(eq(workflowRun.id, runId));
      let kept = false;
      let requests = 0;
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () =>
            kept ? [] : [{ allocationId, generation: 1, sidecarId: "sidecar" }],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => (kept ? "kept" : undefined),
          retainAllocation: async (target, timeoutMs) => {
            expect(timeoutMs).toBe(10_000);
            expect(target).toEqual({ allocationId, generation: 1 });
            requests += 1;
            kept = true;
            return "kept";
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(requests).toBe(1);
      current = new Date(current.getTime() + 1000);
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(requests).toBe(1);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
    });

    test("slow retains stop being selected and do not block another sidecar or cancellation", async () => {
      const template = await h.db.query.sidecarAllocation.findFirst({
        where: eq(sidecarAllocation.id, allocationId),
      });
      if (template === undefined) throw new Error("Expected allocation");
      await h.db.insert(sidecar).values({
        id: "healthy-sidecar",
        tokenHashSha256: new Uint8Array(32).fill(1),
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:1",
        adapterManifestDigest: MANIFEST_DIGEST,
      });
      const candidates: {
        allocationId: string;
        generation: number;
        sidecarId: string;
      }[] = [];
      for (let index = 0; index < 10; index++) {
        const id = `run_0_retaining_${String(index)}`;
        const retainedAllocationId = `allocation_retaining_${String(index)}`;
        await h.db.insert(workflowRun).values({
          id,
          anchorRunId: id,
          tenantId,
          definitionId: "definition",
          status: "completed",
          endedAt: current,
          address: `${id}@example.test`,
          createdAt,
        });
        await recordRunKey(id);
        await h.db.insert(sidecarAllocation).values({
          ...template,
          id: retainedAllocationId,
          anchorRunId: id,
          sidecarId: index === 9 ? "healthy-sidecar" : "sidecar",
        });
        candidates.push({
          allocationId: retainedAllocationId,
          generation: 1,
          sidecarId: index === 9 ? "healthy-sidecar" : "sidecar",
        });
      }
      await h.db
        .update(workflowRun)
        .set({ expiresAt: current })
        .where(eq(workflowRun.id, runId));
      const acknowledge = Promise.withResolvers<undefined>();
      const retained = new Set<string>();
      const refused = new Set<string>();
      const requests: string[] = [];
      const pending: Promise<"kept" | "refused">[] = [];
      const controls: string[] = [];
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () =>
            candidates.filter((target) => !retained.has(target.allocationId)),
          getAllocationRetention: (target) =>
            refused.has(target.allocationId)
              ? "refused"
              : retained.has(target.allocationId)
                ? "kept"
                : undefined,
          retainAllocation: (target) => {
            requests.push(target.allocationId);
            const ready =
              target.allocationId === "allocation_retaining_9"
                ? Promise.resolve()
                : acknowledge.promise;
            const response = ready.then(() => {
              if (refused.has(target.allocationId)) return "refused" as const;
              retained.add(target.allocationId);
              return "kept" as const;
            });
            pending.push(response);
            return response;
          },
        },
        sendControl: async (_target, command) => {
          controls.push(command.runId);
        },
      });
      try {
        for (let pass = 0; pass < 2; pass++) {
          // The first snapshot visits all ten copies. On the next pass only
          // cancellation remains due; neither the eight requests in flight nor
          // the ninth waiting on their sidecar consumes lifecycle work again.
          for (let index = 0; index < (pass === 0 ? 11 : 1); index++) {
            expect(await lifecycle.reconcileNext()).toBe(true);
          }
          expect(await lifecycle.reconcileNext()).toBe(false);
          expect(requests).toHaveLength(9);
          expect(new Set(requests).size).toBe(9);
          expect(retained.has("allocation_retaining_9")).toBe(true);
          expect(retained.has("allocation_retaining_0")).toBe(false);
          expect(controls).toHaveLength(pass + 1);
          expect(controls[pass]).toBe(runId);
          current = new Date(current.getTime() + 1000);
        }
        // Saturated retention must not hide newly due expiry, accepted history,
        // or a refusal already learned from an acknowledgement or hello.
        await h.db
          .update(workflowRun)
          .set({ capacityReleaseAt: current })
          .where(eq(workflowRun.id, "run_0_retaining_0"));
        await leavePending("run_0_retaining_1");
        refused.add("allocation_retaining_2");
        for (let index = 0; index < 3; index++) {
          expect(await lifecycle.reconcileNext()).toBe(true);
        }
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(await pendingIds()).toEqual([]);
        for (const index of [0, 2]) {
          expect(
            (
              await lifecycle.getStatus(
                tenantId,
                `run_0_retaining_${String(index)}`,
              )
            )?.allocation?.status,
          ).toBe("releasing");
        }
        expect(requests).toHaveLength(9);
        current = new Date(current.getTime() + 1000);
      } finally {
        acknowledge.resolve(undefined);
        await Promise.all(pending);
      }
      // The skipped copy remains due once a slot opens; no unbounded queue is
      // needed to remember it, and completed retains leave the candidate list.
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(requests).toHaveLength(10);
      await Promise.all(pending);
    });

    test("a kept copy remains sweep work until its history handoff completes", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: null,
        })
        .where(eq(workflowRun.id, runId));
      let recovered = false;
      let requests = 0;
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () =>
            recovered
              ? []
              : [{ allocationId, generation: 1, sidecarId: "sidecar" }],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "kept",
          retainAllocation: async () => {
            requests++;
            if (requests === 1)
              throw new Error("Final history is still arriving");
            recovered = true;
            return "kept";
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(requests).toBe(1);
      current = new Date(current.getTime() + 6000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(requests).toBe(2);
      current = new Date(current.getTime() + 6000);
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
    });

    test("unreceived retained history does not extend the release deadline", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "failed",
          endedAt: current,
          lifecyclePolicy: { capacityRetention: { failed: "1m" } },
        })
        .where(eq(workflowRun.id, runId));
      let requests = 0;
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () => [
            { allocationId, generation: 1, sidecarId: "sidecar" },
          ],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "kept",
          retainAllocation: async () => {
            requests++;
            throw new Error("Final history is still missing");
          },
        },
      });
      await lifecycle.reconcileNext();
      expect(requests).toBe(1);
      current = new Date(current.getTime() + 60_000);
      await lifecycle.reconcileNext();
      expect(requests).toBe(1);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test.each(["completed", "failed", "cancelled"] as const)(
      "retention overflow releases a %s copy without changing its outcome",
      async (status) => {
        await recordRunKey(runId);
        await h.db
          .update(workflowRun)
          .set({
            status,
            endedAt: current,
            failureCode: status === "failed" ? "original_failure" : null,
            lifecyclePolicy: { capacityRetention: { [status]: "1d" } },
          })
          .where(eq(workflowRun.id, runId));
        const lifecycle = service({
          retentionRouter: {
            getRetentionCandidates: () => [
              { allocationId, generation: 1, sidecarId: "sidecar" },
            ],
            holdsAllocatedBinding: () => true,
            getAllocationRetention: () => "refused",
            retainAllocation: async () => {
              throw new Error("Hello already confirmed refusal");
            },
          },
        });
        expect(await lifecycle.reconcileNext()).toBe(true);
        const run = await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        });
        expect(run?.status).toBe(status);
        expect(run?.failureCode).toBe(
          status === "failed" ? "original_failure" : null,
        );
        expect(
          (await lifecycle.getStatus(tenantId, runId))?.allocation,
        ).toMatchObject({
          status: "releasing",
          failureCode: "sidecar_retention_limit_exceeded",
        });
      },
    );

    test.each(["saved", "derived"] as const)(
      "a %s release deadline that is already due never reserves a kept slot",
      async (deadline) => {
        await recordRunKey(runId);
        await h.db
          .update(workflowRun)
          .set({
            status: "completed",
            endedAt: new Date(
              current.getTime() - (deadline === "saved" ? 30_000 : 60_000),
            ),
            lifecyclePolicy: { capacityRetention: { completed: "1m" } },
            capacityReleaseAt: deadline === "saved" ? current : null,
          })
          .where(eq(workflowRun.id, runId));
        let requests = 0;
        const lifecycle = service({
          retentionRouter: {
            getRetentionCandidates: () => [
              { allocationId, generation: 1, sidecarId: "sidecar" },
            ],
            holdsAllocatedBinding: () => true,
            getAllocationRetention: () => undefined,
            retainAllocation: async () => {
              requests++;
              return "refused";
            },
          },
        });
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(requests).toBe(0);
        expect(
          (await lifecycle.getStatus(tenantId, runId))?.allocation,
        ).toMatchObject({
          status: "releasing",
          failureCode: null,
        });
      },
    );

    test("retention stops a terminal copy before history recovery but overflow cleanup waits for accepted history", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({ status: "failed", endedAt: current })
        .where(eq(workflowRun.id, runId));
      await leavePending();
      let refused = false;
      let historyAvailable = false;
      const calls: string[] = [];
      const refusalReported = Promise.withResolvers<undefined>();
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () => [
            { allocationId, generation: 1, sidecarId: "sidecar" },
          ],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => (refused ? "refused" : undefined),
          retainAllocation: async () => {
            calls.push("retain");
            refused = true;
            refusalReported.resolve(undefined);
            return "refused";
          },
        },
        runReader: {
          readLatestRunEvents: async () => {
            calls.push("history");
            if (!historyAvailable)
              throw new Error("history temporarily unavailable");
            return { tip: "test-tip", events: new Map() };
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      await refusalReported.promise;
      expect(calls).toEqual(["retain", "history"]);
      // The next sweep observes the refusal while accepted history is still
      // pending, so its locked release pass must keep the allocation.
      current = new Date(current.getTime() + 1_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
      expect(await pendingIds()).toHaveLength(1);
      historyAvailable = true;
      current = new Date(current.getTime() + 6000);
      await lifecycle.reconcileNext();
      expect(await pendingIds()).toEqual([]);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation,
      ).toMatchObject({
        status: "releasing",
        failureCode: "sidecar_retention_limit_exceeded",
      });
    });

    test("refused retention still expires at its policy deadline when accepted history cannot be recovered", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "failed",
          endedAt: current,
          lifecyclePolicy: { capacityRetention: { failed: "1m" } },
        })
        .where(eq(workflowRun.id, runId));
      await leavePending();
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () => [
            { allocationId, generation: 1, sidecarId: "sidecar" },
          ],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "refused",
          retainAllocation: async () => {
            throw new Error("already refused");
          },
        },
        runReader: {
          readLatestRunEvents: async () => {
            throw new Error("history unavailable");
          },
        },
      });
      await lifecycle.reconcileNext();
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
      current = new Date(current.getTime() + 60_000);
      await lifecycle.reconcileNext();
      expect(await pendingIds()).toHaveLength(1);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation,
      ).toMatchObject({
        status: "releasing",
        failureCode: "sidecar_retention_limit_exceeded",
      });
    });

    test("an unconfirmed retain keeps its reservation until retained inventory confirms it without another request", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: null,
        })
        .where(eq(workflowRun.id, runId));
      // This copy occupies the last active slot until its retained proof arrives.
      const otherRuns = Array.from(
        { length: 128 },
        (_, index) => `capacity-run-${String(index)}`,
      );
      await h.db.insert(workflowRun).values(
        otherRuns.map((id) => ({
          id,
          tenantId,
          definitionId: "definition",
          anchorRunId: id,
          status: "running" as const,
          address: `${id}@example.test`,
        })),
      );
      await h.db.insert(sidecar).values({
        id: "candidate-sidecar",
        tokenHashSha256: new Uint8Array(32).fill(1),
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:1",
        adapterManifestDigest: MANIFEST_DIGEST,
      });
      await h.db.insert(sidecarAllocation).values(
        otherRuns.map((anchorRunId, index) => ({
          id: `capacity-allocation-${String(index)}`,
          anchorRunId,
          tenantId,
          provisionerId: "test",
          provisionerApiVersion: 2 as const,
          provisionerBindingFingerprint: "test:1",
          adapterManifestDigest: MANIFEST_DIGEST,
          maxDisconnectedMs: 900_000,
          sidecarId: index === 127 ? "candidate-sidecar" : "sidecar",
          status:
            index === 127 ? ("provisioning" as const) : ("allocated" as const),
          generation: 1,
          ensureAcceptedGeneration: index === 127 ? null : 1,
        })),
      );
      let confirmed = false;
      const allocations = createSidecarAllocationStore(h.db, {
        getSidecarInventory: () =>
          confirmed
            ? {
                capacity: DEFAULT_SIDECAR_CAPACITY,
                retainedIncarnations: [{ allocationId, generation: 1 }],
              }
            : { capacity: DEFAULT_SIDECAR_CAPACITY, retainedIncarnations: [] },
      });
      const placement = {
        allocationId: "capacity-allocation-127",
        generation: 1,
        sidecarId: "sidecar",
      };
      let requests = 0;
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () =>
            confirmed
              ? []
              : [{ allocationId, generation: 1, sidecarId: "sidecar" }],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => (confirmed ? "kept" : undefined),
          retainAllocation: async () => {
            requests += 1;
            throw new Error("acknowledgement lost");
          },
        },
      });
      await lifecycle.reconcileNext();
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
      await expect(allocations.markAllocated(placement)).rejects.toBeInstanceOf(
        SidecarReuseRejectedError,
      );
      confirmed = true;
      current = new Date(current.getTime() + 1000);
      await lifecycle.reconcileNext();
      expect(requests).toBe(1);
      expect(await allocations.markAllocated(placement)).toMatchObject({
        status: "allocated",
        sidecarId: "sidecar",
      });
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
    });

    test.each(["none", "other status", "future"] as const)(
      "a confirmed kept copy with %s retention work is not revisited",
      async (policy) => {
        await recordRunKey(runId);
        await h.db
          .update(workflowRun)
          .set({
            status: "completed",
            endedAt: current,
            lifecyclePolicy:
              policy === "none"
                ? null
                : policy === "other status"
                  ? { capacityRetention: { failed: "1h" } }
                  : { capacityRetention: { completed: "1h" } },
            capacityReleaseAt:
              policy === "future" ? new Date(current.getTime() + 60_000) : null,
          })
          .where(eq(workflowRun.id, runId));
        const lifecycle = service();
        expect(await lifecycle.reconcileNext()).toBe(false);
        current = new Date(current.getTime() + 1000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(
          (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
        ).toBe("allocated");
      },
    );

    test("kept copies still recover accepted history and release when their deadline arrives", async () => {
      const deadline = new Date(current.getTime() + 60_000);
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: null,
          capacityReleaseAt: deadline,
        })
        .where(eq(workflowRun.id, runId));
      await leavePending();
      const lifecycle = service();
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await pendingIds()).toEqual([]);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
      current = new Date(current.getTime() + 1000);
      expect(await lifecycle.reconcileNext()).toBe(false);
      current = deadline;
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("retention waits quietly while disconnected and resumes on a current connection", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: null,
        })
        .where(eq(workflowRun.id, runId));
      let connected = false;
      let kept = false;
      const requests: boolean[] = [];
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () =>
            connected && !kept
              ? [{ allocationId, generation: 1, sidecarId: "sidecar" }]
              : [],
          holdsAllocatedBinding: () => connected,
          getAllocationRetention: () => (kept ? "kept" : undefined),
          retainAllocation: async () => {
            requests.push(connected);
            kept = true;
            return "kept";
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(requests).toEqual([]);
      connected = true;
      current = new Date(current.getTime() + 1000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(requests).toEqual([true]);
      connected = false;
      kept = false;
      await leavePending();
      current = new Date(current.getTime() + 1000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await pendingIds()).toEqual([]);
      expect(requests).toEqual([true]);
    });

    test("retention scheduling ignores a candidate for an older generation", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: null,
        })
        .where(eq(workflowRun.id, runId));
      let generation = 0;
      let requests = 0;
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () => [
            { allocationId, generation, sidecarId: "sidecar" },
          ],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => undefined,
          retainAllocation: async (target) => {
            expect(target.generation).toBe(1);
            requests += 1;
            return "kept";
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(requests).toBe(0);
      generation = 1;
      current = new Date(current.getTime() + 1000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(requests).toBe(1);
    });

    test("a finished deployment without a lifecycle policy keeps its capacity until an explicit release", async () => {
      await h.db
        .update(workflowRun)
        .set({
          status: "cancelled",
          endedAt: current,
          lifecyclePolicy: null,
          cancellationRequestedAt: current,
          cancellationDeadline: current,
          cancellationReason: "Cancelled by request",
        })
        .where(eq(workflowRun.id, runId));
      const lifecycle = service();
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("pending");
      current = new Date(current.getTime() + 1_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("healthy runs cost no Git reads and a pending projection waits out its grace", async () => {
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            reads += 1;
            return events;
          },
        },
      });
      await lifecycle.reconcileNext();
      expect(reads).toBe(0);

      complete("RunCompleted");
      await leavePending(runId, "wpp_young", 0);
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(reads).toBe(0);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "running",
      );

      current = new Date(current.getTime() + 30_000);
      await lifecycle.reconcileNext();
      expect(reads).toBe(1);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "completed",
      );
      expect(await pendingIds()).toEqual([]);
    });

    test("a receive still in flight keeps its pending projection unclaimed", async () => {
      complete("RunCompleted");
      const historyReceives = createWorkflowHistoryReceiveTracker();
      const pending = await leavePending();
      historyReceives.begin(pending);
      let reads = 0;
      const lifecycle = service({
        historyReceives,
        runReader: {
          readRunEvents: async () => {
            reads += 1;
            return events;
          },
        },
      });
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "history_pending",
      );
      expect(reads).toBe(0);
      expect(await pendingIds()).toEqual([pending]);

      historyReceives.end(pending);
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("pending");
      expect(reads).toBe(1);
      expect(await pendingIds()).toEqual([]);
    });

    test("rechecks a changed Git tip before applying a terminal decision", async () => {
      await leavePending();
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => {
            reads += 1;
            return reads === 1
              ? { tip: "old-tip", events: new Map([[runId, null]]) }
              : {
                  tip: "new-tip",
                  events: new Map([
                    [
                      runId,
                      {
                        seq: 1,
                        type: "RunCompleted",
                        body: {
                          type: "RunCompleted",
                          at: current.toISOString(),
                        },
                      },
                    ],
                  ]),
                };
          },
          resolveRefTip: async () => "new-tip",
        },
      });

      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("pending");
      expect(reads).toBe(2);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "completed",
      );
    });

    test("a release for a run whose Git tip keeps moving reports unreconciled history", async () => {
      await leavePending();
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => {
            reads += 1;
            return { tip: "old-tip", events: new Map([[runId, null]]) };
          },
          resolveRefTip: async () => "new-tip",
        },
      });

      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "history_pending",
      );
      expect(reads).toBe(3);
      expect(await pendingIds()).toEqual([`wpp_${runId}`]);
    });

    test("an explicit release reads Git despite backoff and reports unreconciled history as retryable", async () => {
      complete("RunCompleted");
      await leavePending();
      let unreadable = true;
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            if (unreadable) throw new Error("Unreadable repository");
            return events;
          },
        },
      });
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "history_pending",
      );
      unreadable = false;
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("pending");
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "completed",
      );
    });

    test("a terminal anchor cannot release capacity while a child's accepted history is pending", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "completed", endedAt: current, lifecyclePolicy: null })
        .where(eq(workflowRun.id, runId));
      await addChild("run_child");
      await leavePending();
      let unreadable = true;
      const lifecycle = service({
        runReader: {
          readRunEvents: async (_repo, _ref, id) => {
            if (unreadable) throw new Error("Unreadable repository");
            return id === "run_child"
              ? [
                  {
                    seq: 1,
                    type: "RunCompleted",
                    body: { type: "RunCompleted", at: current.toISOString() },
                  },
                ]
              : [];
          },
        },
      });

      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "history_pending",
      );
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.capacityReleaseAt,
      ).toBeNull();
      expect(await pendingIds()).toEqual([`wpp_${runId}`]);

      unreadable = false;
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("pending");
      expect(await runStates()).toEqual({
        [runId]: "completed",
        run_child: "completed",
      });
      expect(await pendingIds()).toEqual([]);
    });

    test("released capacity still reports unreconciled history as pending", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "completed", endedAt: current, lifecyclePolicy: null })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({ status: "released" })
        .where(eq(sidecarAllocation.id, allocationId));
      await addChild("run_child");
      await leavePending();
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            throw new Error("Unreadable repository");
          },
        },
      });

      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "history_pending",
      );
      expect(await pendingIds()).toEqual([`wpp_${runId}`]);
    });

    test("permanent cleanup failure is not hidden behind unreconciled history", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "completed", endedAt: current, lifecyclePolicy: null })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({
          status: "destroy_failed",
          failureCode: "provider_refused",
          failureMessage: "Manual cleanup needed",
        })
        .where(eq(sidecarAllocation.id, allocationId));
      await addChild("run_child");
      await leavePending();
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            throw new Error("Unreadable repository");
          },
        },
      });

      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "cleanup_failed",
      );
      expect(await pendingIds()).toEqual([`wpp_${runId}`]);
    });

    test("a missing repository keeps a receive's pending projection", async () => {
      await leavePending();
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => ({ tip: null, events: new Map() }),
          resolveRefTip: async () => null,
        },
      });
      await lifecycle.reconcileNext();
      expect(await pendingIds()).toEqual([`wpp_${runId}`]);
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe(
        "history_pending",
      );
    });

    test("a repository whose ref was never written clears a receive's pending projection", async () => {
      await leavePending();
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => ({ tip: null, events: new Map() }),
          resolveRefTip: async () => null,
          hasRepository: async () => true,
        },
      });
      await lifecycle.reconcileNext();
      expect(await pendingIds()).toEqual([]);
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("live");
    });

    test("a backfilled pending projection clears when the deployment never pushed history", async () => {
      await leavePending(runId, "wpp_backfill", 60_000, false);
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => ({ tip: null, events: new Map() }),
          resolveRefTip: async () => null,
        },
      });
      await lifecycle.reconcileNext();
      expect(await pendingIds()).toEqual([]);
    });

    test("recovery repairs a missed child projection while its deployment stays live", async () => {
      await addChild("run_child_done");
      await leavePending();
      const lifecycle = service({
        runReader: childHistory({
          run_child_done: [
            {
              seq: 1,
              type: "RunFailed",
              body: { type: "RunFailed", at: current.toISOString() },
            },
          ],
        }),
      });
      await lifecycle.reconcileNext();
      expect(await runStates()).toEqual({
        [runId]: "running",
        run_child_done: "failed",
      });
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
    });

    test("recovery records a child run the Hub never recorded at its own end time", async () => {
      const finishedAt = current;
      current = new Date(current.getTime() + 3_600_000);
      await leavePending();
      repoRuns.get(repoOf(runId))?.push("run_child_unrecorded");
      const lifecycle = service({
        runReader: childHistory({
          run_child_unrecorded: [
            {
              seq: 1,
              type: "RunFailed",
              body: { type: "RunFailed", at: finishedAt.toISOString() },
            },
          ],
        }),
      });
      await lifecycle.reconcileNext();
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, "run_child_unrecorded"),
        }),
      ).toMatchObject({
        anchorRunId: runId,
        principalId: null,
        status: "failed",
        createdAt: finishedAt,
        endedAt: finishedAt,
      });
      expect(await pendingIds()).toEqual([]);
    });

    test("a terminal deployment's child is still recovered after its capacity is released", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "completed", endedAt: current })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({ status: "released" })
        .where(eq(sidecarAllocation.id, allocationId));
      await addChild("run_child_done");
      await leavePending();
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readRunEvents: async (_repo, _ref, id) => {
            reads += 1;
            return id === "run_child_done"
              ? [
                  {
                    seq: 1,
                    type: "RunCompleted",
                    body: { type: "RunCompleted", at: current.toISOString() },
                  },
                ]
              : [];
          },
        },
      });
      await lifecycle.reconcileNext();
      expect(await runStates()).toEqual({
        [runId]: "completed",
        run_child_done: "completed",
      });
      expect(await pendingIds()).toEqual([]);
      reads = 0;
      await lifecycle.reconcileNext();
      expect(reads).toBe(0);
    });

    test("repairs a missed terminal projection, deactivates its principal, and calls the bound provisioner", async () => {
      complete("RunCompleted");
      await leavePending();
      await service().reconcileNext();
      await closeHistory();
      await Promise.all([service().reconcileNext(), service().reconcileNext()]);
      const state = await service().getStatus(tenantId, runId);
      expect(state?.status).toBe("completed");
      expect(state?.allocation?.status).toBe("releasing");
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(2);
      expect(
        (
          await h.db.query.principal.findFirst({
            where: eq(principal.id, "principal"),
          })
        )?.status,
      ).toBe("deactivated");

      const destroyed: string[] = [];
      const reconciler = createSidecarAllocationReconciler({
        allocationStore: createSidecarAllocationStore(h.db, {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
        }),
        resolvePlacementPolicy: async () => ({
          tenantPolicies: [],
          workflowRules: [],
        }),
        resolveDeploymentFor: async () => ({ principalId: "prn_deployer" }),
        plugins: createSidecarPluginRegistry({
          provisioners: [
            {
              id: "test",
              apiVersion: 2,
              bindingFingerprint: "test:1",
              capabilities: [],
              ensure: async () => {
                throw new Error(
                  "terminal capacity must not be provisioned again",
                );
              },
              destroy: async (request) => {
                destroyed.push(request.allocationId);
                return { kind: "destroyed", cleanup: "confirmed" };
              },
            },
          ],
        }),
        router: {
          getCleanupConnection: () => undefined,
          waitForSidecarInventory: async () => undefined,
          undeployAllocation: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          isAllocatedSidecarReady: async () => true,
          holdsAllocatedBinding: () => true,
          waitForAllocatedSidecar: async () => undefined,
          reportedDeploymentFailure: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "ws://hub.example/ws",
        now: () => current,
      });
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(destroyed).toEqual([allocationId]);
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("released");
      expect(await service().releaseCapacity(tenantId, runId)).toBe("released");
    });

    test("keeps failure retention anchored to its original timestamp across restarts", async () => {
      complete("RunFailed");
      await leavePending();
      await service().reconcileNext();
      const releaseAt = new Date(current.getTime() + 900_000);
      expect(
        (await service().getStatus(tenantId, runId))?.capacityReleaseAt,
      ).toBe(releaseAt.toISOString());
      current = new Date(releaseAt.getTime() - 1);
      await service().reconcileNext();
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(1);
      current = releaseAt;
      await service().reconcileNext();
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("manual release shortens retention without repeating the fence", async () => {
      complete("RunFailed");
      await leavePending();
      expect(await service().releaseCapacity(tenantId, runId)).toBe("pending");
      expect(await service().releaseCapacity(tenantId, runId)).toBe("pending");
      await service().reconcileNext();
      await closeHistory();
      await service().reconcileNext();
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(2);
    });

    test("a release waits while the history the anchor's end left drains, until the wait ends", async () => {
      complete("RunFailed");
      await leavePending();
      expect(await service().releaseCapacity(tenantId, runId)).toBe("pending");
      await service().reconcileNext();
      const draining = await h.db.query.sidecarAllocation.findFirst({
        where: eq(sidecarAllocation.id, allocationId),
      });
      expect(draining).toMatchObject({
        status: "allocated",
        generation: 1,
        historyDrainingGeneration: 1,
        historyClosedGeneration: null,
      });
      current = new Date(current.getTime() + WORKFLOW_HISTORY_WAIT_MS - 1);
      await service().reconcileNext();
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(1);
      expect(unclosedReleases()).toEqual([]);
      current = new Date(current.getTime() + 1);
      await service().reconcileNext();
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(2);
      expect(unclosedReleases()).toHaveLength(1);
    });

    test("a copy whose release is due is stopped so its history closes before the release", async () => {
      await recordRunKey(runId);
      complete("RunCompleted");
      await leavePending();
      const stops: number[] = [];
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () => [
            { allocationId, generation: 1, sidecarId: "sidecar" },
          ],
          getAllocationRetention: () => undefined,
          retainAllocation: async () => {
            throw new Error("a copy whose release is due is not retained");
          },
          // The confirmed terminal stop: the worker's tips match the Hub's,
          // so the Hub closes the history.
          stopTerminalAllocation: async (target) => {
            stops.push(target.generation);
            await closeHistory();
          },
        },
      });
      const endedAt = current;
      await lifecycle.reconcileNext();
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(1);
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(stops).toEqual([1]);
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(2);
      expect(current.getTime() - endedAt.getTime()).toBeLessThan(
        WORKFLOW_HISTORY_WAIT_MS,
      );
      // The stop closed the history, so the release compared it.
      expect(unclosedReleases()).toEqual([]);
    });

    test("a copy that refused retention is stopped so its history closes before the release", async () => {
      await recordRunKey(runId);
      await h.db
        .update(workflowRun)
        .set({
          status: "completed",
          endedAt: current,
          lifecyclePolicy: { capacityRetention: { completed: "1d" } },
        })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({ historyDrainingGeneration: 1, historyDrainingSince: current })
        .where(eq(sidecarAllocation.id, allocationId));
      const stops: number[] = [];
      const lifecycle = service({
        retentionRouter: {
          getRetentionCandidates: () => [
            { allocationId, generation: 1, sidecarId: "sidecar" },
          ],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "refused",
          retainAllocation: async () => "refused",
          // The confirmed terminal stop: the worker's tips match the Hub's,
          // so the Hub closes the history.
          stopTerminalAllocation: async (target) => {
            stops.push(target.generation);
            await closeHistory();
          },
        },
      });
      await lifecycle.reconcileNext();
      expect(stops).toEqual([1]);
      // The sweep starts its next pass once its interval has passed.
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation,
      ).toMatchObject({
        status: "releasing",
        failureCode: "sidecar_retention_limit_exceeded",
      });
    });

    test("rejects live runs and does not expose another tenant or a child run", async () => {
      expect(await service().releaseCapacity(tenantId, runId)).toBe("live");
      expect(await service().releaseCapacity("other", runId)).toBe("not_found");
      await h.db.insert(workflowRun).values({
        id: "run_child",
        tenantId,
        definitionId: "definition",
        anchorRunId: runId,
        status: "completed",
      });
      expect(await service().releaseCapacity(tenantId, "run_child")).toBe(
        "not_found",
      );
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(1);
    });

    test.each([
      [SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE, "cleanup_exhausted"],
      [SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE, "cleanup_disconnected"],
    ] as const)(
      "reports cleanup failure %s without resetting its budget",
      async (failureCode, result) => {
        await h.db
          .update(workflowRun)
          .set({ status: "failed", endedAt: current })
          .where(eq(workflowRun.id, runId));
        await h.db
          .update(sidecarAllocation)
          .set({
            status: "destroy_failed",
            failureCode,
            destroyAttempts: 10,
            nextAttemptAt: null,
          })
          .where(eq(sidecarAllocation.id, allocationId));
        expect(await service().releaseCapacity(tenantId, runId)).toBe(result);
        expect(
          await h.db.query.sidecarAllocation.findFirst({
            where: eq(sidecarAllocation.id, allocationId),
          }),
        ).toMatchObject({
          status: "destroy_failed",
          destroyAttempts: 10,
          nextAttemptAt: null,
        });
      },
    );

    test("surfaces permanent cleanup failure without pretending it was requeued", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "failed", endedAt: current })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({
          status: "destroy_failed",
          failureCode: "provider_refused",
          failureMessage: "Manual cleanup needed",
        })
        .where(eq(sidecarAllocation.id, allocationId));
      expect(await service().releaseCapacity(tenantId, runId)).toBe(
        "cleanup_failed",
      );
      await service().reconcileNext();
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.failureCode,
      ).toBe("provider_refused");
      expect(
        (await createSidecarAllocationStore(h.db).findById(allocationId))
          ?.generation,
      ).toBe(1);
    });

    test("an operator releases stopped cleanup only at the inspected generation", async () => {
      expect(
        await service().releaseStoppedCleanup(tenantId, runId, 1, "operator"),
      ).toBe("not_stopped");
      await h.db
        .update(workflowRun)
        .set({ status: "failed", endedAt: current })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({
          status: "destroy_failed",
          failureCode: "provider_refused",
          failureMessage: "Manual cleanup needed",
        })
        .where(eq(sidecarAllocation.id, allocationId));
      const retired: unknown[] = [];
      const lifecycle = service({
        retentionRouter: {
          retireAllocation: (target) => {
            retired.push(target);
          },
        },
      });
      expect(
        await lifecycle.releaseStoppedCleanup("other", runId, 1, "operator"),
      ).toBe("not_found");
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.generation,
      ).toBe(1);
      expect(
        await lifecycle.releaseStoppedCleanup(tenantId, runId, 2, "operator"),
      ).toBe("generation_mismatch");
      expect(retired).toEqual([]);

      expect(
        await lifecycle.releaseStoppedCleanup(tenantId, runId, 1, "operator"),
      ).toBe("released");
      expect(retired).toEqual([{ allocationId, generation: 1 }]);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation,
      ).toMatchObject({
        status: "released",
        failureCode: SIDECAR_CLEANUP_OPERATOR_RELEASED_FAILURE_CODE,
        failureMessage:
          "Released by operator after cleanup stopped with provider_refused: Manual cleanup needed",
      });
      // A retry finds the release it already made and does not repeat it.
      expect(
        await lifecycle.releaseStoppedCleanup(tenantId, runId, 1, "operator"),
      ).toBe("released");
      expect(retired).toHaveLength(1);
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("released");
    });

    test("concurrent operator releases both report the release", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "failed", endedAt: current })
        .where(eq(workflowRun.id, runId));
      await h.db
        .update(sidecarAllocation)
        .set({ status: "destroy_failed", failureCode: "provider_refused" })
        .where(eq(sidecarAllocation.id, allocationId));
      const retired: unknown[] = [];
      const lifecycle = service({
        retentionRouter: {
          retireAllocation: (target) => {
            retired.push(target);
          },
        },
      });
      const locked = Promise.withResolvers<number>();
      const unlock = Promise.withResolvers<undefined>();
      // Holding the sidecar lock lets both requests read the stopped row
      // before either one can release it.
      const blocker = h.db.transaction(async (tx) => {
        await tx
          .select()
          .from(sidecar)
          .where(eq(sidecar.id, "sidecar"))
          .for("update");
        const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
        const pid = backend?.["pid"];
        if (typeof pid !== "number") throw new Error("Missing backend PID");
        locked.resolve(pid);
        await unlock.promise;
      });
      void blocker.catch(locked.reject);
      const blockerPid = await locked.promise;
      let settled = 0;
      const releases = [
        lifecycle.releaseStoppedCleanup(tenantId, runId, 1, "operator"),
        lifecycle.releaseStoppedCleanup(tenantId, runId, 1, "operator"),
      ];
      const finished = Promise.allSettled(
        releases.map((release) =>
          release.finally(() => {
            settled += 1;
          }),
        ),
      );
      try {
        // Postgres exposes lock waits only through its activity view. A
        // second row-lock waiter queues behind the first, not the blocker.
        for (;;) {
          const [waiters] = await h.db.execute(sql`
            with recursive waiter(pid) as (
              select pid from pg_stat_activity
              where ${blockerPid} = any(pg_blocking_pids(pid))
              union
              select activity.pid from pg_stat_activity activity
              join waiter on waiter.pid = any(pg_blocking_pids(activity.pid))
            )
            select count(*)::int as count from waiter
          `);
          if (waiters?.["count"] === 2) break;
          if (settled > 0)
            throw new Error("A release did not wait for the sidecar lock");
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
      } finally {
        unlock.resolve(undefined);
        await blocker;
        await finished;
      }
      expect(await Promise.all(releases)).toEqual(["released", "released"]);
      expect(retired).toEqual([{ allocationId, generation: 1 }]);
    });

    test.each([
      [
        "unreachable",
        () => new WorkflowControlUnreachableError("Not connected here"),
      ],
      [
        "unvalidated",
        () => new SidecarIdentityValidationError(allocationId, 1),
      ],
    ] as const)(
      "an %s stop is retried instead of destroying the worker",
      async (_kind, failure) => {
        await expire();
        let reachable = false;
        const actions: string[] = [];
        const lifecycle = service({
          sendControl: async (_target, command) => {
            actions.push(command.action);
            if (command.action === "stop" && !reachable) throw failure();
          },
        });

        await lifecycle.reconcileNext();
        current = new Date(current.getTime() + 1_000);
        await lifecycle.reconcileNext();
        expect(await lifecycle.getStatus(tenantId, runId)).toMatchObject({
          status: "running",
          allocation: { status: "allocated" },
        });

        reachable = true;
        current = new Date(current.getTime() + 1_000);
        await lifecycle.reconcileNext();
        expect(actions).toEqual(["cancel", "stop", "stop"]);
        expect(await lifecycle.getStatus(tenantId, runId)).toMatchObject({
          status: "cancelled",
          allocation: { status: "allocated" },
        });
      },
    );

    test("records cancellation for a run whose Git tip keeps moving", async () => {
      await leavePending();
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => {
            reads += 1;
            return { tip: "old-tip", events: new Map([[runId, null]]) };
          },
          resolveRefTip: async () => "new-tip",
        },
      });

      expect(await lifecycle.requestCancellation(tenantId, runId, "Stop")).toBe(
        "pending",
      );
      expect(reads).toBe(0);
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        status: "running",
        cancellationReason: "Stop",
      });
    });

    test("a run whose Git tip keeps moving still receives cancel and a forced stop", async () => {
      await expire();
      await leavePending();
      const actions: string[] = [];
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => ({
            tip: "old-tip",
            events: new Map([[runId, null]]),
          }),
          resolveRefTip: async () => "new-tip",
        },
        sendControl: async (_target, command) => {
          actions.push(command.action);
          if (command.action === "stop")
            throw new WorkflowControlTimeoutError("Stop timed out");
        },
      });

      await lifecycle.reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "stop"]);
      expect(
        (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("a confirmed stop is recorded only once its Git tip settles", async () => {
      await expire();
      await leavePending();
      let moving = true;
      const actions: string[] = [];
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => ({
            tip: moving ? "old-tip" : "settled-tip",
            events: new Map([[runId, null]]),
          }),
          resolveRefTip: async () => (moving ? "new-tip" : "settled-tip"),
        },
        sendControl: async (_target, command) => {
          actions.push(command.action);
        },
      });

      await lifecycle.reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "stop"]);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "running",
      );

      moving = false;
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "stop", "stop"]);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
    });

    test.each(["unreachable", "initializing", "unconfirmed"] as const)(
      "a worker that stays %s is force-released after a short grace",
      async (condition) => {
        await expire();
        const options = {
          sendControl: async (
            _target: unknown,
            command: { action: "cancel" | "stop" },
          ) => {
            if (command.action !== "stop") return;
            if (condition === "initializing")
              throw new WorkflowControlInitializingError();
            if (condition === "unconfirmed")
              throw new WorkflowControlUnconfirmedError("Queued behind a pack");
            throw new WorkflowControlUnreachableError("Reconnecting again");
          },
        };
        const lifecycle = service(options);
        await lifecycle.reconcileNext();
        current = new Date(current.getTime() + 1_000);
        await lifecycle.reconcileNext();
        expect(
          (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
        ).toBe("allocated");

        current = new Date(current.getTime() + 59_000);
        await lifecycle.reconcileNext();
        expect(
          (await lifecycle.getStatus(tenantId, runId))?.allocation?.status,
        ).toBe("allocated");

        current = new Date(current.getTime() + 1_000);
        await lifecycle.reconcileNext();
        expect(await lifecycle.getStatus(tenantId, runId)).toMatchObject({
          status: "running",
          allocation: {
            status: "releasing",
            failureCode: "workflow_stop_failed",
          },
        });
      },
    );

    test("a restarted Hub gives an unreachable worker the full grace", async () => {
      await expire();
      const options = {
        sendControl: async (
          _target: unknown,
          command: { action: "cancel" | "stop" },
        ) => {
          if (command.action === "stop")
            throw new WorkflowControlUnreachableError("Not connected yet");
        },
      };
      await service(options).reconcileNext();
      current = new Date(current.getTime() + 600_000);
      const restarted = service(options);
      await restarted.reconcileNext();
      expect(
        (await restarted.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");

      current = new Date(current.getTime() + 60_000);
      await restarted.reconcileNext();
      expect(
        (await restarted.getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    function notConnected(since: Date) {
      return new WorkflowControlNotConnectedError(
        new SidecarNotConnectedError(
          `Allocated sidecar is not connected for allocation ${allocationId} generation 1`,
          since,
        ),
      );
    }

    // A sidecar that is never connected to this Hub, since `since`.
    function goneSince(since: Date) {
      const actions: string[] = [];
      return {
        actions,
        sendControl: async (
          _target: unknown,
          command: { action: "cancel" | "stop" },
        ) => {
          actions.push(command.action);
          throw notConnected(since);
        },
      };
    }

    async function allocationState() {
      return h.db.query.sidecarAllocation.findFirst({
        where: eq(sidecarAllocation.id, allocationId),
        columns: { status: true, failureCode: true, failureMessage: true },
      });
    }

    function advance(ms: number) {
      current = new Date(current.getTime() + ms);
    }

    test("an operator cancel releases a sidecar gone past the reconnect grace on the first sweep", async () => {
      const gone = goneSince(new Date(current.getTime() - 20_000));
      const lifecycle = service({ sendControl: gone.sendControl });
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");

      await lifecycle.reconcileNext();
      expect(gone.actions).toEqual(["cancel"]);
      expect(await allocationState()).toMatchObject({
        status: "releasing",
        failureCode: "workflow_cancel_unreachable",
        failureMessage: expect.stringContaining("not connected"),
      });
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "running",
      );
    });

    test("an operator cancel releases a gone sidecar only once the full reconnect grace has passed", async () => {
      const gone = goneSince(current);
      const lifecycle = service({ sendControl: gone.sendControl });
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");

      advance(14_000);
      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("allocated");

      advance(1_000);
      await lifecycle.reconcileNext();
      expect(await allocationState()).toMatchObject({
        status: "releasing",
        failureCode: "workflow_cancel_unreachable",
      });
    });

    test("a sidecar that reconnects inside the reconnect grace finishes an operator cancel normally", async () => {
      let reachable = false;
      const since = new Date(current.getTime() - 2_000);
      const actions: string[] = [];
      const lifecycle = service({
        cancelGraceMs: 10_000,
        sendControl: async (_target, command) => {
          actions.push(command.action);
          if (!reachable) throw notConnected(since);
        },
      });
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");

      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("allocated");

      reachable = true;
      advance(1_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "cancel"]);
      expect(await lifecycle.getStatus(tenantId, runId)).toMatchObject({
        status: "running",
        allocation: { status: "allocated" },
      });

      advance(10_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "cancel", "stop"]);
      expect(await lifecycle.getStatus(tenantId, runId)).toMatchObject({
        status: "cancelled",
        allocation: { status: "allocated" },
      });
    });

    test("an expiry stop of a gone sidecar still waits out the unreachable stop grace", async () => {
      await expire();
      const gone = goneSince(new Date(current.getTime() - 600_000));
      const lifecycle = service({ sendControl: gone.sendControl });

      await lifecycle.reconcileNext();
      advance(1_000);
      await lifecycle.reconcileNext();
      expect(gone.actions).toEqual(["cancel", "stop"]);
      expect((await allocationState())?.status).toBe("allocated");

      advance(59_000);
      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("allocated");

      advance(1_000);
      await lifecycle.reconcileNext();
      expect(await allocationState()).toMatchObject({
        status: "releasing",
        failureCode: "workflow_stop_failed",
      });
    });

    test("an operator cancel keeps retrying a worker that is unreachable for another reason", async () => {
      const lifecycle = service({
        sendControl: async () => {
          throw new WorkflowControlUnreachableError(
            "Sidecar disconnected before the acknowledgement",
          );
        },
      });
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");

      await lifecycle.reconcileNext();
      advance(20_000);
      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("allocated");
    });

    test("an operator request after an expiry cancel releases a gone sidecar", async () => {
      await expire();
      const gone = goneSince(new Date(current.getTime() - 20_000));
      const lifecycle = service({ sendControl: gone.sendControl });

      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("allocated");

      advance(500);
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");
      advance(1_000);
      await lifecycle.reconcileNext();
      expect(await allocationState()).toMatchObject({
        status: "releasing",
        failureCode: "workflow_cancel_unreachable",
      });
    });

    test("an operator cancel release that a reconciliation lease blocks is retried on the next sweep", async () => {
      const gone = goneSince(new Date(current.getTime() - 20_000));
      const lifecycle = service({ sendControl: gone.sendControl });
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");
      // The lease compares against the database clock, not the test clock.
      await h.db
        .update(sidecarAllocation)
        .set({
          reconciliationLeaseId: "lease",
          reconciliationLeaseExpiresAt: new Date(Date.now() + 3_600_000),
        })
        .where(eq(sidecarAllocation.id, allocationId));

      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("allocated");

      await h.db
        .update(sidecarAllocation)
        .set({
          reconciliationLeaseId: null,
          reconciliationLeaseExpiresAt: null,
        })
        .where(eq(sidecarAllocation.id, allocationId));
      advance(1_000);
      await lifecycle.reconcileNext();
      expect(await allocationState()).toMatchObject({
        status: "releasing",
        failureCode: "workflow_cancel_unreachable",
      });
    });

    test("an operator cancel of a gone sidecar records cancellation once the provisioner confirms destruction", async () => {
      const gone = goneSince(new Date(current.getTime() - 20_000));
      const lifecycle = service({ sendControl: gone.sendControl });
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");
      await lifecycle.reconcileNext();
      expect((await allocationState())?.status).toBe("releasing");

      const destroyed: string[] = [];
      const reconciler = createSidecarAllocationReconciler({
        allocationStore: createSidecarAllocationStore(h.db, {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
        }),
        resolvePlacementPolicy: async () => ({
          tenantPolicies: [],
          workflowRules: [],
        }),
        resolveDeploymentFor: async () => ({ principalId: "prn_deployer" }),
        plugins: createSidecarPluginRegistry({
          provisioners: [
            {
              id: "test",
              apiVersion: 2,
              bindingFingerprint: "test:1",
              capabilities: [],
              ensure: async () => {
                throw new Error(
                  "cancelled capacity must not be provisioned again",
                );
              },
              destroy: async (request) => {
                destroyed.push(request.allocationId);
                return { kind: "destroyed", cleanup: "confirmed" };
              },
            },
          ],
        }),
        router: {
          getCleanupConnection: () => undefined,
          waitForSidecarInventory: async () => undefined,
          undeployAllocation: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          isAllocatedSidecarReady: async () => false,
          holdsAllocatedBinding: () => false,
          waitForAllocatedSidecar: async () => undefined,
          reportedDeploymentFailure: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "ws://hub.example/ws",
        now: () => current,
      });
      expect(await reconciler.reconcileNext()).toBe(true);
      expect(destroyed).toEqual([allocationId]);
      expect((await allocationState())?.status).toBe("released");

      advance(1_000);
      await lifecycle.reconcileNext();
      expect(await lifecycle.getStatus(tenantId, runId)).toMatchObject({
        status: "cancelled",
        cancellationReason: "User cancelled",
        allocation: {
          status: "released",
          failureCode: "workflow_cancel_unreachable",
        },
      });
    });

    async function enqueueNamedDispatches(
      dispatches: ReturnType<typeof createWorkflowRunDispatchStore>,
    ) {
      const ids = new Map<string, string>();
      const keys = new Map<string, string>();
      for (const name of ["pending", "acknowledged"]) {
        const { dispatch } = await dispatches.enqueue({
          anchorRunId: runId,
          messageId: name,
          senderAddress: "sender@example.test",
          rawMessage: new Uint8Array([1]),
          stepGrants: [],
          now: current,
        });
        ids.set(name, dispatch.id);
        keys.set(name, dispatch.deliveryKey);
      }
      const lookup = (map: Map<string, string>, name: string) => {
        const value = map.get(name);
        if (value === undefined) throw new Error(`missing dispatch ${name}`);
        return value;
      };
      return {
        dispatchId: (name: string) => lookup(ids, name),
        deliveryKey: (name: string) => lookup(keys, name),
      };
    }

    async function cancelledCleanup(confirmed: boolean) {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const { dispatchId, deliveryKey } =
        await enqueueNamedDispatches(dispatches);
      expect(
        await dispatches.acknowledge({
          allocationId,
          anchorRunId: runId,
          generation: 1,
          deliveryKey: deliveryKey("acknowledged"),
          now: current,
        }),
      ).toMatchObject({ status: "acknowledged" });
      const lifecycle = service();
      await lifecycle.requestCancellation(tenantId, runId, "User cancelled");
      const store = createSidecarAllocationStore(h.db);
      const releasing = await store.beginRelease({
        allocationId,
        expectedStatus: "allocated",
        expectedGeneration: 1,
        failureCode: "workflow_stop_failed",
        failureMessage: "Stop was not acknowledged",
        now: current,
      });
      if (releasing === null) throw new Error("Expected release");
      const leaseId = "cancel-cleanup";
      expect(
        (
          await store.claimNextReconcilable({
            leaseId,
            leaseDurationMs: 60_000,
          })
        )?.id,
      ).toBe(allocationId);
      if (confirmed)
        expect(
          await store.confirmDeploymentCleanup({
            allocationId,
            generation: releasing.generation,
            expectedLeaseId: leaseId,
            now: current,
          }),
        ).toBe(true);
      return {
        lifecycle,
        dispatches,
        dispatchId,
        release: async () => {
          const target = {
            allocationId,
            generation: releasing.generation,
            expectedLeaseId: leaseId,
            now: current,
          };
          expect(await store.confirmDeploymentCleanup(target)).toBe(true);
          expect(await store.confirmProviderRelease(target)).toBe(true);
          return store.markReleased(target);
        },
        fail: (code = SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE) =>
          store.markDestroyFailed({
            allocationId,
            expectedGeneration: releasing.generation,
            expectedLeaseId: leaseId,
            code,
            message: "Provider hold could not be released",
            now: current,
          }),
      };
    }

    test.each([
      [SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE, "before"],
      [SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE, "after"],
      ["provider_rejected", "before"],
      ["provider_rejected", "after"],
      ["released", "before"],
      ["released", "after"],
    ] as const)(
      "confirmed cancellation owns dispatches when cleanup ends as %s %s the sweep",
      async (outcome, order) => {
        const { lifecycle, dispatches, dispatchId, release, fail } =
          await cancelledCleanup(true);
        const finish = () =>
          outcome === "released" ? release() : fail(outcome);
        if (order === "before") {
          await finish();
          for (const id of ["pending", "acknowledged"]) {
            expect(await dispatches.findById(dispatchId(id))).toMatchObject({
              status: id,
              failureCode: null,
            });
          }
          expect(
            await dispatches.claimNextPending({
              leaseId: "cancelled-dispatch",
              leaseDurationMs: 60_000,
            }),
          ).toBeNull();
        }
        await lifecycle.reconcileNext();
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: "cancelled",
          failureCode: null,
          cancellationReason: "User cancelled",
        });
        if (order === "after") await finish();
        expect(
          await h.db.query.sidecarAllocation.findFirst({
            where: eq(sidecarAllocation.id, allocationId),
          }),
        ).toMatchObject({
          status: outcome === "released" ? "released" : "destroy_failed",
          deploymentCleanupConfirmed: true,
          failureCode:
            outcome === "released" ? "workflow_stop_failed" : outcome,
        });
        for (const id of ["pending", "acknowledged"]) {
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: "abandoned",
            failureCode: "workflow_cancelled",
            failureMessage: "User cancelled",
          });
        }
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({ status: "cancelled", failureCode: null });
        expect(
          await h.db.query.principal.findFirst({
            where: eq(principal.id, "principal"),
          }),
        ).toMatchObject({ status: "deactivated" });
      },
    );

    test.each(["released", "provider_rejected"] as const)(
      "cleanup ending as %s leaves dispatches to cancellation after history recovery",
      async (outcome) => {
        const { dispatches, dispatchId, release, fail } =
          await cancelledCleanup(true);
        await leavePending();
        if (outcome === "released") await release();
        else await fail(outcome);
        await service({
          runReader: {
            readLatestRunEvents: async () => {
              throw new Error("Accepted history temporarily unavailable");
            },
          },
        }).reconcileNext();
        expect(await pendingIds()).toHaveLength(1);
        for (const id of ["pending", "acknowledged"]) {
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: id,
            failureCode: null,
          });
        }
        expect(
          await dispatches.claimNextPending({
            leaseId: "awaiting-cancellation-history",
            leaseDurationMs: 60_000,
          }),
        ).toBeNull();
        await service({
          runReader: { hasRepository: async () => true },
        }).reconcileNext();
        expect(await pendingIds()).toHaveLength(0);
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({ status: "cancelled", failureCode: null });
        for (const id of ["pending", "acknowledged"]) {
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: "abandoned",
            failureCode: "workflow_cancelled",
            failureMessage: "User cancelled",
          });
        }
      },
    );

    test.each(["RunCompleted", "RunFailed"] as const)(
      "confirmed cancellation waits for accepted history and preserves %s",
      async (outcome) => {
        const { fail } = await cancelledCleanup(true);
        await leavePending();
        await fail();
        await service({
          runReader: {
            readLatestRunEvents: async () => {
              throw new Error("Accepted history temporarily unavailable");
            },
          },
        }).reconcileNext();
        expect(await pendingIds()).toHaveLength(1);
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: "running",
          failureCode: null,
          infrastructureFailedAt: null,
        });
        complete(outcome);
        await service({
          runReader: { hasRepository: async () => true },
        }).reconcileNext();
        expect(await pendingIds()).toHaveLength(0);
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: outcome === "RunCompleted" ? "completed" : "failed",
          failureCode: null,
        });
      },
    );

    test("confirmed cancellation does not replace an earlier deferred workflow failure", async () => {
      const { lifecycle, fail } = await cancelledCleanup(true);
      await h.db
        .update(workflowRun)
        .set({
          failureCode: "workflow_error",
          failureMessage: "The workflow failed before cleanup",
          infrastructureFailedAt: current,
        })
        .where(eq(workflowRun.id, runId));
      await fail();
      await lifecycle.reconcileNext();
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        status: "failed",
        failureCode: "workflow_error",
        failureMessage: "The workflow failed before cleanup",
      });
    });

    test.each([
      "missing provisioner",
      "last ensure throws",
      "last ensure rejects",
    ] as const)(
      "pending cancellation survives %s and settles dispatches after history recovery",
      async (failure) => {
        const dispatches = createWorkflowRunDispatchStore(h.db);
        const { dispatchId, deliveryKey } =
          await enqueueNamedDispatches(dispatches);
        await dispatches.acknowledge({
          allocationId,
          anchorRunId: runId,
          generation: 1,
          deliveryKey: deliveryKey("acknowledged"),
          now: current,
        });
        const store = createSidecarAllocationStore(h.db, {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
        });
        const lifecycle = service();
        const cancel = async () => {
          expect(
            await lifecycle.requestCancellation(
              tenantId,
              runId,
              "User cancelled",
            ),
          ).toBe("pending");
          await leavePending();
        };
        await h.db
          .update(sidecarAllocation)
          .set({
            status: "replacing",
            generation: 2,
            ensureAcceptedGeneration: null,
            ensureAttempts: failure === "missing provisioner" ? 1 : 9,
            deploymentCleanupConfirmed: true,
            providerHoldReleased: true,
            nextAttemptAt: current,
          })
          .where(eq(sidecarAllocation.id, allocationId));
        const provisioner = {
          id: "test",
          apiVersion: 2 as const,
          bindingFingerprint: "test:1",
          capabilities: [],
          ensure: async () => {
            await cancel();
            if (failure === "last ensure throws")
              throw new Error("Provisioning unavailable");
            return {
              kind: "rejected" as const,
              code: "provider_unavailable",
              message: "Try again",
              retryable: true,
            };
          },
          destroy: async () => ({
            kind: "destroyed" as const,
            cleanup: "confirmed" as const,
          }),
        };
        const reconciler = createSidecarAllocationReconciler({
          allocationStore: store,
          resolvePlacementPolicy: async () => ({
            tenantPolicies: [],
            workflowRules: [],
          }),
          resolveDeploymentFor: async () => ({ principalId: "prn_deployer" }),
          plugins: createSidecarPluginRegistry({
            provisioners:
              failure === "missing provisioner" ? [] : [provisioner],
          }),
          router: {
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            getCleanupConnection: () => undefined,
            holdsAllocatedBinding: () => false,
            isAllocatedSidecarReady: async () => false,
            reportedDeploymentFailure: () => undefined,
            syncSidecar: async () => undefined,
            waitForAllocatedSidecar: async () => undefined,
            waitForSidecarInventory: async () => undefined,
            undeployAllocation: async () => undefined,
          },
          hubWebSocketUrl: "wss://hub.example/ws",
          now: () => current,
        });
        if (failure === "missing provisioner") await cancel();
        expect(await reconciler.reconcileNext()).toBe(true);
        if (failure === "missing provisioner") {
          current = new Date(current.getTime() + 300_000);
          await store.wakeReconciliation(allocationId, 2);
          expect(await reconciler.reconcileNext()).toBe(true);
        }
        expect(await store.findById(allocationId)).toMatchObject({
          status: failure === "missing provisioner" ? "failed" : "releasing",
          failureCode:
            failure === "missing provisioner"
              ? "provisioner_unavailable"
              : "sidecar_provisioning_retry_exhausted",
          deploymentCleanupConfirmed: true,
        });
        await service({
          runReader: {
            readLatestRunEvents: async () => {
              throw new Error("Accepted history temporarily unavailable");
            },
          },
        }).reconcileNext();
        expect(await pendingIds()).toHaveLength(1);
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: "running",
          failureCode: null,
          infrastructureFailedAt: null,
          cancellationReason: "User cancelled",
        });
        for (const id of ["pending", "acknowledged"])
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: id,
            failureCode: null,
          });
        await service({
          runReader: { hasRepository: async () => true },
        }).reconcileNext();
        expect(await pendingIds()).toHaveLength(0);
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: "cancelled",
          failureCode: null,
        });
        if (failure !== "missing provisioner") {
          expect(await reconciler.reconcileNext()).toBe(true);
          expect((await store.findById(allocationId))?.status).toBe("released");
        }
        for (const id of ["pending", "acknowledged"])
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: "abandoned",
            failureCode: "workflow_cancelled",
            failureMessage: "User cancelled",
          });
      },
    );

    test.each([false, true])(
      "unrecoverable replacement preserves cancellation only after confirmed removal: %s",
      async (confirmed) => {
        const { lifecycle, dispatches, dispatchId } =
          await cancelledCleanup(confirmed);
        await h.db
          .update(sidecarAllocation)
          .set({ status: "replacing" })
          .where(eq(sidecarAllocation.id, allocationId));
        const store = createSidecarAllocationStore(h.db);
        expect(
          await store.beginUnrecoverableRelease({
            allocationId,
            expectedStatus: "replacing",
            expectedGeneration: 2,
            expectedLeaseId: "cancel-cleanup",
            failureCode: "sidecar_provisioning_retry_exhausted",
            failureMessage: "Provisioning exhausted",
            now: current,
          }),
        ).toMatchObject({
          status: "releasing",
          deploymentCleanupConfirmed: confirmed,
        });
        await lifecycle.reconcileNext();
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: confirmed ? "cancelled" : "failed",
          failureCode: confirmed
            ? null
            : "sidecar_provisioning_retry_exhausted",
        });
        for (const id of ["pending", "acknowledged"])
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: "abandoned",
            failureCode: confirmed
              ? "workflow_cancelled"
              : "sidecar_provisioning_retry_exhausted",
          });
      },
    );

    test("unconfirmed cancellation keeps the cleanup failure outcome", async () => {
      const { lifecycle, fail } = await cancelledCleanup(false);
      await fail();
      await lifecycle.reconcileNext();
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        status: "failed",
        failureCode: "workflow_stop_failed",
      });
    });

    test.each(["removed", "unconfirmed", "no infrastructure"] as const)(
      "capacity failure preserves cancellation only when no copy remains: %s",
      async (outcome) => {
        const { lifecycle, dispatches, dispatchId } = await cancelledCleanup(
          outcome !== "unconfirmed",
        );
        await h.db
          .update(sidecarAllocation)
          .set({
            status:
              outcome === "no infrastructure" ? "provisioning" : "allocated",
            ensureAcceptedGeneration: outcome === "unconfirmed" ? 2 : null,
          })
          .where(eq(sidecarAllocation.id, allocationId));
        const store = createSidecarAllocationStore(h.db);
        const target = {
          allocationId,
          expectedGeneration: 2,
          expectedLeaseId: "cancel-cleanup",
          now: current,
        };
        const failed =
          outcome === "no infrastructure"
            ? await store.failWithoutInfrastructure({
                ...target,
                expectedStatus: "provisioning",
                code: "capacity_failed",
                message: "Capacity unavailable",
              })
            : await store.beginUnrecoverableRelease({
                ...target,
                expectedStatus: "allocated",
                failureCode: "capacity_failed",
                failureMessage: "Capacity unavailable",
              });
        expect(failed?.status).toBe(
          outcome === "no infrastructure" ? "failed" : "releasing",
        );
        if (outcome !== "unconfirmed") {
          expect(
            await h.db.query.workflowRun.findFirst({
              where: eq(workflowRun.id, runId),
            }),
          ).toMatchObject({
            status: "running",
            failureCode: null,
            infrastructureFailedAt: null,
          });
          for (const id of ["pending", "acknowledged"])
            expect(await dispatches.findById(dispatchId(id))).toMatchObject({
              status: id,
              failureCode: null,
            });
        }
        await lifecycle.reconcileNext();
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: outcome === "unconfirmed" ? "failed" : "cancelled",
          failureCode: outcome === "unconfirmed" ? "capacity_failed" : null,
        });
        for (const id of ["pending", "acknowledged"])
          expect(await dispatches.findById(dispatchId(id))).toMatchObject({
            status: "abandoned",
            failureCode:
              outcome === "unconfirmed"
                ? "capacity_failed"
                : "workflow_cancelled",
          });
      },
    );

    async function expire() {
      await h.db
        .update(workflowRun)
        .set({
          expiresAt: current,
          lifecyclePolicy: {
            maxLifetime: "1s",
            capacityRetention: { cancelled: "0s" },
          },
        })
        .where(eq(workflowRun.id, runId));
    }

    test("expires a hung run, confirms process stop, and then applies cancellation retention", async () => {
      await expire();
      const actions: string[] = [];
      const options = {
        sendControl: async (_target: unknown, command: { action: string }) => {
          actions.push(command.action);
        },
      };
      await service(options).reconcileNext();
      const first = await service().getStatus(tenantId, runId);
      expect(first?.status).toBe("running");
      expect(first?.cancellationRequestedAt).toBe(current.toISOString());
      expect(actions).toEqual(["cancel"]);
      current = new Date(current.getTime() + 1_000);
      await service(options).reconcileNext();
      expect(actions).toEqual(["cancel", "stop"]);
      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
      await service(options).reconcileNext();
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("accepts cooperative cancellation without forcing the worker down", async () => {
      await expire();
      const actions: string[] = [];
      await service({
        sendControl: async (_target, command) => {
          actions.push(command.action);
          events = [
            {
              seq: 1,
              type: "RunCancelled",
              body: { at: current.toISOString() },
            },
          ];
          await leavePending();
        },
      }).reconcileNext();
      await service().reconcileNext();
      await closeHistory();
      await service().reconcileNext();
      expect(actions).toEqual(["cancel"]);
      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
    });

    test("forced stop keeps a child's accepted terminal outcome and cancels only live children", async () => {
      await expire();
      await leavePending();
      await addChild("run_child_done");
      await addChild("run_child_live");
      for (const { id } of await h.db
        .select({ id: principal.id })
        .from(principal)) {
        await seedRunToken(h.db, { id: `rtk_${id}`, principalId: id });
      }
      const actions: string[] = [];
      const options = {
        runReader: childHistory({
          run_child_done: [
            {
              seq: 1,
              type: "RunCompleted",
              body: { type: "RunCompleted", at: current.toISOString() },
            },
          ],
        }),
        sendControl: async (_target: unknown, command: { action: string }) => {
          actions.push(command.action);
        },
      };
      await service(options).reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await service(options).reconcileNext();
      expect(actions).toEqual(["cancel", "stop"]);
      expect(await runStates()).toEqual({
        [runId]: "cancelled",
        run_child_done: "completed",
        run_child_live: "cancelled",
      });
      const principals = await h.db
        .select({ id: principal.id, status: principal.status })
        .from(principal);
      expect(principals.every((row) => row.status === "deactivated")).toBe(
        true,
      );
      expect(await h.db.select().from(runToken)).toEqual([]);
    });

    test("forced stop expires every pending approval of the deployment", async () => {
      await expire();
      await addChild("run_child_parked");
      // A run that ended earlier can still hold a pending approval. The stop
      // cancels no row of it, and must expire its approval all the same.
      await h.db.insert(workflowRun).values({
        id: "run_child_ended",
        tenantId,
        definitionId: "definition",
        anchorRunId: runId,
        status: "completed",
        createdAt,
      });
      for (const parked of [runId, "run_child_parked", "run_child_ended"]) {
        await seedPendingApproval(h.db, {
          correlationId: `c-${parked}`,
          tenantId,
          anchorRunId: runId,
          runId: parked,
        });
      }
      const options = { sendControl: async () => undefined };
      await service(options).reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await service(options).reconcileNext();
      expect(await runStates()).toEqual({
        [runId]: "cancelled",
        run_child_parked: "cancelled",
        run_child_ended: "completed",
      });
      const approvals = await h.db
        .select({ runId: approval.runId, status: approval.status })
        .from(approval);
      expect(
        Object.fromEntries(approvals.map((row) => [row.runId, row.status])),
      ).toEqual({
        [runId]: "expired",
        run_child_parked: "expired",
        run_child_ended: "expired",
      });
    });

    test("an unresponsive worker is not declared stopped until capacity destruction is confirmed", async () => {
      await expire();
      const options = {
        sendControl: async () => {
          throw new WorkflowControlTimeoutError("Worker did not answer");
        },
      };
      await service(options).reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await service(options).reconcileNext();
      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "running",
      );
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("releasing");
      await h.db
        .update(sidecarAllocation)
        .set({ status: "released" })
        .where(eq(sidecarAllocation.id, allocationId));
      await service(options).reconcileNext();
      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
    });

    test("unreadable workflow history stops the worker but defers its recorded outcome", async () => {
      await expire();
      await addChild("run_child_done");
      await leavePending();
      let unreadable = true;
      const actions: string[] = [];
      const options = {
        runReader: {
          readRunEvents: async (
            _repo: unknown,
            _ref: string,
            id: string,
          ): Promise<WorkflowRunEvent[]> => {
            if (unreadable) throw new Error("Unreadable repository");
            return id === "run_child_done"
              ? [
                  {
                    seq: 1,
                    type: "RunCompleted",
                    body: { type: "RunCompleted", at: current.toISOString() },
                  },
                ]
              : [];
          },
        },
        sendControl: async (_target: unknown, command: { action: string }) => {
          actions.push(command.action);
        },
      };
      const lifecycle = service(options);
      await lifecycle.reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "stop"]);
      expect(await runStates()).toEqual({
        [runId]: "running",
        run_child_done: "running",
      });

      unreadable = false;
      current = new Date(current.getTime() + 5_000);
      await lifecycle.reconcileNext();
      expect(actions).toEqual(["cancel", "stop", "stop"]);
      expect(await runStates()).toEqual({
        [runId]: "cancelled",
        run_child_done: "completed",
      });
    });

    test("released capacity with unreadable history defers the recorded outcome", async () => {
      await expire();
      await leavePending();
      await h.db
        .update(sidecarAllocation)
        .set({ status: "released" })
        .where(eq(sidecarAllocation.id, allocationId));
      let unreadable = true;
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            if (unreadable) throw new Error("Unreadable repository");
            return [];
          },
        },
      });
      await lifecycle.reconcileNext();
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "running",
      );

      unreadable = false;
      current = new Date(current.getTime() + 5_000);
      await lifecycle.reconcileNext();
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
    });

    test("a missing ref keeps a receive's pending projection and defers the stop", async () => {
      await expire();
      await leavePending();
      const missingRepo = {
        runReader: {
          readLatestRunEvents: async () => ({ tip: null, events: new Map() }),
          resolveRefTip: async () => null,
        },
        sendControl: async () => undefined,
      };
      const lifecycle = service(missingRepo);
      await lifecycle.reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(await pendingIds()).toEqual([`wpp_${runId}`]);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "running",
      );
    });

    test("a deployment with nothing pending records a forced stop without reading Git", async () => {
      await expire();
      let reads = 0;
      const options = {
        runReader: {
          readRunEvents: async () => {
            reads += 1;
            throw new Error("Unreadable repository");
          },
        },
        sendControl: async () => undefined,
      };
      await service(options).reconcileNext();
      current = new Date(current.getTime() + 1_000);
      await service(options).reconcileNext();
      expect(reads).toBe(0);
      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
    });

    test("repeated manual cancellation keeps the first reason and deadline", async () => {
      expect(
        await service().requestCancellation(
          tenantId,
          runId,
          "Operator request",
        ),
      ).toBe("pending");
      const first = await service().getStatus(tenantId, runId);
      current = new Date(current.getTime() + 500);
      expect(
        await service().requestCancellation(tenantId, runId, "Another request"),
      ).toBe("pending");
      const second = await service().getStatus(tenantId, runId);
      expect(second?.cancellationDeadline).toBe(first?.cancellationDeadline);
      expect(second?.cancellationReason).toBe("Operator request");
    });

    // getStatus does not return the operator request time.
    async function readOperatorCancellationRequestedAt() {
      const [row] = await h.db
        .select({ at: workflowRun.operatorCancellationRequestedAt })
        .from(workflowRun)
        .where(eq(workflowRun.id, runId));
      return row?.at;
    }

    async function expireAndSweep() {
      await expire();
      await service({ sendControl: async () => undefined }).reconcileNext();
    }

    test("an operator cancellation request records that an operator asked", async () => {
      expect(
        await service().requestCancellation(
          tenantId,
          runId,
          "Operator request",
        ),
      ).toBe("pending");
      expect(await readOperatorCancellationRequestedAt()).toEqual(current);
    });

    test("an expiry cancellation does not record an operator request", async () => {
      await expireAndSweep();
      expect(
        (await service().getStatus(tenantId, runId))?.cancellationRequestedAt,
      ).toBe(current.toISOString());
      expect(await readOperatorCancellationRequestedAt()).toBeNull();
    });

    test("an operator request after an expiry cancellation keeps the expiry reason and deadline", async () => {
      await expireAndSweep();
      const expired = await service().getStatus(tenantId, runId);
      current = new Date(current.getTime() + 500);
      expect(
        await service().requestCancellation(
          tenantId,
          runId,
          "Operator request",
        ),
      ).toBe("pending");
      expect(await readOperatorCancellationRequestedAt()).toEqual(current);
      const status = await service().getStatus(tenantId, runId);
      expect(status?.cancellationReason).toBe(
        "Maximum deployment lifetime exceeded",
      );
      expect(status?.cancellationDeadline).toBe(expired?.cancellationDeadline);
      expect(status?.cancellationRequestedAt).toBe(
        expired?.cancellationRequestedAt,
      );
    });

    test("a repeated operator request keeps the first operator request time", async () => {
      await service().requestCancellation(tenantId, runId, "Operator request");
      const first = new Date(current);
      current = new Date(current.getTime() + 500);
      await service().requestCancellation(tenantId, runId, "Another request");
      expect(await readOperatorCancellationRequestedAt()).toEqual(first);
    });

    test("an expiry after an operator request keeps the operator request", async () => {
      await service().requestCancellation(tenantId, runId, "Operator request");
      const requested = await service().getStatus(tenantId, runId);
      const operatorAt = await readOperatorCancellationRequestedAt();
      await expireAndSweep();
      const status = await service().getStatus(tenantId, runId);
      expect(status?.cancellationReason).toBe("Operator request");
      expect(status?.cancellationDeadline).toBe(
        requested?.cancellationDeadline,
      );
      expect(await readOperatorCancellationRequestedAt()).toEqual(operatorAt);
    });

    test("an operator request for a terminal run records no operator request", async () => {
      await h.db
        .update(workflowRun)
        .set({ status: "completed" })
        .where(eq(workflowRun.id, runId));
      expect(
        await service().requestCancellation(
          tenantId,
          runId,
          "Operator request",
        ),
      ).toBe("terminal");
      expect(await readOperatorCancellationRequestedAt()).toBeNull();
    });

    // Bounds a request that must not wait on a lock, so a regression
    // fails here instead of at the test runner's timeout.
    async function withinSeconds<T>(work: Promise<T>): Promise<T> {
      let timer: ReturnType<typeof setTimeout> | undefined;
      try {
        return await Promise.race([
          work,
          new Promise<never>((_resolve, reject) => {
            timer = setTimeout(() => {
              reject(new Error("The request waited on a lock"));
            }, 5_000);
          }),
        ]);
      } finally {
        clearTimeout(timer);
      }
    }

    test("a cancellation request does not wait on a held allocation row", async () => {
      // Old unclaimed rows are what a Hub restart finds after a receive
      // whose projection did not finish.
      await leavePending();
      const locked = Promise.withResolvers<undefined>();
      const unlock = Promise.withResolvers<undefined>();
      // A receive holds the allocation row. The key-share lock on the
      // anchor stands in for a child run insert's foreign-key check, which
      // a FOR UPDATE request would wait on.
      const blocker = h.db.transaction(async (tx) => {
        await tx
          .select()
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, allocationId))
          .for("update");
        await tx
          .select()
          .from(workflowRun)
          .where(eq(workflowRun.id, runId))
          .for("key share");
        locked.resolve(undefined);
        await unlock.promise;
      });
      void blocker.catch(locked.reject);
      await locked.promise;
      const lifecycle = service({
        runReader: {
          readLatestRunEvents: async () => {
            throw new Error("A cancellation request read Git");
          },
        },
      });
      try {
        expect(
          await withinSeconds(
            lifecycle.requestCancellation(tenantId, runId, "Operator request"),
          ),
        ).toBe("pending");
      } finally {
        unlock.resolve(undefined);
        await blocker;
      }
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        status: "running",
        cancellationReason: "Operator request",
      });
    });

    test("a request for a run whose accepted history ended keeps that outcome", async () => {
      complete("RunCompleted");
      await leavePending();

      expect(
        await service().requestCancellation(
          tenantId,
          runId,
          "Operator request",
        ),
      ).toBe("pending");
      await service().reconcileNext();

      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "completed",
      );
    });

    test("a request that waits on the anchor keeps an earlier cancellation", async () => {
      const locked = Promise.withResolvers<number>();
      const unlock = Promise.withResolvers<undefined>();
      const expiredAt = new Date(current.getTime() - 500);
      const blocker = h.db.transaction(async (tx) => {
        await tx
          .select()
          .from(workflowRun)
          .where(eq(workflowRun.id, runId))
          .for("update");
        const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
        const pid = backend?.["pid"];
        if (typeof pid !== "number") throw new Error("Missing backend PID");
        locked.resolve(pid);
        await unlock.promise;
        await tx
          .update(workflowRun)
          .set({
            cancellationRequestedAt: expiredAt,
            cancellationDeadline: expiredAt,
            cancellationReason: "Expired",
          })
          .where(eq(workflowRun.id, runId));
      });
      void blocker.catch(locked.reject);
      const blockerPid = await locked.promise;
      let settled = false;
      const request = service()
        .requestCancellation(tenantId, runId, "Operator request")
        .finally(() => {
          settled = true;
        });
      try {
        for (;;) {
          const [waiters] = await h.db.execute(sql`
            select count(*)::int as count from pg_stat_activity
            where ${blockerPid} = any(pg_blocking_pids(pid))
          `);
          if (waiters?.["count"] === 1) break;
          if (settled)
            throw new Error("The request did not wait for the anchor lock");
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
      } finally {
        unlock.resolve(undefined);
        await blocker;
      }

      expect(await request).toBe("pending");
      expect(await service().getStatus(tenantId, runId)).toMatchObject({
        cancellationReason: "Expired",
        cancellationDeadline: expiredAt.toISOString(),
      });
    });

    test("a capacity failure that meets a request in progress leaves the run to cancellation", async () => {
      await h.db
        .update(sidecarAllocation)
        .set({ status: "provisioning", ensureAcceptedGeneration: null })
        .where(eq(sidecarAllocation.id, allocationId));
      const locked = Promise.withResolvers<number>();
      const unlock = Promise.withResolvers<undefined>();
      // The request holds the anchor lock that requestCancellation takes,
      // and commits its cancellation after the failure reaches the anchor.
      const request = h.db.transaction(async (tx) => {
        await tx
          .select()
          .from(workflowRun)
          .where(eq(workflowRun.id, runId))
          .for("no key update");
        const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
        const pid = backend?.["pid"];
        if (typeof pid !== "number") throw new Error("Missing backend PID");
        locked.resolve(pid);
        await unlock.promise;
        await tx
          .update(workflowRun)
          .set({
            cancellationRequestedAt: current,
            cancellationDeadline: current,
            cancellationReason: "Operator request",
          })
          .where(eq(workflowRun.id, runId));
      });
      void request.catch(locked.reject);
      const requestPid = await locked.promise;
      const failure = createSidecarAllocationStore(
        h.db,
      ).failWithoutInfrastructure({
        allocationId,
        expectedStatus: "provisioning",
        expectedGeneration: 1,
        code: "capacity_failed",
        message: "Capacity unavailable",
        now: current,
      });
      let settled = false;
      const failed = failure.finally(() => {
        settled = true;
      });
      try {
        for (;;) {
          const [waiters] = await h.db.execute(sql`
            select count(*)::int as count from pg_stat_activity
            where ${requestPid} = any(pg_blocking_pids(pid))
          `);
          if (waiters?.["count"] === 1) break;
          if (settled)
            throw new Error("The capacity failure did not wait for the anchor");
          await new Promise<void>((resolve) => setImmediate(resolve));
        }
      } finally {
        unlock.resolve(undefined);
        await request;
      }

      expect((await failed)?.status).toBe("failed");
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        status: "running",
        failureCode: null,
        cancellationReason: "Operator request",
      });
    });

    test("later policy edits do not change a deployment's saved retention", async () => {
      complete("RunFailed");
      await leavePending();
      await h.db
        .update(workflowDefinition)
        .set({ lifecyclePolicy: { capacityRetention: { failed: "0s" } } })
        .where(eq(workflowDefinition.id, "definition"));
      await service().reconcileNext();
      expect(
        (await service().getStatus(tenantId, runId))?.capacityReleaseAt,
      ).toBe(new Date(current.getTime() + 900_000).toISOString());
      expect(
        (await service().getStatus(tenantId, runId))?.allocation?.status,
      ).toBe("allocated");
    });

    test("expiry waits for the active ensure lease before releasing capacity", async () => {
      await h.db
        .update(sidecarAllocation)
        .set({
          status: "pending",
          generation: 0,
          sidecarId: null,
          ensureAcceptedGeneration: null,
          nextAttemptAt: new Date(0),
        })
        .where(eq(sidecarAllocation.id, allocationId));
      const started = Promise.withResolvers<undefined>();
      const finishEnsure = Promise.withResolvers<{
        kind: "accepted";
        externalRef: string;
      }>();
      let destroyed = false;
      const allocationStore = createSidecarAllocationStore(h.db, {
        getSidecarInventory: () => ({
          capacity: DEFAULT_SIDECAR_CAPACITY,
          retainedIncarnations: [],
        }),
      });
      const reconciler = createSidecarAllocationReconciler({
        allocationStore,
        resolvePlacementPolicy: async () => ({
          tenantPolicies: [],
          workflowRules: [],
        }),
        resolveDeploymentFor: async () => ({ principalId: "prn_deployer" }),
        plugins: createSidecarPluginRegistry({
          provisioners: [
            {
              id: "test",
              apiVersion: 2,
              bindingFingerprint: "test:1",
              capabilities: [],
              ensure: async () => {
                started.resolve(undefined);
                return finishEnsure.promise;
              },
              destroy: async (request) => {
                expect(request.externalRef).toBe("vm-1");
                destroyed = true;
                return { kind: "destroyed", cleanup: "confirmed" };
              },
            },
          ],
        }),
        router: {
          getCleanupConnection: () => undefined,
          waitForSidecarInventory: async () => undefined,
          undeployAllocation: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          isAllocatedSidecarReady: async () => false,
          holdsAllocatedBinding: () => false,
          waitForAllocatedSidecar: async () => undefined,
          reportedDeploymentFailure: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "ws://hub.example/ws",
        now: () => current,
      });
      const ensuring = reconciler.reconcileNext();
      await started.promise;
      try {
        const provisioning = await allocationStore.findById(allocationId);
        expect(provisioning?.status).toBe("provisioning");
        expect(provisioning?.reconciliationLeaseId).toBeDefined();
        await expire();
        await service().reconcileNext();
        expect(await allocationStore.findById(allocationId)).toMatchObject({
          status: "provisioning",
          generation: provisioning?.generation,
          reconciliationLeaseId: provisioning?.reconciliationLeaseId,
        });
        expect(destroyed).toBe(false);
      } finally {
        finishEnsure.resolve({ kind: "accepted", externalRef: "vm-1" });
        await ensuring;
      }
      expect(await allocationStore.findById(allocationId)).toMatchObject({
        status: "allocated",
        externalRef: "vm-1",
      });
      expect(
        (await allocationStore.findById(allocationId))?.reconciliationLeaseId,
      ).toBeUndefined();
      current = new Date(current.getTime() + 1_000);
      await service().reconcileNext();
      expect((await allocationStore.findById(allocationId))?.status).toBe(
        "releasing",
      );
      await reconciler.reconcileNext();
      expect(destroyed).toBe(true);
      await service().reconcileNext();
      expect((await service().getStatus(tenantId, runId))?.status).toBe(
        "cancelled",
      );
    });

    test("scans past runs that stay due and revisits arrivals on both sides of the cursor after a pause", async () => {
      await addRun("run_z");
      // A cancellation waiting on its capacity release stays due every pass.
      await h.db
        .update(workflowRun)
        .set({
          cancellationRequestedAt: current,
          cancellationDeadline: current,
          cancellationReason: "Cancelled by request",
        })
        .where(inArray(workflowRun.id, [runId, "run_z"]));
      await h.db
        .update(sidecarAllocation)
        .set({ status: "releasing" })
        .where(inArray(sidecarAllocation.anchorRunId, [runId, "run_z"]));
      await leavePending();
      await leavePending("run_z");
      const reads: string[] = [];
      const lifecycle = service({
        runReader: {
          readRunEvents: async (_repo, _ref, id) => {
            reads.push(id);
            return [];
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      await addRun("run_a");
      await addRun("run_zz");
      await leavePending("run_a");
      await leavePending("run_zz");
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(reads).toEqual([runId, "run_z"]);
      current = new Date(current.getTime() + 999);
      expect(await lifecycle.reconcileNext()).toBe(false);
      current = new Date(current.getTime() + 1);
      for (let index = 0; index < 4; index += 1)
        expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await lifecycle.reconcileNext()).toBe(false);
      expect(reads).toEqual([runId, "run_z", "run_a", "run_zz"]);
    });

    test("a branch with nothing due is read once per pass, not once per candidate", async () => {
      // Every live deployment holds an allocation the release branch passes over.
      for (const id of ["run_a", "run_b", "run_c"]) await addRun(id, current);
      await h.db
        .update(workflowRun)
        .set({ expiresAt: current })
        .where(eq(workflowRun.id, runId));
      let releaseReads = 0;
      const lifecycle = service({
        db: drizzle(h.db.$client, {
          schema: dbSchema,
          logger: {
            logQuery(query) {
              if (
                query.includes("cross join lateral") &&
                query.includes('from "sidecar_allocation"')
              )
                releaseReads += 1;
            },
          },
        }),
        sendControl: async () => undefined,
      });
      let visits = 0;
      while (await lifecycle.reconcileNext()) visits += 1;
      expect(visits).toBe(4);
      expect(releaseReads).toBe(1);
    });

    test("work that becomes due behind a branch's next candidate is picked up by the next pass", async () => {
      await addRun("run_a", current);
      await addRun("run_m");
      await addRun("run_z", current);
      await leavePending();
      const cancelled: string[] = [];
      const lifecycle = service({
        sendControl: async (_target, command) => {
          if (command.action === "cancel") cancelled.push(command.runId);
        },
      });
      // run_a, then this deployment's history, by which point the expiry
      // branch has already moved on to run_z.
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await lifecycle.reconcileNext()).toBe(true);
      await h.db
        .update(workflowRun)
        .set({ expiresAt: current })
        .where(eq(workflowRun.id, "run_m"));
      while (await lifecycle.reconcileNext());
      current = new Date(current.getTime() + 1_000);
      while (await lifecycle.reconcileNext());
      expect(cancelled).toContain("run_m");
    });

    test("history a receive settled does not lengthen a later recovery backoff", async () => {
      await leavePending(runId, "wpp_first");
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            reads += 1;
            throw new Error("Unreadable Git");
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(1);
      // The receive settled its own row; a later receive's history fails too.
      await h.db
        .delete(workflowPendingProjection)
        .where(eq(workflowPendingProjection.id, "wpp_first"));
      await leavePending(runId, "wpp_second");
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(2);
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(3);
    });

    test("repeated failures reading the same history double the recovery backoff", async () => {
      await leavePending();
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            reads += 1;
            throw new Error("Unreadable Git");
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(2);
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(2);
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(3);
    });

    test("a request naming the run under another tenant leaves its recovery backoff", async () => {
      await leavePending();
      let reads = 0;
      const lifecycle = service({
        runReader: {
          readRunEvents: async () => {
            reads += 1;
            throw new Error("Unreadable Git");
          },
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(2);
      expect(await lifecycle.releaseCapacity("tenant_other", runId)).toBe(
        "not_found",
      );
      expect(
        await lifecycle.requestCancellation("tenant_other", runId, "Stop"),
      ).toBe("not_found");
      expect(reads).toBe(2);
      current = new Date(current.getTime() + 5_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(reads).toBe(2);
    });

    test("a failed run check does not block later candidates or its next sweep", async () => {
      await addRun("run_z", current);
      await leavePending();
      let unreadable = true;
      const controlled: string[] = [];
      const lifecycle = service({
        runReader: {
          readRunEvents: async (_repo, _ref, id) => {
            if (id === runId && unreadable) throw new Error("Unreadable Git");
            return events;
          },
        },
        sendControl: async (_target, command) => {
          controlled.push(command.runId);
        },
      });
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(controlled).toEqual(["run_z"]);
      expect(await lifecycle.reconcileNext()).toBe(false);
      unreadable = false;
      // The failed deployment backs off before its next Git read.
      current = new Date(current.getTime() + 5_000);
      complete("RunCompleted");
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
        "completed",
      );
    });

    async function loseCapacity(failedAt: Date) {
      await h.db
        .update(sidecarAllocation)
        .set({
          reconciliationLeaseId: "lease",
          reconciliationLeaseExpiresAt: new Date(Date.now() + 3_600_000),
        })
        .where(eq(sidecarAllocation.id, allocationId));
      expect(
        await createSidecarAllocationStore(h.db).beginUnrecoverableRelease({
          expectedStatus: "allocated",
          allocationId,
          expectedGeneration: 1,
          expectedLeaseId: "lease",
          failureCode: "sidecar_lost",
          failureMessage: "The worker is gone",
          now: failedAt,
        }),
      ).not.toBeNull();
    }

    test("an unrecoverable capacity loss waits for accepted history before failing live runs", async () => {
      await addChild("run_child_done");
      await leavePending();
      const failedAt = current;
      await loseCapacity(failedAt);
      expect(await runStates()).toEqual({
        [runId]: "running",
        run_child_done: "running",
      });

      current = new Date(current.getTime() + 60_000);
      await service({
        runReader: childHistory({
          run_child_done: [
            {
              seq: 1,
              type: "RunCompleted",
              body: { type: "RunCompleted", at: failedAt.toISOString() },
            },
          ],
        }),
      }).reconcileNext();
      expect(await runStates()).toEqual({
        [runId]: "failed",
        run_child_done: "completed",
      });
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        endedAt: failedAt,
        infrastructureFailedAt: null,
        failureCode: "sidecar_lost",
        failureMessage: "The worker is gone",
      });
      // A run that ended on its own carries no reason from the Hub.
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, "run_child_done"),
        }),
      ).toMatchObject({ failureCode: null, failureMessage: null });
      expect(await pendingIds()).toEqual([]);
    });

    test("an accepted anchor completion survives unrecoverable capacity loss", async () => {
      complete("RunCompleted");
      await leavePending();
      await loseCapacity(current);
      expect(await runStates()).toEqual({ [runId]: "running" });

      current = new Date(current.getTime() + 60_000);
      await service().reconcileNext();
      expect(await runStates()).toEqual({ [runId]: "completed" });
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        infrastructureFailedAt: null,
        failureCode: null,
        failureMessage: null,
      });
      expect(await pendingIds()).toEqual([]);
    });

    test("an unrecoverable capacity loss with nothing pending fails live runs immediately", async () => {
      await addChild("run_child_live");
      await loseCapacity(current);
      expect(await runStates()).toEqual({
        [runId]: "failed",
        run_child_live: "failed",
      });
      for (const id of [runId, "run_child_live"]) {
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, id),
          }),
        ).toMatchObject({
          infrastructureFailedAt: null,
          failureCode: "sidecar_lost",
          failureMessage: "The worker is gone",
        });
      }
    });

    test("a deferred capacity failure keeps its reason when the runs fail before it is applied", async () => {
      await leavePending();
      await loseCapacity(current);
      const lifecycle = service();
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("live");
      expect(
        await createSidecarAllocationStore(h.db).markDestroyFailed({
          allocationId,
          expectedGeneration: 2,
          code: "destroy_failed",
          message: "The worker could not be destroyed",
          now: current,
        }),
      ).not.toBeNull();
      expect(await runStates()).toEqual({ [runId]: "failed" });

      current = new Date(current.getTime() + 1_000);
      await lifecycle.reconcileNext();
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        infrastructureFailedAt: null,
        failureCode: "sidecar_lost",
        failureMessage: "The worker is gone",
      });
    });

    test("a deferred capacity failure drops its reason when the run's own history ended it first", async () => {
      complete("RunFailed");
      await leavePending();
      await loseCapacity(current);
      const lifecycle = service();
      await lifecycle.releaseCapacity(tenantId, runId);
      expect(await runStates()).toEqual({ [runId]: "failed" });
      expect(
        await createSidecarAllocationStore(h.db).markDestroyFailed({
          allocationId,
          expectedGeneration: 2,
          code: "destroy_failed",
          message: "The worker could not be destroyed",
          now: current,
        }),
      ).not.toBeNull();

      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, runId),
        }),
      ).toMatchObject({
        status: "failed",
        infrastructureFailedAt: null,
        failureCode: null,
        failureMessage: null,
      });
    });

    test("a deferred capacity failure is applied after an explicit request reconciles history", async () => {
      await leavePending();
      const failedAt = current;
      await loseCapacity(failedAt);
      const lifecycle = service();
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("live");
      expect(await pendingIds()).toEqual([]);

      current = new Date(current.getTime() + 1_000);
      expect(await lifecycle.reconcileNext()).toBe(true);
      expect(await runStates()).toEqual({ [runId]: "failed" });
    });

    test("a deferred capacity failure expires the deployment's approvals when it is applied", async () => {
      await seedPendingApproval(h.db, {
        correlationId: "c-parked",
        tenantId,
        anchorRunId: runId,
        runId,
      });
      const approvalStatuses = async () =>
        (await h.db.select({ status: approval.status }).from(approval)).map(
          (row) => row.status,
        );
      await leavePending();
      await loseCapacity(current);
      const lifecycle = service();
      expect(await lifecycle.releaseCapacity(tenantId, runId)).toBe("live");
      // The runs are live until the deferred failure is applied, and so is
      // the approval.
      expect(await approvalStatuses()).toEqual(["pending"]);

      current = new Date(current.getTime() + 1_000);
      expect(await lifecycle.reconcileNext()).toBe(true);

      expect(await runStates()).toEqual({ [runId]: "failed" });
      expect(await approvalStatuses()).toEqual(["expired"]);
    });

    describe("standby", () => {
      type StandbyCall = {
        action: "standby" | "pause" | "idle-check" | "idle-standby" | "wake";
        target: { allocationId: string; generation: number };
        minQuietMs?: number;
        answer: PromiseWithResolvers<{ wakeAt?: string }>;
        answered: () => void;
      };

      // The copy is deployed, so commands wait only for the sidecar's binding.
      beforeEach(async () => {
        await recordRunKey(runId);
      });

      // A lifecycle on a fake sidecar whose commands the test answers, and
      // whose recorded answers it can wait for.
      function standbyService(
        opts: Partial<
          Pick<
            WorkflowLifecycleServiceDeps,
            "db" | "sendControl" | "historyReceives"
          >
        > & { idleConnected?: boolean } = {},
      ) {
        const calls: StandbyCall[] = [];
        const callWaiters: (() => void)[] = [];
        let recorded = Promise.withResolvers<undefined>();
        const binding = {
          held: true,
          generation: 1,
          idleConnected: opts.idleConnected ?? true,
        };
        const call = (
          action: StandbyCall["action"],
          target: StandbyCall["target"],
          answered: (() => void) | undefined,
          minQuietMs?: number,
        ) => {
          const answer = Promise.withResolvers<{ wakeAt?: string }>();
          calls.push({
            action,
            target,
            ...(minQuietMs !== undefined ? { minQuietMs } : {}),
            answer,
            answered: answered ?? (() => undefined),
          });
          for (const wake of callWaiters.splice(0)) wake();
          return answer.promise;
        };
        const lifecycle = service({
          ...opts,
          standbyRouter: {
            putAllocationInStandby: (target, mode, _timeoutMs, answered) =>
              call(mode, target, answered),
            putAllocationInStandbyIfIdle: (
              target,
              minQuietMs,
              _timeoutMs,
              answered,
            ) => call("idle-standby", target, answered, minQuietMs),
            checkAllocationIdle: async (target, minQuietMs) => {
              await call("idle-check", target, undefined, minQuietMs);
            },
            wakeAllocation: async (target, _timeoutMs, answered) => {
              await call("wake", target, answered);
            },
            getIdleStandbyCandidates: () =>
              binding.held && binding.idleConnected
                ? [
                    {
                      allocationId,
                      generation: binding.generation,
                      sidecarId: "sc-1",
                      runId,
                    },
                  ]
                : [],
            holdsAllocatedBinding: () => binding.held,
          },
          onStandbyCommandSettled: () => {
            recorded.resolve(undefined);
          },
        });
        // Settle a command and wait until the Hub has recorded its answer.
        const answer = async (settle: () => void) => {
          recorded = Promise.withResolvers<undefined>();
          settle();
          await recorded.promise;
        };
        return {
          lifecycle,
          calls,
          binding,
          actions: () => calls.map((sent) => sent.action),
          async untilCalls(count: number) {
            while (calls.length < count) {
              await new Promise<void>((resolve) => callWaiters.push(resolve));
            }
          },
          answer,
          // Answer the idle check sent last as idle, and wait until the Hub
          // has sent the standby that follows or decided against it.
          async passIdleCheck() {
            const check = calls.at(-1);
            if (check?.action !== "idle-check")
              throw new Error("the last command sent is not an idle check");
            await answer(() => {
              check.answer.resolve({});
            });
          },
        };
      }

      async function standby() {
        return (await service().getStatus(tenantId, runId))?.standby;
      }

      async function standbyOn(lifecycle: ReturnType<typeof service>) {
        return (await lifecycle.getStatus(tenantId, runId))?.standby;
      }

      // The database, with the read that picks a standby command
      // answering late when asked: the query runs at once, and its rows come
      // back once released, as a slow response would.
      function lateDriveReads() {
        const late = {
          next: false,
          reads: 0,
          read: Promise.withResolvers<undefined>(),
          release: Promise.withResolvers<undefined>(),
        };
        const answeringLate = (builder: object): object =>
          new Proxy(builder, {
            get(target, prop) {
              const value: unknown = Reflect.get(target, prop, target);
              if (typeof value !== "function") return value;
              if (prop !== "then") {
                return (...args: unknown[]) => {
                  const built: unknown = Reflect.apply(value, target, args);
                  return typeof built === "object" && built !== null
                    ? answeringLate(built)
                    : built;
                };
              }
              return (
                onFulfilled?: (rows: unknown) => unknown,
                onRejected?: (cause: unknown) => unknown,
              ) => {
                late.reads += 1;
                const held = late.next;
                late.next = false;
                const rows = new Promise<unknown>((resolve, reject) => {
                  Reflect.apply(value, target, [resolve, reject]);
                });
                const answered = held
                  ? rows.then((read) => {
                      late.read.resolve(undefined);
                      return late.release.promise.then(() => read);
                    })
                  : rows;
                return answered.then(onFulfilled, onRejected);
              };
            },
          });
        const db = new Proxy(h.db, {
          get(target, prop) {
            const value: unknown = Reflect.get(target, prop, target);
            if (typeof value !== "function") return value;
            return (...args: unknown[]) => {
              const built: unknown = Reflect.apply(value, target, args);
              const fields: unknown = args[0];
              return prop === "select" &&
                typeof fields === "object" &&
                fields !== null &&
                "run" in fields &&
                "allocationStatus" in fields &&
                typeof built === "object" &&
                built !== null
                ? answeringLate(built)
                : built;
            };
          },
        });
        return { late, db };
      }

      // The sweep pauses for its interval after each pass.
      async function nextPass(lifecycle: ReturnType<typeof service>) {
        current = new Date(current.getTime() + 1_000);
        return lifecycle.reconcileNext();
      }

      async function setStandby(
        state: WorkflowStandbyState | null,
        opts: { releaseCapacity?: boolean } = {},
      ) {
        await h.db
          .update(workflowRun)
          .set({
            standbyState: state,
            standbyStateAt: current,
            ...(opts.releaseCapacity !== undefined
              ? { standbyReleaseCapacity: opts.releaseCapacity }
              : {}),
          })
          .where(eq(workflowRun.id, runId));
      }

      const keep = { releaseCapacity: false };
      const release = { releaseCapacity: true };

      function allocationNow() {
        return createSidecarAllocationStore(h.db).findById(allocationId);
      }

      async function beginReplacement() {
        await h.db
          .update(sidecarAllocation)
          .set({
            reconciliationLeaseId: "lease",
            reconciliationLeaseExpiresAt: new Date(Date.now() + 60_000),
          })
          .where(eq(sidecarAllocation.id, allocationId));
        return createSidecarAllocationStore(h.db).beginReplacement({
          allocationId,
          expectedStatus: "allocated",
          expectedGeneration: 1,
          expectedLeaseId: "lease",
          firstAttemptAt: current,
          nextAttemptAt: current,
          failureCode: "sidecar_lost",
          failureMessage: "The sidecar was lost",
          now: current,
        });
      }

      test("a standby request is asked of the sidecar once and records the wake time it answered", async () => {
        const { lifecycle, calls, actions, answer } = standbyService();
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe("pending");
        expect(await standby()).toEqual({
          state: "entering",
          changedAt: current.toISOString(),
          wakeAt: null,
          reason: null,
        });

        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(await nextPass(lifecycle)).toBe(false);
        expect(actions()).toEqual(["standby"]);
        expect(calls[0]?.target).toEqual({ allocationId, generation: 1 });

        const wakeAt = new Date(current.getTime() + 60_000).toISOString();
        await answer(() => calls[0]?.answer.resolve({ wakeAt }));
        expect(await standby()).toEqual({
          state: "standby",
          changedAt: current.toISOString(),
          wakeAt,
          reason: null,
        });
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe("settled");
        expect(await nextPass(lifecycle)).toBe(false);
        expect(calls).toHaveLength(1);
      });

      test("a pause is asked of the sidecar once and records the wake time it answered", async () => {
        const { lifecycle, calls, actions, answer } = standbyService();
        expect(await lifecycle.requestPause(tenantId, runId, keep)).toBe(
          "pending",
        );
        expect((await standby())?.state).toBe("pausing");

        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(await nextPass(lifecycle)).toBe(false);
        expect(actions()).toEqual(["pause"]);

        const wakeAt = new Date(current.getTime() + 60_000).toISOString();
        await answer(() => calls[0]?.answer.resolve({ wakeAt }));
        expect(await standby()).toEqual({
          state: "paused",
          changedAt: current.toISOString(),
          wakeAt,
          reason: null,
        });
        expect(await lifecycle.requestPause(tenantId, runId, keep)).toBe(
          "settled",
        );
        // The copy stays, and nothing is asked of the sidecar again.
        expect(await nextPass(lifecycle)).toBe(false);
        expect(calls).toHaveLength(1);
        expect(await allocationNow()).toMatchObject({
          status: "allocated",
          generation: 1,
        });
      });

      test("a pause that releases its capacity has its copy removed once paused", async () => {
        const { lifecycle, calls, answer } = standbyService();
        expect(await lifecycle.requestPause(tenantId, runId, release)).toBe(
          "pending",
        );
        await lifecycle.reconcileNext();
        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("paused");
        // The copy is still there.
        expect(await lifecycle.requestPause(tenantId, runId, release)).toBe(
          "pending",
        );

        expect(await nextPass(lifecycle)).toBe(true);
        expect(await allocationNow()).toMatchObject({
          status: "replacing",
          generation: 2,
          failureCode: "workflow_paused",
        });
        expect((await standby())?.state).toBe("paused");
        // The copy is being removed.
        expect(await lifecycle.requestPause(tenantId, runId, release)).toBe(
          "pending",
        );
        await unlinkAllocation();
        expect(await lifecycle.requestPause(tenantId, runId, release)).toBe(
          "settled",
        );
      });

      test("a pause repeated with a release releases the capacity of a deployment already paused", async () => {
        await setStandby("paused");
        const lifecycle = service();
        expect(await lifecycle.requestPause(tenantId, runId, release)).toBe(
          "pending",
        );
        expect((await standby())?.state).toBe("paused");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(await allocationNow()).toMatchObject({
          status: "replacing",
          failureCode: "workflow_paused",
        });
      });

      test("a later pause keeps the release asked of a pause under way", async () => {
        const lifecycle = service();
        await lifecycle.requestPause(tenantId, runId, release);
        expect(await lifecycle.requestPause(tenantId, runId, keep)).toBe(
          "pending",
        );
        await setStandby("paused");
        expect(await nextPass(lifecycle)).toBe(true);
        expect((await allocationNow())?.status).toBe("replacing");
      });

      test("a pause starts without the release of a pause that ended", async () => {
        const lifecycle = service();
        await lifecycle.requestPause(tenantId, runId, release);
        // The sidecar refused that pause, and the child runs.
        await setStandby(null);
        expect(await lifecycle.requestPause(tenantId, runId, keep)).toBe(
          "pending",
        );
        await setStandby("paused");
        expect(await nextPass(lifecycle)).toBe(false);
        expect((await allocationNow())?.status).toBe("allocated");
      });

      // What the reconciler leaves once a paused deployment's copy is removed.
      async function unlinkAllocation() {
        await h.db
          .update(sidecarAllocation)
          .set({
            status: "unlinked",
            sidecarId: null,
            ensureAcceptedGeneration: null,
            deploymentCleanupConfirmed: true,
            providerHoldReleased: true,
            nextAttemptAt: null,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
          })
          .where(eq(sidecarAllocation.id, allocationId));
        await h.db.transaction((tx) =>
          retireRunPrincipalKey(tx, tenantId, runId),
        );
      }

      test("the sweep leaves the copy of a paused deployment that keeps its capacity", async () => {
        await setStandby("paused");
        const lifecycle = service();

        expect(await nextPass(lifecycle)).toBe(false);
        expect(await allocationNow()).toMatchObject({
          status: "allocated",
          generation: 1,
        });
        expect(await loadRunPrincipalActiveKey(h.db, tenantId, runId)).not.toBe(
          null,
        );
      });

      test("the sweep removes the copy of a paused deployment whose capacity is released, and keeps it paused", async () => {
        await setStandby("paused", { releaseCapacity: true });
        const lifecycle = service();

        expect(await nextPass(lifecycle)).toBe(true);
        expect(
          await createSidecarAllocationStore(h.db).findById(allocationId),
        ).toMatchObject({
          status: "replacing",
          generation: 2,
          failureCode: "workflow_paused",
        });
        expect((await standby())?.state).toBe("paused");
        expect(await loadRunPrincipalActiveKey(h.db, tenantId, runId)).toBe(
          null,
        );
        expect(await nextPass(lifecycle)).toBe(false);
      });

      test("a wake places an unlinked deployment again through its provisioner chooser", async () => {
        await setStandby("paused");
        await unlinkAllocation();
        const lifecycle = service();
        expect(await nextPass(lifecycle)).toBe(false);

        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect((await standby())?.state).toBe("resuming");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(
          await createSidecarAllocationStore(h.db).findById(allocationId),
        ).toMatchObject({
          status: "replacing",
          generation: 2,
          deploymentCleanupConfirmed: true,
          providerHoldReleased: true,
          failureCode: "workflow_wake_requested",
        });
        expect((await standby())?.state).toBe("resuming");
      });

      test("a wake once the paused copy's removal began places the deployment when the copy is gone", async () => {
        await setStandby("paused", { releaseCapacity: true });
        const lifecycle = service();
        expect(await nextPass(lifecycle)).toBe(true);

        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect((await standby())?.state).toBe("resuming");
        // The reconciler places it once the copy is gone.
        expect(await nextPass(lifecycle)).toBe(false);
        expect(await allocationNow()).toMatchObject({
          status: "replacing",
          generation: 2,
          failureCode: "workflow_paused",
        });
      });

      test("a wake runs a paused deployment again on the copy it kept, also one whose release had not begun", async () => {
        await setStandby("paused", { releaseCapacity: true });
        const { lifecycle, calls, actions, answer } = standbyService();
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect((await standby())?.state).toBe("waking");

        await lifecycle.reconcileNext();
        expect(actions()).toEqual(["wake"]);
        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("awake");
        expect(await nextPass(lifecycle)).toBe(false);
        expect(await allocationNow()).toMatchObject({
          status: "allocated",
          generation: 1,
        });
        expect(
          (
            await h.db.query.workflowRun.findFirst({
              where: eq(workflowRun.id, runId),
            })
          )?.standbyReleaseCapacity,
        ).toBe(false);
      });

      test("a wake that cannot place the deployment leaves it paused with its pending timer", async () => {
        const wakeAt = new Date(current.getTime() + 60_000);
        await setStandby("paused");
        await h.db
          .update(workflowRun)
          .set({ standbyWakeAt: wakeAt })
          .where(eq(workflowRun.id, runId));
        await unlinkAllocation();
        const lifecycle = service();

        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(
          await createSidecarAllocationStore(h.db).failWithoutInfrastructure({
            allocationId,
            expectedStatus: "replacing",
            expectedGeneration: 2,
            code: "provisioner_declined",
            message: "No provisioner",
          }),
        ).toMatchObject({ status: "unlinked" });

        expect(await standby()).toMatchObject({
          state: "paused",
          wakeAt: wakeAt.toISOString(),
        });
      });

      test("a cancellation releases an unlinked deployment and stops its runs", async () => {
        await setStandby("paused");
        await unlinkAllocation();
        const lifecycle = service();

        expect(
          await lifecycle.requestCancellation(tenantId, runId, "Not needed"),
        ).toBe("pending");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(
          await createSidecarAllocationStore(h.db).findById(allocationId),
        ).toMatchObject({
          status: "releasing",
          deploymentCleanupConfirmed: true,
          providerHoldReleased: true,
        });
        expect(await nextPass(lifecycle)).toBe(true);
        expect(
          (
            await h.db.query.workflowRun.findFirst({
              where: eq(workflowRun.id, runId),
            })
          )?.status,
        ).toBe("cancelled");
      });

      test("a cancellation fails the runs of a paused deployment whose unlink stopped, without waiting for its capacity", async () => {
        await setStandby("paused");
        // The sidecar left before it confirmed the copy's removal.
        await h.db
          .update(sidecarAllocation)
          .set({
            status: "destroy_failed",
            generation: 2,
            deploymentCleanupConfirmed: false,
            nextAttemptAt: null,
            reconciliationLeaseId: null,
            reconciliationLeaseExpiresAt: null,
            failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
            failureMessage: "The sidecar did not reconnect",
          })
          .where(eq(sidecarAllocation.id, allocationId));
        await h.db.transaction((tx) =>
          retireRunPrincipalKey(tx, tenantId, runId),
        );
        const { dispatch } = await createWorkflowRunDispatchStore(h.db).enqueue(
          {
            anchorRunId: runId,
            messageId: "held-mail",
            senderAddress: "sender@tenant.example",
            rawMessage: new Uint8Array([1]),
            stepGrants: [],
          },
        );
        const lifecycle = service();
        expect(await nextPass(lifecycle)).toBe(false);

        expect(
          await lifecycle.requestCancellation(tenantId, runId, "Not needed"),
        ).toBe("pending");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(
          await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, runId),
          }),
        ).toMatchObject({
          status: "failed",
          failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
        });
        expect(
          await createWorkflowRunDispatchStore(h.db).findById(dispatch.id),
        ).toMatchObject({
          status: "abandoned",
          failureCode: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
        });
        // The capacity still waits for the sidecar or an operator.
        expect(
          (await createSidecarAllocationStore(h.db).findById(allocationId))
            ?.status,
        ).toBe("destroy_failed");
        expect(await nextPass(lifecycle)).toBe(false);
      });

      test.each(["entering", "standby"] as const)(
        "a pause takes over from %s",
        async (state) => {
          await setStandby(state);
          const { lifecycle, actions } = standbyService();
          expect(await lifecycle.requestPause(tenantId, runId, keep)).toBe(
            "pending",
          );
          expect((await standby())?.state).toBe("pausing");
          await lifecycle.reconcileNext();
          expect(actions()).toEqual(["pause"]);
        },
      );

      test.each([
        ["standby", "pausing", "paused"],
        ["standby", "paused", "paused"],
        ["standby", "resuming", "resuming"],
        ["pause", "resuming", "resuming"],
      ] as const)(
        "a %s request conflicts with a deployment that is %s",
        async (request, state, conflict) => {
          await setStandby(state);
          const lifecycle = service();
          expect(
            await (request === "standby"
              ? lifecycle.requestStandby(tenantId, runId)
              : lifecycle.requestPause(tenantId, runId, keep)),
          ).toBe(conflict);
          expect((await standby())?.state).toBe(state);
        },
      );

      test("a standby request and a wake do not wait for a pack receive holding the allocation row", async () => {
        const { lifecycle } = standbyService();
        const locked = Promise.withResolvers<undefined>();
        const release = Promise.withResolvers<undefined>();
        const receive = h.db.transaction(async (tx) => {
          await tx
            .select()
            .from(sidecarAllocation)
            .where(eq(sidecarAllocation.id, allocationId))
            .for("update");
          locked.resolve(undefined);
          await release.promise;
        });
        try {
          await Promise.race([
            locked.promise,
            receive.then(() => {
              throw new Error("Receive ended before locking");
            }),
          ]);
          expect(await lifecycle.requestStandby(tenantId, runId)).toBe(
            "pending",
          );
          expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        } finally {
          release.resolve(undefined);
          await receive;
        }
      });

      test("a sweep pass over a deployment that is not being woken does not wait for a pack receive holding the allocation row", async () => {
        await setStandby("entering");
        const { lifecycle, actions } = standbyService();
        const locked = Promise.withResolvers<undefined>();
        const release = Promise.withResolvers<undefined>();
        const receive = h.db.transaction(async (tx) => {
          await tx
            .select()
            .from(sidecarAllocation)
            .where(eq(sidecarAllocation.id, allocationId))
            .for("update");
          locked.resolve(undefined);
          await release.promise;
        });
        try {
          await Promise.race([
            locked.promise,
            receive.then(() => {
              throw new Error("Receive ended before locking");
            }),
          ]);
          await lifecycle.reconcileNext();
          expect(actions()).toEqual(["standby"]);
        } finally {
          release.resolve(undefined);
          await receive;
        }
      });

      test("a cancellation clears the reason a standby request was refused", async () => {
        const lifecycle = service();
        await h.db
          .update(workflowRun)
          .set({
            standbyStateAt: current,
            standbyReason:
              "The sidecar refused to put the deployment in standby",
          })
          .where(eq(workflowRun.id, runId));

        await lifecycle.requestCancellation(tenantId, runId, "Stop");
        expect((await standby())?.reason).toBeNull();
      });

      test("a deployment that holds no sidecar capacity refuses a standby request and a wake, awake or in standby", async () => {
        const { lifecycle, actions } = standbyService();
        await h.db
          .update(sidecarAllocation)
          .set({ status: "released" })
          .where(eq(sidecarAllocation.id, allocationId));

        expect(await lifecycle.requestStandby(tenantId, runId)).toBe(
          "unallocated",
        );
        expect(await lifecycle.requestWake(tenantId, runId)).toBe(
          "unallocated",
        );
        await setStandby("standby");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe(
          "unallocated",
        );
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe(
          "unallocated",
        );
        expect(await standby()).toEqual({
          state: "standby",
          changedAt: current.toISOString(),
          wakeAt: null,
          reason: null,
        });
        expect(await nextPass(lifecycle)).toBe(false);
        expect(actions()).toEqual([]);
      });

      test("the sweep leaves a standby request its sidecar is answering, but still takes the run's expiry", async () => {
        const controls: string[] = [];
        const { lifecycle, actions, binding } = standbyService({
          sendControl: async (_target, command) => {
            controls.push(command.action);
          },
        });
        await lifecycle.requestStandby(tenantId, runId);
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(actions()).toEqual(["standby"]);
        expect(await nextPass(lifecycle)).toBe(false);

        // Without its binding the sidecar answers nothing more.
        binding.held = false;
        expect(await nextPass(lifecycle)).toBe(true);
        binding.held = true;
        expect(await nextPass(lifecycle)).toBe(false);

        await h.db
          .update(workflowRun)
          .set({ expiresAt: current })
          .where(eq(workflowRun.id, runId));
        expect(await nextPass(lifecycle)).toBe(true);
        expect(controls).toEqual(["cancel"]);
        expect(actions()).toEqual(["standby"]);
        // The expiry abandons the standby request in progress.
        expect(await standby()).toMatchObject({
          state: "awake",
          changedAt: current.toISOString(),
        });
      });

      test("the sweep leaves a wake its sidecar is answering", async () => {
        await setStandby("standby");
        const { lifecycle, calls, actions, answer, binding } = standbyService();
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(actions()).toEqual(["wake"]);
        expect(await nextPass(lifecycle)).toBe(false);
        binding.held = false;
        expect(await nextPass(lifecycle)).toBe(true);
        binding.held = true;
        expect(await nextPass(lifecycle)).toBe(false);
        expect(actions()).toEqual(["wake"]);
        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("awake");
      });

      test.each([
        ["cancellation", "standby"],
        ["cancellation", "waking"],
        ["expiry", "standby"],
        ["expiry", "waking"],
      ] as const)(
        "a %s of a run whose child is %s leaves it awake and sends no standby command",
        async (ending, from) => {
          const { lifecycle, actions } = standbyService({
            sendControl: async () => undefined,
          });
          await setStandby(from);
          if (ending === "cancellation") {
            expect(
              await lifecycle.requestCancellation(tenantId, runId, "Stop"),
            ).toBe("pending");
          } else {
            await h.db
              .update(workflowRun)
              .set({ expiresAt: current })
              .where(eq(workflowRun.id, runId));
            await nextPass(lifecycle);
          }
          const [run] = await h.db
            .select({ cancelledAt: workflowRun.cancellationRequestedAt })
            .from(workflowRun)
            .where(eq(workflowRun.id, runId));
          expect(run?.cancelledAt).not.toBeNull();
          expect((await standby())?.state).toBe("awake");
          await nextPass(lifecycle);
          expect(actions()).toEqual([]);
        },
      );

      test("a standby request answered after cancellation is not recorded", async () => {
        const controls: string[] = [];
        const { lifecycle, calls, answer } = standbyService({
          sendControl: async (_target, command) => {
            controls.push(command.action);
          },
        });
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        expect(calls).toHaveLength(1);
        expect(
          await lifecycle.requestCancellation(tenantId, runId, "Stop"),
        ).toBe("pending");
        await answer(() =>
          calls[0]?.answer.resolve({
            wakeAt: new Date(current.getTime() + 60_000).toISOString(),
          }),
        );
        expect(await standby()).toMatchObject({
          state: "awake",
          wakeAt: null,
        });
        expect(await nextPass(lifecycle)).toBe(true);
        expect(controls).toHaveLength(1);
        expect(calls).toHaveLength(1);
      });

      test("an old generation's standby answer after replacement is not recorded", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        expect(calls[0]?.target).toEqual({ allocationId, generation: 1 });
        expect((await beginReplacement())?.status).toBe("replacing");
        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("entering");
      });

      test("a wake runs the child again and a repeated one is settled", async () => {
        await setStandby("standby");
        const { lifecycle, calls, actions, answer } = standbyService();
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect((await standby())?.state).toBe("waking");
        await lifecycle.reconcileNext();
        expect(actions()).toEqual(["wake"]);
        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("awake");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("settled");
      });

      test("a command waits for its sidecar's binding and goes out again once its connection closed, and a refusal records why", async () => {
        const { lifecycle, calls, actions, answer, binding } = standbyService();
        binding.held = false;
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        expect(calls).toEqual([]);

        binding.held = true;
        await nextPass(lifecycle);
        expect(actions()).toEqual(["standby"]);

        binding.held = false;
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        await nextPass(lifecycle);
        expect(actions()).toEqual(["standby"]);
        binding.held = true;
        await nextPass(lifecycle);
        expect(actions()).toEqual(["standby", "standby"]);

        // A command that got no answer is asked again once its wait is up.
        await answer(() =>
          calls[1]?.answer.reject(
            new WorkflowControlTimeoutError("Workflow control timed out"),
          ),
        );
        await nextPass(lifecycle);
        await nextPass(lifecycle);
        expect(actions()).toEqual(["standby", "standby", "standby"]);

        await answer(() =>
          calls[2]?.answer.reject(
            new WorkflowControlRejectedError(
              "The deployment was not put in standby: the workflow run has ended",
            ),
          ),
        );
        expect(await standby()).toEqual({
          state: "awake",
          changedAt: current.toISOString(),
          wakeAt: null,
          reason:
            "The sidecar refused to put the deployment in standby: The deployment was not put in standby: the workflow run has ended",
        });
      });

      test.each(["wake", "standby"] as const)(
        "a wake reaches a standby request still in progress, when the %s's answer is recorded first",
        async (first) => {
          const { lifecycle, calls, actions, answer, untilCalls } =
            standbyService();
          await lifecycle.requestStandby(tenantId, runId);
          await lifecycle.reconcileNext();
          expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
          await untilCalls(2);
          expect(actions()).toEqual(["standby", "wake"]);

          // The child stopped before the wake reached it.
          const [enterStandby, wake] = [calls[0], calls[1]];
          for (const sent of first === "wake"
            ? [wake, enterStandby]
            : [enterStandby, wake])
            await answer(() => sent?.answer.resolve({}));
          expect((await standby())?.state).toBe("awake");
          expect(await nextPass(lifecycle)).toBe(false);
          expect(calls).toHaveLength(2);
        },
      );

      test.each(["pause", "standby"] as const)(
        "a pause reaches a standby request still in progress, when the %s's answer is recorded first",
        async (first) => {
          const { lifecycle, calls, actions, answer, untilCalls } =
            standbyService();
          await lifecycle.requestStandby(tenantId, runId);
          await lifecycle.reconcileNext();
          expect(await lifecycle.requestPause(tenantId, runId, keep)).toBe(
            "pending",
          );
          await untilCalls(2);
          expect(actions()).toEqual(["standby", "pause"]);

          const [enterStandby, pause] = [calls[0], calls[1]];
          for (const sent of first === "pause"
            ? [pause, enterStandby]
            : [enterStandby, pause])
            await answer(() => sent?.answer.resolve({}));
          expect((await standby())?.state).toBe("paused");
          expect(await nextPass(lifecycle)).toBe(false);
          expect(calls).toHaveLength(2);
        },
      );

      test("a standby request another Hub waits to ask again does not hold back a pause", async () => {
        const { lifecycle, calls, actions, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(new WorkflowControlInitializingError()),
        );
        await nextPass(lifecycle);
        await answer(() =>
          calls[1]?.answer.reject(new WorkflowControlInitializingError()),
        );
        expect(actions()).toEqual(["standby", "standby"]);

        // Recorded elsewhere, so this Hub still holds its standby retry, due
        // after the next pass.
        expect(await service().requestPause(tenantId, runId, keep)).toBe(
          "pending",
        );
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions()).toEqual(["standby", "standby", "pause"]);
      });

      test("a wake after a standby request whose history was still arriving reaches the stopped child", async () => {
        const { lifecycle, calls, actions, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlHistoryPendingError(
              "refs/heads/events is at another commit on the Hub",
            ),
          ),
        );
        expect((await standby())?.state).toBe("entering");

        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        await nextPass(lifecycle);
        expect(actions()).toEqual(["standby", "wake"]);
        await answer(() => calls[1]?.answer.resolve({}));
        expect((await standby())?.state).toBe("awake");
      });

      test("a command that gets no answer goes out again more slowly, and says why until it is answered", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "entering",
          reason: expect.stringContaining("The connection closed"),
        });
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(calls).toHaveLength(1);

        await nextPass(lifecycle);
        expect(calls).toHaveLength(2);
        await answer(() =>
          calls[1]?.answer.reject(
            new WorkflowControlTimeoutError("Nothing came back"),
          ),
        );
        // The wait doubled.
        expect(await nextPass(lifecycle)).toBe(false);
        expect(calls).toHaveLength(2);
        await nextPass(lifecycle);
        expect(calls).toHaveLength(3);

        await answer(() => calls[2]?.answer.resolve({}));
        expect(await standby()).toMatchObject({
          state: "standby",
          reason: null,
        });
      });

      test("a standby request whose history is on its way waits more slowly without a reason", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlHistoryPendingError("still landing"),
          ),
        );
        expect(await standby()).toMatchObject({
          state: "entering",
          reason: null,
        });
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(calls).toHaveLength(1);
        await nextPass(lifecycle);
        expect(calls).toHaveLength(2);
      });

      test("a pending projection does not cut a standby retry's wait short", async () => {
        const historyReceives = createWorkflowHistoryReceiveTracker();
        const pending = await leavePending();
        historyReceives.begin(pending);
        const { lifecycle, calls, answer } = standbyService({
          historyReceives,
        });
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlHistoryPendingError("still landing"),
          ),
        );
        await nextPass(lifecycle);
        await answer(() =>
          calls[1]?.answer.reject(
            new WorkflowControlHistoryPendingError("still landing"),
          ),
        );
        // The second wait is two seconds. Each pass takes the run for its
        // projection, and only the one after that wait asks again.
        expect(await nextPass(lifecycle)).toBe(true);
        expect(calls).toHaveLength(2);
        expect(await nextPass(lifecycle)).toBe(true);
        expect(calls).toHaveLength(3);
        historyReceives.end(pending);
      });

      test("a standby request or a wake for a run whose accepted history ended is pending, and the sweep records its outcome", async () => {
        const { lifecycle, calls } = standbyService();
        complete("RunCompleted");
        await leavePending();
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe("pending");
        await setStandby("standby");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(calls).toHaveLength(0);
        expect((await lifecycle.getStatus(tenantId, runId))?.status).toBe(
          "completed",
        );
      });

      test("a failure that is not the sidecar's keeps its text out of the reason", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new Error('Failed query: select "secret" from "workflow_run"'),
          ),
        );
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "entering",
          reason:
            "The Hub could not put the deployment in standby yet and keeps asking",
        });
      });

      test("a retry's note stays on the Hub that retries, and a restart starts without it", async () => {
        const before = standbyService();
        await before.lifecycle.requestStandby(tenantId, runId);
        await before.lifecycle.reconcileNext();
        await before.answer(() =>
          before.calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect((await standbyOn(before.lifecycle))?.reason).toContain(
          "The connection closed",
        );

        const after = standbyService();
        expect(await standbyOn(after.lifecycle)).toMatchObject({
          state: "entering",
          reason: null,
        });
        await after.lifecycle.reconcileNext();
        await after.answer(() => after.calls[0]?.answer.resolve({}));
        expect(await standbyOn(after.lifecycle)).toMatchObject({
          state: "standby",
          reason: null,
        });
      });

      test("an answered wake says nothing of the retry before it", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await setStandby("standby");
        await lifecycle.requestWake(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect((await standbyOn(lifecycle))?.reason).toContain(
          "The connection closed",
        );

        await nextPass(lifecycle);
        await answer(() => calls[1]?.answer.resolve({}));
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "awake",
          reason: null,
        });
      });

      test("a retry's note does not replace why the wake was needed", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await setStandby("waking");
        await h.db
          .update(workflowRun)
          .set({ standbyReason: "No standby was asked for" })
          .where(eq(workflowRun.id, runId));
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect((await standbyOn(lifecycle))?.reason).toContain(
          "The connection closed",
        );

        await nextPass(lifecycle);
        await answer(() => calls[1]?.answer.resolve({}));
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "awake",
          reason: "No standby was asked for",
        });
      });

      test("a next request starts without the note an earlier one left", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect((await standbyOn(lifecycle))?.reason).toContain(
          "The connection closed",
        );

        await lifecycle.requestWake(tenantId, runId);
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "waking",
          reason: null,
        });
      });

      test("a wake the sidecar refuses ends the request and says why", async () => {
        const { lifecycle, calls, actions, answer } = standbyService();
        await setStandby("standby");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(actions()).toEqual(["wake"]);

        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlRejectedError(
              "The deployment has no workflow child to wake",
            ),
          ),
        );
        expect(await standby()).toEqual({
          state: "awake",
          changedAt: current.toISOString(),
          wakeAt: null,
          reason:
            "The sidecar refused to wake the deployment: The deployment has no workflow child to wake",
        });
        expect(await nextPass(lifecycle)).toBe(false);
        expect(calls).toHaveLength(1);
      });

      test("an answer to an earlier request does not settle a later one", async () => {
        const { lifecycle, calls, actions, answer, untilCalls } =
          standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await lifecycle.requestWake(tenantId, runId);
        await untilCalls(2);
        await answer(() => calls[1]?.answer.resolve({}));
        current = new Date(current.getTime() + 1_000);
        await lifecycle.requestStandby(tenantId, runId);

        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("entering");
        await nextPass(lifecycle);
        expect(actions()).toEqual(["standby", "wake", "standby"]);
        await answer(() => calls[2]?.answer.resolve({}));
        expect((await standby())?.state).toBe("standby");
      });

      test("a failure of an earlier request neither delays nor explains a later one", async () => {
        const { lifecycle, calls, actions, answer, untilCalls } =
          standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await lifecycle.requestWake(tenantId, runId);
        await untilCalls(2);
        await answer(() => calls[1]?.answer.resolve({}));
        current = new Date(current.getTime() + 1_000);
        await lifecycle.requestStandby(tenantId, runId);

        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "entering",
          reason: null,
        });
        await lifecycle.reconcileNext();
        await untilCalls(3);
        expect(actions()).toEqual(["standby", "wake", "standby"]);
      });

      test("an answer to an earlier request leaves a later one's retry alone", async () => {
        const { lifecycle, calls, answer, untilCalls } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await lifecycle.requestWake(tenantId, runId);
        await untilCalls(2);
        await answer(() => calls[1]?.answer.resolve({}));
        current = new Date(current.getTime() + 1_000);
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        await untilCalls(3);
        await answer(() =>
          calls[2]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );

        await answer(() => calls[0]?.answer.resolve({}));
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "entering",
          reason: expect.stringContaining("The connection closed"),
        });
      });

      test("a wake asked while an earlier drive's read answers late goes out after that drive decided", async () => {
        const { late, db } = lateDriveReads();
        const { lifecycle, calls, actions, answer, untilCalls } =
          standbyService({ db });
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        expect(actions()).toEqual(["standby"]);

        // A hello's drive read `entering` before the wake was asked for.
        late.next = true;
        const hello = lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: true,
        });
        await late.read.promise;
        const reads = late.reads;
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(late.reads).toBe(reads);

        late.release.resolve(undefined);
        await hello;
        await untilCalls(2);
        expect(actions()).toEqual(["standby", "wake"]);
        await answer(() => calls[1]?.answer.resolve({}));
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlRejectedError(
              "The deployment was not put in standby: the deployment was woken",
            ),
          ),
        );
        expect((await standby())?.state).toBe("awake");
        expect(await nextPass(lifecycle)).toBe(false);
        expect(calls).toHaveLength(2);
      });

      test("a report the sidecar sent after a standby request's answer is applied after it", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();

        calls[0]?.answered();
        const woken = lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: false,
          reason: "Woken by mail",
        });
        await answer(() => calls[0]?.answer.resolve({}));
        await woken;
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "Woken by mail",
        });
      });

      test("a hello received before a standby request's answer is recorded before it", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();

        // A hello finding the child running arrives, then the answer.
        const hello = lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: false,
        });
        calls[0]?.answered();
        await answer(() => calls[0]?.answer.resolve({}));
        await hello;
        expect((await standby())?.state).toBe("standby");
      });

      test("an answer the Hub cannot record is asked for again", async () => {
        const { outage, db } = failingTransactions();
        outage.failing = false;
        const { lifecycle, calls, answer } = standbyService({ db });
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        outage.failing = true;
        await answer(() => calls[0]?.answer.resolve({}));
        expect((await standby())?.state).toBe("entering");
        outage.failing = false;
        await nextPass(lifecycle);
        expect(calls).toHaveLength(2);
        await answer(() => calls[1]?.answer.resolve({}));
        expect((await standby())?.state).toBe("standby");
      });

      test("a refusal the Hub cannot record is asked for again", async () => {
        const { outage, db } = failingTransactions();
        outage.failing = false;
        const { lifecycle, calls, answer } = standbyService({ db });
        await lifecycle.requestStandby(tenantId, runId);
        await lifecycle.reconcileNext();
        outage.failing = true;
        await answer(() =>
          calls[0]?.answer.reject(new WorkflowControlRejectedError("no")),
        );
        expect((await standby())?.state).toBe("entering");
        outage.failing = false;
        await nextPass(lifecycle);
        expect(calls).toHaveLength(2);
      });

      // The sidecar of a deployment in `state` misses its connect deadline, and
      // the classifier reads the committed log: a sleeping run and a run with no
      // log yet answer `not-parked`, as `parked-run.test.ts` covers.
      async function loseSidecar(
        verdict: "parked" | "not-parked" | "unknown",
        state: WorkflowStandbyState = "standby",
      ) {
        await setStandby(state);
        await h.db
          .update(sidecarAllocation)
          .set({
            ensureAcceptedGeneration: 1,
            connectDeadline: current,
            nextAttemptAt: current,
          })
          .where(eq(sidecarAllocation.id, allocationId));
        const allocations = createSidecarAllocationStore(h.db, {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
        });
        await allocations.wakeReconciliation(allocationId, 1);
        const reconciler = createSidecarAllocationReconciler({
          allocationStore: allocations,
          resolvePlacementPolicy: async () => ({
            tenantPolicies: [],
            workflowRules: [],
          }),
          resolveDeploymentFor: async () => ({ principalId: "prn_deployer" }),
          plugins: createSidecarPluginRegistry({
            provisioners: [
              {
                id: "test",
                apiVersion: 2,
                bindingFingerprint: "test:1",
                capabilities: [],
                ensure: async () => ({ kind: "accepted" }),
                destroy: async () => ({
                  kind: "destroyed",
                  cleanup: "confirmed",
                }),
              },
            ],
          }),
          router: {
            getCleanupConnection: () => undefined,
            waitForSidecarInventory: async () => undefined,
            undeployAllocation: async () => undefined,
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            isAllocatedSidecarReady: async () => false,
            holdsAllocatedBinding: () => false,
            waitForAllocatedSidecar: async () => {
              throw new Error("The sidecar never connected");
            },
            reportedDeploymentFailure: () => undefined,
            syncSidecar: async () => undefined,
          },
          classifyParkedRun: async () => ({ verdict, reason: "test" }),
          hubWebSocketUrl: "ws://hub.example/ws",
          now: () => current,
        });
        expect(await reconciler.reconcileNext()).toBe(true);
        return allocations.findById(allocationId);
      }

      test("a deployment in standby whose runs are parked moves to replacement capacity when its sidecar is lost", async () => {
        expect(await loseSidecar("parked")).toMatchObject({
          status: "replacing",
          generation: 2,
        });
        expect(await standby()).toMatchObject({
          state: "entering",
          reason: expect.stringContaining("replacement capacity"),
        });
        expect((await service().getStatus(tenantId, runId))?.status).toBe(
          "running",
        );
      });

      test.each(["not-parked", "unknown"] as const)(
        "a deployment in standby fails when its sidecar is lost and the classifier answers %s",
        async (verdict) => {
          expect((await loseSidecar(verdict))?.status).toBe("releasing");
          const state = await service().getStatus(tenantId, runId);
          expect(state).toMatchObject({
            status: "failed",
            standby: null,
            allocation: {
              failureCode: "sidecar_connect_failed",
              failureMessage: "The sidecar never connected",
            },
          });
        },
      );

      test.each(["parked", "not-parked"] as const)(
        "a paused deployment whose sidecar is lost has its copy removed and stays paused, where the classifier answers %s",
        async (verdict) => {
          expect(await loseSidecar(verdict, "paused")).toMatchObject({
            status: "replacing",
            generation: 2,
            failureCode: "sidecar_connect_failed",
          });
          expect(await service().getStatus(tenantId, runId)).toMatchObject({
            status: "running",
            standby: { state: "paused" },
          });
        },
      );

      test("a replacement of a paused deployment removes its copy and keeps it paused", async () => {
        await setStandby("paused");
        expect(await beginReplacement()).toMatchObject({
          status: "replacing",
          generation: 2,
        });
        expect((await standby())?.state).toBe("paused");
      });

      async function claimForFailure() {
        await h.db
          .update(sidecarAllocation)
          .set({
            reconciliationLeaseId: "lease",
            reconciliationLeaseExpiresAt: new Date(Date.now() + 60_000),
          })
          .where(eq(sidecarAllocation.id, allocationId));
        return createSidecarAllocationStore(h.db);
      }
      const failure = {
        allocationId,
        expectedGeneration: 1,
        expectedLeaseId: "lease",
        failureCode: "sidecar_connect_failed",
        failureMessage: "The sidecar was lost",
      };
      const failCopy = {
        "an unrecoverable release": async (
          allocations: Awaited<ReturnType<typeof claimForFailure>>,
        ) =>
          (await allocations.beginUnrecoverableRelease({
            ...failure,
            expectedStatus: "allocated",
            now: current,
          })) !== null,
        "a reported stop": async (
          allocations: Awaited<ReturnType<typeof claimForFailure>>,
        ) =>
          (await allocations.failStoppedDeployment({
            ...failure,
            now: current,
          })) !== null,
      };

      test.each(["an unrecoverable release", "a reported stop"] as const)(
        "the copy of a paused deployment is removed instead of failing it after %s",
        async (kind) => {
          await setStandby("paused");
          const allocations = await claimForFailure();
          expect(await failCopy[kind](allocations)).toBe(true);
          expect(await allocations.findById(allocationId)).toMatchObject({
            status: "replacing",
            generation: 2,
          });
          expect(
            (
              await h.db.query.workflowRun.findFirst({
                where: eq(workflowRun.id, runId),
              })
            )?.status,
          ).toBe("running");
          expect((await standby())?.state).toBe("paused");
        },
      );

      test("a woken deployment's new copy that fails to start ends the wake and is removed", async () => {
        await setStandby("resuming");
        // The new copy records a key only once it deploys.
        await h.db.transaction((tx) =>
          retireRunPrincipalKey(tx, tenantId, runId),
        );
        const allocations = await claimForFailure();
        expect(
          await allocations.beginUnrecoverableRelease({
            ...failure,
            expectedStatus: "allocated",
            now: current,
          }),
        ).toMatchObject({ status: "replacing", generation: 2 });
        expect(await standby()).toMatchObject({
          state: "paused",
          reason:
            "The wake could not place the deployment, which stays paused: The sidecar was lost",
        });
      });

      test("replacement capacity ends a wake and the note its retry left", async () => {
        const { lifecycle, calls, answer } = standbyService();
        await setStandby("standby");
        await lifecycle.requestWake(tenantId, runId);
        await lifecycle.reconcileNext();
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        expect((await standbyOn(lifecycle))?.reason).toContain(
          "The connection closed",
        );

        await beginReplacement();
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "awake",
          reason: null,
        });
      });

      test("replacement capacity starts awake: a standby request still wanted is asked of it once it is deployed", async () => {
        await setStandby("standby");
        const replacing = await beginReplacement();
        expect(replacing?.status).toBe("replacing");
        expect(await standby()).toMatchObject({
          state: "entering",
          reason: expect.stringContaining("replacement capacity"),
        });

        const { lifecycle, calls, answer } = standbyService();
        await lifecycle.reconcileNext();
        expect(calls).toEqual([]);
        // Allocated, and not yet deployed on the replacement.
        await h.db
          .update(sidecarAllocation)
          .set({ status: "allocated", generation: 3 })
          .where(eq(sidecarAllocation.id, allocationId));
        await nextPass(lifecycle);
        expect(calls).toEqual([]);
        await seedRunPrincipalKey(h.db, tenantId, runId, "cd".repeat(32));
        await nextPass(lifecycle);
        expect(calls.map((sent) => sent.target)).toEqual([
          { allocationId, generation: 3 },
        ]);
        await answer(() => calls[0]?.answer.resolve({}));
        expect(await standby()).toMatchObject({
          state: "standby",
          reason: null,
        });
      });

      test("replacement capacity starts awake: a pending wake has nothing left to do", async () => {
        await setStandby("waking");
        expect((await beginReplacement())?.status).toBe("replacing");
        expect((await standby())?.state).toBe("awake");
      });

      test("replacement capacity starts awake: an automatic standby still confirming is cleared", async () => {
        await h.db
          .update(workflowRun)
          .set({ standbyState: "confirming", standbyStateAt: current })
          .where(eq(workflowRun.id, runId));
        expect((await beginReplacement())?.status).toBe("replacing");
        expect((await standby())?.state).toBe("awake");
        const [row] = await h.db
          .select({ standbyState: workflowRun.standbyState })
          .from(workflowRun)
          .where(eq(workflowRun.id, runId));
        expect(row?.standbyState).toBeNull();
      });

      test("cancellation ends a standby request, and a stopping or ended run refuses one", async () => {
        const lifecycle = service();
        await lifecycle.requestStandby(tenantId, runId);
        expect(
          await lifecycle.requestCancellation(tenantId, runId, "Stop"),
        ).toBe("pending");
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "The deployment is being cancelled",
        });
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe(
          "cancelling",
        );
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("cancelling");
        expect(await lifecycle.requestStandby("tnt_other", runId)).toBe(
          "not_found",
        );

        await h.db
          .update(workflowRun)
          .set({ status: "completed", standbyState: "standby" })
          .where(eq(workflowRun.id, runId));
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe(
          "terminal",
        );
        expect(await standby()).toBeNull();
      });

      test("a hello reporting a child in standby wakes one that no standby request stands for, and answers a pending one", async () => {
        const { lifecycle, calls, actions, answer } = standbyService();
        const report = { allocationId, generation: 1, inStandby: true };

        // The wake stands until the sidecar answers it.
        await lifecycle.noteDeploymentInStandby(report);
        expect(await standby()).toMatchObject({
          state: "waking",
          reason:
            "The sidecar reported the workflow child in standby, and no standby was asked for",
        });
        expect(actions()).toEqual(["wake"]);
        await answer(() =>
          calls[0]?.answer.reject(
            new WorkflowControlUnreachableError("The connection closed"),
          ),
        );
        await nextPass(lifecycle);
        expect(actions()).toEqual(["wake", "wake"]);
        await answer(() => calls[1]?.answer.resolve({}));
        expect((await standby())?.state).toBe("awake");

        await setStandby("entering");
        await lifecycle.noteDeploymentInStandby(report);
        expect(actions()).toEqual(["wake", "wake", "standby"]);
        await answer(() => calls[2]?.answer.resolve({}));
        expect((await standby())?.state).toBe("standby");

        await lifecycle.noteDeploymentInStandby(report);
        expect(actions()).toEqual(["wake", "wake", "standby"]);

        await setStandby("waking");
        await lifecycle.noteDeploymentInStandby(report);
        expect(actions()).toEqual(["wake", "wake", "standby", "wake"]);
      });

      // The cancellation's stop ends the child, standby or not.
      test("a hello reporting a child in standby does not wake a run being cancelled", async () => {
        const { lifecycle, actions } = standbyService();
        expect(
          await lifecycle.requestCancellation(tenantId, runId, "Stop"),
        ).toBe("pending");

        await lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: true,
        });
        expect(await standby()).toMatchObject({ state: "awake", reason: null });
        await nextPass(lifecycle);
        expect(actions()).toEqual([]);
      });

      // The database, with every transaction failing while `failing` is set.
      function failingTransactions() {
        const outage = { failing: true, attempts: 0 };
        const db = new Proxy(h.db, {
          get(target, prop) {
            const value: unknown = Reflect.get(target, prop, target);
            if (typeof value !== "function") return value;
            return (...args: unknown[]) => {
              if (prop === "transaction") {
                outage.attempts += 1;
                if (outage.failing)
                  return Promise.reject(new Error("the database is down"));
              }
              return Reflect.apply(value, target, args);
            };
          },
        });
        return { outage, db };
      }

      const wokenByMail = {
        allocationId,
        generation: 1,
        inStandby: false,
        reason: "Woken by mail",
      };

      test("a standby report the Hub could not record is recorded once the sweep retries it", async () => {
        const { outage, db } = failingTransactions();
        const lifecycle = service({ db });
        await setStandby("standby");

        await lifecycle.noteDeploymentInStandby(wokenByMail);
        expect((await standby())?.state).toBe("standby");

        outage.failing = false;
        await nextPass(lifecycle);
        expect((await standby())?.state).toBe("standby");
        current = new Date(current.getTime() + 4_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "Woken by mail",
        });
      });

      test("a report that arrives behind one the Hub could not record is recorded after it", async () => {
        const { outage, db } = failingTransactions();
        const { lifecycle, actions } = standbyService({ db });
        await setStandby("standby");

        await lifecycle.noteDeploymentInStandby(wokenByMail);
        outage.failing = false;
        // The child stopped again without a standby asked for, so applied in
        // order the Hub wakes it.
        const later = lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: true,
        });
        expect((await standby())?.state).toBe("standby");

        current = new Date(current.getTime() + 5_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await later;
        expect((await standby())?.state).toBe("waking");
        expect(actions()).toEqual(["wake"]);
      });

      test("a report the Hub cannot record for five minutes is given up, and later reports are recorded", async () => {
        const { outage, db } = failingTransactions();
        const lifecycle = service({ db });
        await setStandby("standby");

        await lifecycle.noteDeploymentInStandby(wokenByMail);
        for (let minute = 1; minute <= 6; minute++) {
          current = new Date(current.getTime() + 60_000);
          await lifecycle.reconcileNext();
        }
        const attempts = outage.attempts;
        current = new Date(current.getTime() + 60_000);
        await lifecycle.reconcileNext();
        expect(outage.attempts).toBe(attempts);

        outage.failing = false;
        await lifecycle.noteDeploymentInStandby({
          ...wokenByMail,
          reason: "Woken by signal",
        });
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "Woken by signal",
        });
      });

      test("a hello finding the child running ends a recorded standby and leaves a pending request standing", async () => {
        const lifecycle = service();
        const running = { allocationId, generation: 1, inStandby: false };

        for (const pending of ["entering", "waking"] as const) {
          await setStandby(pending);
          await lifecycle.noteDeploymentInStandby(running);
          expect((await standby())?.state).toBe(pending);
        }

        await setStandby("standby");
        await lifecycle.noteDeploymentInStandby({
          ...running,
          generation: 2,
        });
        expect((await standby())?.state).toBe("standby");
        await lifecycle.noteDeploymentInStandby(running);
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "The sidecar reported the workflow child running",
        });
      });

      test("a wake report held across a reconnect still names what woke the child", async () => {
        const lifecycle = service();
        await setStandby("standby");
        await lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: false,
        });
        await lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: false,
          reason: "Woken by timer",
        });
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "Woken by timer",
        });
      });

      test("an input's report ends a recorded standby, and leaves a pending request standing, a wake too", async () => {
        const lifecycle = service();
        const woken = {
          allocationId,
          generation: 1,
          inStandby: false,
          reason: "Woken by mail",
        };

        // The report can predate a pause the wake has to call off.
        for (const pending of ["entering", "pausing", "waking"] as const) {
          await setStandby(pending);
          await lifecycle.noteDeploymentInStandby(woken);
          expect((await standby())?.state).toBe(pending);
        }

        await setStandby("standby");
        await lifecycle.noteDeploymentInStandby(woken);
        expect(await standby()).toMatchObject({
          state: "awake",
          reason: "Woken by mail",
        });
      });

      test("standbyAfter defers before createdAt + standbyAfter, reschedules from quietForMs, and records standby once quiet", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: current,
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck } =
          standbyService();

        // Brand-new deployment: the sweep schedules the first check for
        // createdAt + 10s and sends nothing.
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions()).toEqual([]);

        // Still before 10s: sweep skips it.
        current = new Date(current.getTime() + 5_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(actions()).toEqual([]);

        // Past 10s: sweep asks whether it has been quiet for 10s, and the
        // status does not change for the question.
        const before = await standbyOn(lifecycle);
        current = new Date(current.getTime() + 5_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        expect(actions()).toEqual(["idle-check"]);
        expect(calls[0]?.minQuietMs).toBe(10_000);
        expect(await standbyOn(lifecycle)).toEqual(before);

        // Sidecar reports quiet for 4s: Hub schedules next check in 6s.
        await answer(() => {
          calls[0]?.answer.reject(
            new WorkflowControlNotIdleError("not idle", 4_000),
          );
        });
        expect(await standbyOn(lifecycle)).toEqual(before);

        current = new Date(current.getTime() + 5_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(actions()).toEqual(["idle-check"]);

        // At +6s after refusal: Hub asks again, and an idle answer has it put
        // the deployment in standby.
        current = new Date(current.getTime() + 1_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await passIdleCheck();
        expect(actions()).toEqual(["idle-check", "idle-check", "idle-standby"]);
        expect(calls[2]?.minQuietMs).toBe(10_000);
        expect((await standbyOn(lifecycle))?.state).toBe("entering");
        await answer(() => {
          calls[2]?.answered();
          calls[2]?.answer.resolve({ wakeAt: "2026-10-02T00:00:00.000Z" });
        });
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "standby",
          wakeAt: "2026-10-02T00:00:00.000Z",
          reason:
            "Every run of the deployment waited on input from outside long enough for the Hub to put it in standby",
        });

        // Once in standby, further passes do not check again.
        current = new Date(current.getTime() + 20_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(actions()).toHaveLength(3);
      });

      test("wake returns 204 while only an idle check is out, and returns 202 and wakes once an automatic standby is in flight or awaiting confirmation", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck, untilCalls } =
          standbyService();

        // Awake with no automatic standby pending: wake returns "settled" (204)
        // as a no-op without suppressing the due idle check, and the same
        // while the check is out, which stops nothing.
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("settled");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions()).toEqual(["idle-check"]);
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("settled");

        // Once the check found it idle and the standby is in flight, wake
        // returns "pending" (202) and immediately sends wake.
        await passIdleCheck();
        expect(actions()).toEqual(["idle-check", "idle-standby"]);
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        await untilCalls(3);
        expect(actions()).toEqual(["idle-check", "idle-standby", "wake"]);

        // Even if the in-flight idle standby resolves first, the row is
        // "waking", so it does not overwrite it.
        await answer(() => {
          calls[1]?.answered();
          calls[1]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("waking");
        await answer(() => {
          calls[2]?.answered();
          calls[2]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("awake");

        // After wake settles, idle wait starts over (+10s).
        current = new Date(current.getTime() + 9_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        current = new Date(current.getTime() + 1_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await passIdleCheck();
        expect(actions().slice(3)).toEqual(["idle-check", "idle-standby"]);

        // History pending keeps confirming persisted (reported as "entering"),
        // so wake returns 202 and sends "wake".
        await answer(() => {
          calls[4]?.answered();
          calls[4]?.answer.reject(
            new WorkflowControlHistoryPendingError("refs/heads/main"),
          );
        });
        expect((await standbyOn(lifecycle))?.state).toBe("entering");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions().slice(5)).toEqual(["wake"]);
        await answer(() => {
          calls[5]?.answered();
          calls[5]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("awake");

        // An initializing error (such as reportDeploymentRefTips failing after
        // the sidecar stopped the child) also keeps confirming persisted, so
        // status reports "entering" and wake returns 202 and wakes the child.
        current = new Date(current.getTime() + 10_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await passIdleCheck();
        await answer(() => {
          calls[7]?.answered();
          calls[7]?.answer.reject(new WorkflowControlInitializingError());
        });
        expect((await standbyOn(lifecycle))?.state).toBe("entering");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions().slice(6)).toEqual([
          "idle-check",
          "idle-standby",
          "wake",
        ]);
        await answer(() => {
          calls[8]?.answered();
          calls[8]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("awake");
      });

      test("a busy idle check leaves the status alone, and durable confirming state lets another Hub wake or observe entering and survives restart/reconnect", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
            standbyStateAt: new Date(current.getTime() - 20_000),
            standbyReason: "Woken by mail",
          })
          .where(eq(workflowRun.id, runId));
        const hubA = standbyService();
        const hubB = service();
        const settleLast = (settle: (call: StandbyCall) => void) =>
          hubA.answer(() => {
            const call = hubA.calls.at(-1);
            if (call === undefined) throw new Error("no command was sent");
            call.answered();
            settle(call);
          });

        // A busy (NotIdle) check records nothing, so no Hub ever shows it.
        const initial = await standbyOn(hubB);
        expect(await nextPass(hubA.lifecycle)).toBe(true);
        expect(hubA.actions()).toEqual(["idle-check"]);
        expect(await standbyOn(hubB)).toEqual(initial);
        await settleLast((call) => {
          call.answer.reject(
            new WorkflowControlNotIdleError("still working", 0),
          );
        });
        expect(await standbyOn(hubB)).toEqual(initial);

        // While the standby is in flight the status says why it enters
        // standby instead of the earlier reason; a standby the final check
        // refuses clears confirming and restores the status as it was.
        current = new Date(current.getTime() + 10_000);
        expect(await hubA.lifecycle.reconcileNext()).toBe(true);
        await hubA.passIdleCheck();
        expect(hubA.actions()).toEqual([
          "idle-check",
          "idle-check",
          "idle-standby",
        ]);
        expect(initial?.reason).toBe("Woken by mail");
        expect(await standbyOn(hubB)).toMatchObject({
          state: "entering",
          reason:
            "Every run of the deployment waited on input from outside long enough, so the Hub is putting it in standby",
        });
        await settleLast((call) => {
          call.answer.reject(new WorkflowControlNotIdleError("ran again", 0));
        });
        expect(await standbyOn(hubB)).toEqual(initial);

        // Hub A sends idle-standby (persisting confirming); Hub B sees entering
        // and its POST .../wake records waking (202). Hub A's late resolution
        // does not clobber waking, and Hub A's sweep carries out the wake.
        current = new Date(current.getTime() + 10_000);
        expect(await hubA.lifecycle.reconcileNext()).toBe(true);
        await hubA.passIdleCheck();
        expect(hubA.actions().slice(3)).toEqual(["idle-check", "idle-standby"]);
        expect((await standbyOn(hubB))?.state).toBe("entering");
        expect(await hubB.requestWake(tenantId, runId)).toBe("pending");

        await settleLast((call) => {
          call.answer.resolve({});
        });
        expect((await standbyOn(hubA.lifecycle))?.state).toBe("waking");
        expect(await nextPass(hubA.lifecycle)).toBe(true);
        expect(hubA.actions().slice(5)).toEqual(["wake"]);
        await settleLast((call) => {
          call.answer.resolve({});
        });
        expect((await standbyOn(hubA.lifecycle))?.state).toBe("awake");

        // When Hub A hits HistoryPending or Initializing (leaving confirming in
        // Postgres), Hub B sees entering and returns 202, and Hub A wakes on
        // the next pass without waiting for retry backoff.
        for (const error of [
          new WorkflowControlHistoryPendingError("refs/heads/main"),
          new WorkflowControlInitializingError(),
        ]) {
          current = new Date(current.getTime() + 10_000);
          expect(await hubA.lifecycle.reconcileNext()).toBe(true);
          await hubA.passIdleCheck();
          expect(hubA.actions().at(-1)).toBe("idle-standby");
          await settleLast((call) => {
            call.answer.reject(error);
          });
          expect((await standbyOn(hubB))?.state).toBe("entering");
          expect(await hubB.requestWake(tenantId, runId)).toBe("pending");
          expect(await nextPass(hubA.lifecycle)).toBe(true);
          expect(hubA.actions().at(-1)).toBe("wake");
          await settleLast((call) => {
            call.answer.resolve({});
          });
          expect((await standbyOn(hubA.lifecycle))?.state).toBe("awake");
        }

        // After a Hub restart while confirming is persisted (child stopped on
        // the sidecar), a reconnect hello reporting inStandby: true does not
        // wake it as unrequested; the new Hub retries standby-if-idle, with no
        // check first, and records standby.
        current = new Date(current.getTime() + 10_000);
        expect(await hubA.lifecycle.reconcileNext()).toBe(true);
        await hubA.passIdleCheck();
        await settleLast((call) => {
          call.answer.reject(
            new WorkflowControlHistoryPendingError("refs/heads/main"),
          );
        });

        const restartedHub = standbyService();
        await restartedHub.lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: true,
        });
        expect(restartedHub.actions()).toEqual(["idle-standby"]);
        expect((await standbyOn(restartedHub.lifecycle))?.state).toBe(
          "entering",
        );
        await restartedHub.answer(() => {
          restartedHub.calls[0]?.answered();
          restartedHub.calls[0]?.answer.resolve({});
        });
        expect((await standbyOn(restartedHub.lifecycle))?.state).toBe(
          "standby",
        );
      });

      test("a Hub that finds a row confirming says why in place of its earlier reason, and keeps that reason when the standby is refused", async () => {
        const confirmingAt = new Date(current.getTime() - 5_000);
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
            standbyState: "confirming",
            standbyStateAt: confirmingAt,
            standbyReason: "Woken by mail",
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer } = standbyService();

        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "entering",
          reason:
            "Every run of the deployment waited on input from outside long enough, so the Hub is putting it in standby",
        });
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions()).toEqual(["idle-standby"]);
        await answer(() => {
          calls[0]?.answered();
          calls[0]?.answer.reject(
            new WorkflowControlNotIdleError("ran again", 0),
          );
        });
        // This Hub never saw the status from before the standby, so
        // `changedAt` stays at the time the standby began.
        expect(await standbyOn(lifecycle)).toEqual({
          state: "awake",
          changedAt: confirmingAt.toISOString(),
          wakeAt: null,
          reason: "Woken by mail",
        });
      });

      test("unexpected idle standby refusals back off, expire after 16x standbyAfter, and stop after three until an explicit standby succeeds", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck } =
          standbyService();
        // The sidecar finds the deployment idle, then refuses the standby.
        const refuseStandby = async (reason: string) => {
          await passIdleCheck();
          await answer(() => {
            const standby = calls.at(-1);
            standby?.answered();
            standby?.answer.reject(new WorkflowControlRejectedError(reason));
          });
        };

        // Refusal 1, of the check itself -> backs off 20s (10s * 2^1), then
        // expires once more than 16 * standbyAfter (160s) passes with no
        // further refusals.
        expect(await nextPass(lifecycle)).toBe(true);
        await answer(() => {
          calls[0]?.answer.reject(
            new WorkflowControlRejectedError("transient hiccup"),
          );
        });
        current = new Date(current.getTime() + 19_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        current = new Date(current.getTime() + 160_000);
        expect(await lifecycle.reconcileNext()).toBe(true);

        // Fresh refusal 1 after expiry -> backs off 20s again (not 40s).
        await refuseStandby("disk full");
        expect((await standbyOn(lifecycle))?.state).toBe("awake");
        current = new Date(current.getTime() + 19_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        current = new Date(current.getTime() + 1_000);
        expect(await lifecycle.reconcileNext()).toBe(true);

        // Refusal 2 within the window -> backs off 40s (10s * 2^2)
        await refuseStandby("disk full");
        current = new Date(current.getTime() + 39_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        current = new Date(current.getTime() + 1_000);
        expect(await lifecycle.reconcileNext()).toBe(true);

        // Refusal 3 -> circuit-breaker stops automatic standby for this
        // generation
        await refuseStandby("disk full");
        current = new Date(current.getTime() + 600_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(actions()).toEqual([
          "idle-check",
          "idle-check",
          "idle-standby",
          "idle-check",
          "idle-standby",
          "idle-check",
          "idle-standby",
        ]);

        // An explicit standby that succeeds resets the circuit-breaker.
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe("pending");
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions().at(-1)).toBe("standby");
        await answer(() => {
          calls[7]?.answered();
          calls[7]?.answer.resolve({});
        });
        await lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: false,
          reason: "Woken by mail",
        });
        current = new Date(current.getTime() + 10_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await passIdleCheck();
        expect(actions().slice(8)).toEqual(["idle-check", "idle-standby"]);
        await answer(() => {
          calls[9]?.answered();
          calls[9]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("standby");
      });

      test("an idle check that gets no answer counts as a refusal, so a sidecar that drops the command stops being asked", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer } = standbyService();
        const timeOut = () =>
          answer(() => {
            calls
              .at(-1)
              ?.answer.reject(
                new WorkflowControlTimeoutError("Workflow control timed out"),
              );
          });

        // Backs off 20s, then 40s, as for refusals, and stops at the third.
        expect(await nextPass(lifecycle)).toBe(true);
        await timeOut();
        current = new Date(current.getTime() + 19_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        current = new Date(current.getTime() + 1_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await timeOut();
        current = new Date(current.getTime() + 40_000);
        expect(await lifecycle.reconcileNext()).toBe(true);
        await timeOut();
        current = new Date(current.getTime() + 600_000);
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(actions()).toEqual(["idle-check", "idle-check", "idle-check"]);
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "awake",
          reason: null,
        });
      });

      test("a stale idle-standby retry backoff on Hub A does not delay a wake recorded on Hub B", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const hubA = standbyService();
        const hubB = service();
        const historyPending = () =>
          hubA.answer(() => {
            const standby = hubA.calls.at(-1);
            standby?.answered();
            standby?.answer.reject(
              new WorkflowControlHistoryPendingError("refs/heads/main"),
            );
          });

        // Five answers without the history leave Hub A's automatic standby
        // backed off for 16s.
        expect(await nextPass(hubA.lifecycle)).toBe(true);
        await hubA.passIdleCheck();
        await historyPending();
        for (const stepMs of [1_000, 2_000, 4_000, 8_000]) {
          current = new Date(current.getTime() + stepMs);
          expect(await nextPass(hubA.lifecycle)).toBe(true);
          expect(hubA.actions().at(-1)).toBe("idle-standby");
          await historyPending();
        }

        expect(await hubB.requestWake(tenantId, runId)).toBe("pending");
        expect(await nextPass(hubA.lifecycle)).toBe(true);
        const wakeIdx = hubA.calls.length - 1;
        expect(hubA.actions()[wakeIdx]).toBe("wake");
        await hubA.answer(() => {
          hubA.calls[wakeIdx]?.answered();
          hubA.calls[wakeIdx]?.answer.resolve({});
        });
        expect((await standbyOn(hubA.lifecycle))?.state).toBe("awake");
      });

      test("an idle answer does not wait on a locked allocation row, and the Hub checks again after a wait that grows", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck } =
          standbyService();
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions()).toEqual(["idle-check"]);

        // Pack ingestion holds the allocation row like this while it moves
        // refs.
        const locked = Promise.withResolvers<undefined>();
        const releaseLock = Promise.withResolvers<undefined>();
        const lockHolder = h.db.transaction(async (tx) => {
          await tx
            .select({ id: sidecarAllocation.id })
            .from(sidecarAllocation)
            .where(eq(sidecarAllocation.id, allocationId))
            .for("update");
          locked.resolve(undefined);
          await releaseLock.promise;
        });
        await locked.promise;
        try {
          // The first skipped write waits 1s, the second 2s.
          await passIdleCheck();
          expect(actions()).toEqual(["idle-check"]);
          expect((await standbyOn(lifecycle))?.state).toBe("awake");
          expect(await nextPass(lifecycle)).toBe(true);
          await passIdleCheck();
          expect(actions()).toEqual(["idle-check", "idle-check"]);
          expect(await nextPass(lifecycle)).toBe(false);
          expect(actions()).toHaveLength(2);
        } finally {
          releaseLock.resolve(undefined);
          await lockHolder;
        }

        expect(await nextPass(lifecycle)).toBe(true);
        await passIdleCheck();
        expect(actions().slice(2)).toEqual(["idle-check", "idle-standby"]);
        await answer(() => {
          calls[3]?.answered();
          calls[3]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("standby");
      });

      test("an explicit standby during an automatic standby supersedes it", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck, untilCalls } =
          standbyService();
        expect(await nextPass(lifecycle)).toBe(true);
        await passIdleCheck();
        expect(actions()).toEqual(["idle-check", "idle-standby"]);
        expect(await lifecycle.requestStandby(tenantId, runId)).toBe("pending");
        await untilCalls(3);
        expect(actions()).toEqual(["idle-check", "idle-standby", "standby"]);
        await answer(() => {
          calls[1]?.answered();
          calls[1]?.answer.reject(new WorkflowControlNotIdleError("busy", 0));
        });
        expect((await standbyOn(lifecycle))?.state).toBe("entering");
        await answer(() => {
          calls[2]?.answered();
          calls[2]?.answer.resolve({});
        });
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "standby",
          reason: null,
        });
      });

      test("an automatic standby answered after a wake replaced it does not move the wait", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck, untilCalls } =
          standbyService();
        expect(await nextPass(lifecycle)).toBe(true);
        await passIdleCheck();
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        await untilCalls(3);
        expect(actions()).toEqual(["idle-check", "idle-standby", "wake"]);
        await answer(() => {
          calls[1]?.answered();
          calls[1]?.answer.resolve({});
        });

        // The refused wake is the last recorded change, so the wait counts
        // from it, not from the replaced standby's answer 5s earlier.
        current = new Date(current.getTime() + 5_000);
        await answer(() => {
          calls[2]?.answered();
          calls[2]?.answer.reject(
            new WorkflowControlRejectedError("cannot wake"),
          );
        });
        expect((await standbyOn(lifecycle))?.state).toBe("awake");
        current = new Date(current.getTime() + 5_000);
        await lifecycle.reconcileNext();
        expect(actions()).toHaveLength(3);
        current = new Date(current.getTime() + 5_000);
        await lifecycle.reconcileNext();
        expect(actions().slice(3)).toEqual(["idle-check"]);
      });

      test.each(["a wake request", "an input"] as const)(
        "a deployment woken by %s waits the full standbyAfter again",
        async (wokenBy) => {
          await h.db
            .update(workflowRun)
            .set({
              lifecyclePolicy: { standbyAfter: "10s" },
              createdAt: new Date(current.getTime() - 20_000),
            })
            .where(eq(workflowRun.id, runId));
          const { lifecycle, calls, actions, answer, passIdleCheck } =
            standbyService();
          expect(await nextPass(lifecycle)).toBe(true);
          await passIdleCheck();
          await answer(() => {
            calls[1]?.answered();
            calls[1]?.answer.resolve({});
          });
          expect((await standbyOn(lifecycle))?.state).toBe("standby");

          // Long after the wait that led to the standby ran out.
          current = new Date(current.getTime() + 60_000);
          if (wokenBy === "a wake request") {
            expect(await lifecycle.requestWake(tenantId, runId)).toBe(
              "pending",
            );
            expect(await nextPass(lifecycle)).toBe(true);
            expect(actions().at(-1)).toBe("wake");
            await answer(() => {
              calls[2]?.answered();
              calls[2]?.answer.resolve({});
            });
          } else {
            await lifecycle.noteDeploymentInStandby({
              allocationId,
              generation: 1,
              inStandby: false,
              reason: "Woken by mail",
            });
          }
          expect((await standbyOn(lifecycle))?.state).toBe("awake");
          const sent = actions().length;

          current = new Date(current.getTime() + 9_000);
          await lifecycle.reconcileNext();
          expect(actions()).toHaveLength(sent);
          current = new Date(current.getTime() + 1_000);
          await lifecycle.reconcileNext();
          expect(actions().slice(sent)).toEqual(["idle-check"]);
        },
      );

      test("a cancellation during an automatic standby is not overwritten by its answer", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck } =
          standbyService();
        expect(await nextPass(lifecycle)).toBe(true);
        await passIdleCheck();
        expect(actions()).toEqual(["idle-check", "idle-standby"]);
        expect(
          await lifecycle.requestCancellation(tenantId, runId, "stop it"),
        ).toBe("pending");
        await answer(() => {
          calls[1]?.answered();
          calls[1]?.answer.resolve({});
        });
        const [row] = await h.db
          .select({ s: workflowRun.standbyState })
          .from(workflowRun)
          .where(eq(workflowRun.id, runId));
        expect(row?.s).toBeNull();
      });

      test("a timed-out automatic standby stays confirming, says why, and is sent again without a new check", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck } =
          standbyService();
        expect(await nextPass(lifecycle)).toBe(true);
        await passIdleCheck();
        await answer(() => {
          calls[1]?.answer.reject(
            new WorkflowControlTimeoutError("Workflow control timed out"),
          );
        });
        expect(await standbyOn(lifecycle)).toMatchObject({
          state: "entering",
          reason:
            "The Hub could not put the deployment in standby for the policy's standbyAfter yet and keeps asking: Workflow control timed out",
        });
        expect(await lifecycle.reconcileNext()).toBe(false);
        expect(await nextPass(lifecycle)).toBe(true);
        expect(actions()).toEqual([
          "idle-check",
          "idle-standby",
          "idle-standby",
        ]);
        await answer(() => {
          calls[2]?.answered();
          calls[2]?.answer.resolve({});
        });
        expect((await standbyOn(lifecycle))?.state).toBe("standby");
      });

      test("a disconnect during an automatic standby keeps it confirming, and a wake goes out once the sidecar is back", async () => {
        await h.db
          .update(workflowRun)
          .set({
            lifecyclePolicy: { standbyAfter: "10s" },
            createdAt: new Date(current.getTime() - 20_000),
          })
          .where(eq(workflowRun.id, runId));
        const { lifecycle, calls, actions, answer, passIdleCheck, binding } =
          standbyService();
        expect(await nextPass(lifecycle)).toBe(true);
        await passIdleCheck();
        binding.held = false;
        await answer(() => {
          calls[1]?.answer.reject(
            new WorkflowControlUnreachableError("connection closed"),
          );
        });
        for (let i = 0; i < 5; i++) {
          current = new Date(current.getTime() + 30_000);
          await lifecycle.reconcileNext();
        }
        expect(actions()).toEqual(["idle-check", "idle-standby"]);
        expect((await standbyOn(lifecycle))?.state).toBe("entering");
        expect(await lifecycle.requestWake(tenantId, runId)).toBe("pending");
        binding.held = true;
        await lifecycle.noteDeploymentInStandby({
          allocationId,
          generation: 1,
          inStandby: true,
        });
        expect(actions().at(-1)).toBe("wake");
      });
    });
  },
);
