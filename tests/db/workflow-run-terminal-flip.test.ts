import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import git from "isomorphic-git";
import { eq, inArray, sql } from "drizzle-orm";

import { generateKeyPair } from "@intx/crypto";
import { configureSync, getConfig } from "@intx/log";
import { signalName } from "@intx/types";
import { deriveDeliveryKey } from "@intx/types/message-id";
import type { KeyPair } from "@intx/types/key-pair";
import type { DB } from "@intx/db";
import {
  createSidecarAllocationStore,
  createWorkflowPendingProjectionStore,
  createWorkflowRunDispatchStore,
  createWorkflowRunStore,
  WORKFLOW_HISTORY_WAIT_MS,
} from "@intx/db";
import {
  approval,
  principal,
  sidecar,
  sidecarAllocation,
  signalCorrelation,
  workflowPendingProjection,
  workflowRun,
  runToken,
} from "@intx/db/schema";
import {
  createWorkflowHistoryReceiveTracker,
  createAgentRepoStore,
  createHubSessionLookups,
  createWorkflowLifecycleService,
  createWorkflowDispatchProjection,
  createWorkflowRunReader,
  enqueueInbox,
  dequeueToProcessing,
  markConsumed,
  readConsumedWorkflowDispatches,
  settleQueuedMailFromGit,
  WORKFLOW_RUN_ADDRESSES_PREFIX,
  WORKFLOW_RUN_CLAIM_CHECK_REF,
  WORKFLOW_RUN_INBOX_DIR,
  type AgentRepoStore,
  type RepoStore,
} from "@intx/hub-sessions";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedPendingApproval,
  seedPrincipal,
  seedTenants,
  seedWorkflowRun,
  seedRunToken,
} from "@intx/test-harness/seed";

import { applyWorkflowRunPack } from "../hub-agent/lib/deploy-flow-env";
import {
  NO_STANDBY_ROUTER,
  NO_DISPATCH_RECOVERY,
} from "./sidecar-test-helpers";
import {
  buildWorkflowRunLine,
  dbWithFailingCommit,
  type WorkflowRunPackRun,
} from "./workflow-run-pack-test-helpers";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const TENANT = "tnt";
const ASSET = "ast";
const DEPLOYMENT = "dep";
const DEPLOYMENT_ADDRESS = "run_dep@tnt.example";
const DEPLOYMENT_REPO_ID = workflowRunRepoIdForAddress(DEPLOYMENT_ADDRESS).id;
// A second deployment on the same tenant, so a run anchored elsewhere can be
// offered to this deployment's pack-receive seam.
const FOREIGN_DEPLOYMENT = "dep-foreign";
const FOREIGN_DEPLOYMENT_ADDRESS = "run_dep_foreign@tnt.example";
const WFR_REF = "refs/heads/main";
const MANIFEST_DIGEST = "1".repeat(64);

// Route the package logger's error-level records into `sink` until the
// returned restore is called, so a test can assert the terminal seam surfaces
// a missing anchor loudly rather than swallowing it.
function installErrorCapture(sink: string[]): () => void {
  const savedConfig = getConfig();
  configureSync({
    reset: true,
    sinks: {
      capture: (record) => {
        if (record.level !== "error") return;
        const message = Array.isArray(record.message)
          ? record.message
              .map((part) =>
                typeof part === "string" ? part : JSON.stringify(part),
              )
              .join("")
          : String(record.message);
        sink.push(message);
      },
    },
    loggers: [{ category: [], lowestLevel: "error", sinks: ["capture"] }],
  });
  return () => {
    // A null capture means this file loaded without `@intx/log` having
    // installed its default sink, which cannot happen -- importing the
    // package runs the install. Resetting here instead would leave the
    // worker with no logging configuration at all, and the install
    // cannot re-fire to repair it.
    if (!savedConfig) {
      throw new Error(
        "no logging configuration was captured before this suite replaced it",
      );
    }
    configureSync({ reset: true, ...savedConfig });
  };
}

describe.skipIf(!harnessDbEnvAvailable())(
  "workflow-run terminal flip on pack receive (real DB)",
  () => {
    let h: TestDb;
    let signingKey: KeyPair;
    const tempDirs: string[] = [];

    beforeAll(async () => {
      h = await createTestDb();
      signingKey = await generateKeyPair();
    });

    afterAll(async () => {
      await h.close();
    });

    beforeEach(async () => {
      await h.reset();
      await seedTenants(h.db, [{ id: TENANT }]);
      await seedAsset(h.db, {
        id: ASSET,
        tenantId: TENANT,
        kind: "workflow",
        name: ASSET,
      });
      await seedWorkflowRun(h.db, {
        id: DEPLOYMENT,
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        address: DEPLOYMENT_ADDRESS,
      });
      await h.db.insert(sidecarAllocation).values({
        id: "allocation-terminal-flip",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        provisionerId: "test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test:v1",
        adapterManifestDigest: MANIFEST_DIGEST,
        maxDisconnectedMs: 900_000,
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
      });
    });

    afterEach(async () => {
      for (const d of tempDirs.splice(0)) {
        await fs.promises
          .rm(d, { recursive: true, force: true })
          .catch((_e) => {
            /* best effort cleanup */
          });
      }
    });

    async function makeTempDir(prefix: string): Promise<string> {
      const d = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
      tempDirs.push(d);
      return d;
    }

    // Build a workflow-run pack whose one root commit adds each run's event
    // log.
    async function buildPack(
      runs: WorkflowRunPackRun[],
    ): Promise<{ pack: Uint8Array; tip: string }> {
      const line = await buildWorkflowRunLine(
        await makeTempDir("wfr-terminal-src-"),
        WFR_REF,
        [runs],
      );
      const tip = line.commits[0];
      if (tip === undefined) throw new Error("buildWorkflowRunLine");
      return { pack: await line.packAt(tip), tip };
    }

    // Receive a pack through the real lookups seam wired to `db` (the real
    // handle unless a test injects a wrapper), returning the pack verdict.
    async function receiveWith(
      db: DB["db"],
      pack: Uint8Array,
      tip: string,
      repoStore?: ReturnType<typeof createAgentRepoStore>,
      ref = WFR_REF,
    ): Promise<{ accepted: true } | { accepted: false; reason: string }> {
      repoStore ??= createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("wfr-terminal-data-"),
        signingKey,
      });
      await repoStore.repoStore.initRepo({
        kind: "workflow-run",
        id: DEPLOYMENT_REPO_ID,
      });
      const lookups = createHubSessionLookups({
        db,
        agentRepoStore: repoStore,
        historyReceives: createWorkflowHistoryReceiveTracker(),
      });
      const repoId = { kind: "workflow-run", id: DEPLOYMENT_REPO_ID } as const;
      return lookups.receiveWorkflowRunPack(
        repoId,
        pack,
        ref,
        tip,
        await repoStore.repoStore.resolveRef({ kind: "hub" }, repoId, ref),
        {
          kind: "allocated",
          agentAddress: DEPLOYMENT_ADDRESS,
          allocationId: "allocation-terminal-flip",
          anchorRunId: DEPLOYMENT,
          generation: 1,
        },
      );
    }

    async function buildAndReceive(
      runId: string,
      terminalType: string,
    ): Promise<void> {
      const { pack, tip } = await buildPack([{ runId, terminalType }]);
      const repoStore = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("wfr-terminal-data-"),
        signingKey,
      });
      const verdict = await receiveWith(h.db, pack, tip, repoStore);
      expect(verdict).toEqual({ accepted: true });
      // `initRepo` leaves the ref unborn, so a ref at the pushed tip shows
      // that one receive created it.
      expect(
        await repoStore.repoStore.resolveRef(
          { kind: "hub" },
          { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
          WFR_REF,
        ),
      ).toBe(tip);
    }

    function namedDispatchId(ids: Map<string, string>, name: string) {
      const id = ids.get(name);
      if (id === undefined) throw new Error(`missing dispatch ${name}`);
      return id;
    }

    // Record a consumed rejection of the mail with `messageId`. A null sender
    // records a legacy entry, which a sidecar that predates the delivery key
    // filed under the bare Message-ID.
    async function recordMailRejection(
      store: RepoStore,
      messageId: string,
      authenticatedSender: string | null,
    ) {
      const repoId = { kind: "workflow-run", id: DEPLOYMENT_REPO_ID } as const;
      const writer = { kind: "supervisor", anchorRunId: DEPLOYMENT_REPO_ID };
      const now = Date.now();
      if (authenticatedSender === null) {
        // `enqueueInbox` writes only the sender-scoped form.
        const addressPrefix = `${WORKFLOW_RUN_ADDRESSES_PREFIX}/${encodeURIComponent(DEPLOYMENT_ADDRESS)}/`;
        await store.writeTreeDelta(writer, repoId, "refs/heads/events", {
          changedPathPrefixes: new Set([addressPrefix]),
          message: `enqueue legacy inbox ${messageId}`,
          computeDelta: () =>
            Promise.resolve({
              puts: {
                [`${addressPrefix}${WORKFLOW_RUN_INBOX_DIR}/${String(now)}-${messageId}.json`]:
                  JSON.stringify({
                    messageId,
                    receivedAt: now,
                    address: DEPLOYMENT_ADDRESS,
                  }),
              },
              deletes: [],
            }),
        });
      } else {
        await enqueueInbox(store, writer, repoId, {
          address: DEPLOYMENT_ADDRESS,
          messageId,
          authenticatedSender,
          receivedAt: now,
        });
      }
      await dequeueToProcessing(store, writer, repoId, DEPLOYMENT_ADDRESS);
      await markConsumed(store, writer, repoId, {
        address: DEPLOYMENT_ADDRESS,
        identity:
          authenticatedSender === null
            ? messageId
            : await deriveDeliveryKey(authenticatedSender, messageId),
        runId: DEPLOYMENT,
        consumedAt: now,
        rejection: { code: "malformed_mail", message: "Missing MIME bytes" },
      });
    }

    test("flips the run to its terminal status and deactivates its principal", async () => {
      await seedPrincipal(h.db, {
        id: "prn-run",
        tenantId: TENANT,
        kind: "workflow",
        refId: "run-ext",
        status: "active",
      });
      await seedWorkflowRun(h.db, {
        id: "run-ext",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        principalId: "prn-run",
      });
      await seedRunToken(h.db, { id: "rtk_run_ext", principalId: "prn-run" });

      await buildAndReceive("run-ext", "RunCompleted");

      const [run] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-ext"));
      expect(run?.status).toBe("completed");
      expect(run?.endedAt).not.toBeNull();

      const [prn] = await h.db
        .select()
        .from(principal)
        .where(eq(principal.id, "prn-run"));
      expect(prn?.status).toBe("deactivated");
      expect(await h.db.select().from(runToken)).toEqual([]);
      expect(await h.db.select().from(workflowPendingProjection)).toEqual([]);
    });

    test("a run that ends while it waits on an approval expires the approval", async () => {
      for (const runId of ["run-parked", "run-live"]) {
        await seedWorkflowRun(h.db, {
          id: runId,
          anchorRunId: DEPLOYMENT,
          tenantId: TENANT,
        });
        await seedPendingApproval(h.db, {
          correlationId: `c-${runId}`,
          tenantId: TENANT,
          anchorRunId: DEPLOYMENT,
          runId,
        });
      }

      await buildAndReceive("run-parked", "RunCancelled");

      const approvals = await h.db
        .select({ runId: approval.runId, status: approval.status })
        .from(approval);
      expect(
        Object.fromEntries(approvals.map((row) => [row.runId, row.status])),
      ).toEqual({ "run-parked": "expired", "run-live": "pending" });
    });

    test("the anchor's end expires the approvals of the runs it leaves live", async () => {
      // A crash-looping deployment ends its anchor run and leaves a parked
      // child run as it was. No later pack ends that run, and a decision for
      // it is refused once the anchor is not live.
      await seedWorkflowRun(h.db, {
        id: "run-child",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
      });
      await seedPendingApproval(h.db, {
        correlationId: "c-child",
        tenantId: TENANT,
        anchorRunId: DEPLOYMENT,
        runId: "run-child",
      });

      await buildAndReceive(DEPLOYMENT, "RunFailed");

      const approvals = await h.db
        .select({ runId: approval.runId, status: approval.status })
        .from(approval);
      expect(approvals).toEqual([{ runId: "run-child", status: "expired" }]);
      const [correlation] = await h.db
        .select({ resolvedAt: signalCorrelation.resolvedAt })
        .from(signalCorrelation);
      expect(correlation?.resolvedAt).not.toBeNull();
    });

    test("delayed terminal delivery uses the same retention deadline as projection recovery", async () => {
      const createdAt = new Date("2026-01-01T11:00:00.000Z");
      const terminalAt = "2026-01-01T12:00:00.000Z";
      const observedAt = new Date("2026-01-01T12:10:00.000Z");
      const releaseAt = "2026-01-01T12:15:00.000Z";
      await h.db
        .update(workflowRun)
        .set({
          createdAt,
          lifecyclePolicy: { capacityRetention: { failed: "15m" } },
        })
        .where(eq(workflowRun.id, DEPLOYMENT));
      const { pack, tip } = await buildPack([
        { runId: DEPLOYMENT, terminalType: "RunFailed", terminalAt },
      ]);
      expect(await receiveWith(h.db, pack, tip)).toEqual({ accepted: true });
      const projected = await h.db.query.workflowRun.findFirst({
        where: eq(workflowRun.id, DEPLOYMENT),
      });
      expect(projected?.endedAt?.toISOString()).toBe(terminalAt);

      let current = observedAt;
      const lifecycle = createWorkflowLifecycleService({
        standbyRouter: NO_STANDBY_ROUTER,
        retentionRouter: {
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          getRetentionCandidates: () => [],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "kept",
          retainAllocation: async () => "kept",
          stopTerminalAllocation: async () => undefined,
        },
        db: h.db,
        historyReceives: createWorkflowHistoryReceiveTracker(),
        dispatchProjection: NO_DISPATCH_RECOVERY,
        now: () => current,
        runReader: {
          listRunIds: async () => [DEPLOYMENT],
          readRunEvents: async () => [
            {
              seq: 1,
              type: "RunFailed",
              body: { at: terminalAt },
            },
          ],
          readLatestRunEvents: async () => ({
            tip: "test-tip",
            events: new Map([
              [
                DEPLOYMENT,
                { seq: 1, type: "RunFailed", body: { at: terminalAt } },
              ],
            ]),
          }),
          resolveRefTip: async () => "test-tip",
          hasRepository: async () => true,
        },
      });
      await lifecycle.reconcileNext();
      expect(
        (await lifecycle.getStatus(TENANT, DEPLOYMENT))?.capacityReleaseAt,
      ).toBe(releaseAt);

      // Recreate an accepted pack whose database projection failed.
      current = new Date(current.getTime() + 1_000);
      await h.db
        .update(workflowRun)
        .set({ status: "running", endedAt: null, capacityReleaseAt: null })
        .where(eq(workflowRun.id, DEPLOYMENT));
      await h.db.insert(workflowPendingProjection).values({
        id: "wpp_failed_projection",
        anchorRunId: DEPLOYMENT,
        createdAt: new Date(current.getTime() - 60_000),
      });
      await lifecycle.reconcileNext();
      const recovered = await h.db.query.workflowRun.findFirst({
        where: eq(workflowRun.id, DEPLOYMENT),
      });
      expect(recovered?.endedAt).toEqual(projected?.endedAt);
      expect(
        (await lifecycle.getStatus(TENANT, DEPLOYMENT))?.capacityReleaseAt,
      ).toBe(releaseAt);

      current = new Date("2026-01-01T12:14:00.000Z");
      await lifecycle.reconcileNext();
      expect(
        (await lifecycle.getStatus(TENANT, DEPLOYMENT))?.capacityReleaseAt,
      ).toBe(releaseAt);
      // The deployment's terminal control closes the history the end
      // started to drain, and capacity is released at its deadline.
      await h.db
        .update(sidecarAllocation)
        .set({ historyClosedGeneration: sql`${sidecarAllocation.generation}` })
        .where(eq(sidecarAllocation.anchorRunId, DEPLOYMENT));
      current = new Date(releaseAt);
      await lifecycle.reconcileNext();
      expect(
        (await lifecycle.getStatus(TENANT, DEPLOYMENT))?.allocation?.status,
      ).toBe("releasing");
    });

    test("maps RunFailed and RunCancelled to their statuses", async () => {
      await seedWorkflowRun(h.db, {
        id: "run-failed",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
      });
      await buildAndReceive("run-failed", "RunFailed");
      const [failed] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-failed"));
      expect(failed?.status).toBe("failed");

      await seedWorkflowRun(h.db, {
        id: "run-cancelled",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
      });
      await buildAndReceive("run-cancelled", "RunCancelled");
      const [cancelled] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-cancelled"));
      expect(cancelled?.status).toBe("cancelled");
    });

    test("flips a deployed run to failed from a lone seq-1 RunFailed tombstone", async () => {
      // The crash-loop guard's supervisor-authored RunFailed is the sole event
      // on the deployment's anchor run: seq 1, no preceding RunStarted, on a run
      // still in its pre-trigger `deployed` window. This drives that exact
      // artifact through the full pack-receive path -- not validatePush in
      // isolation -- and asserts the run's status flips to `failed`.
      await seedWorkflowRun(h.db, {
        id: "run-crashloop",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        status: "deployed",
      });

      const { pack, tip } = await buildPack([
        {
          runId: "run-crashloop",
          terminalType: "RunFailed",
          terminalOnlyAtSeq1: true,
        },
      ]);
      const verdict = await receiveWith(h.db, pack, tip);
      expect(verdict).toEqual({ accepted: true });

      const [row] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-crashloop"));
      expect(row?.status).toBe("failed");
      expect(row?.endedAt).not.toBeNull();
    });

    test("deactivates only the run's own principal, not a bystander", async () => {
      // The run's own principal, plus an unrelated bystander principal on the
      // same tenant. The flip must deactivate only the run's own principal
      // (matched by its run reference), leaving the bystander active. (The
      // bystander cannot share the run's refId: the principal table's
      // (tenantId, kind, refId) uniqueness forbids two workflow principals with
      // the same refId, so scoping is proven through the id match.)
      await seedPrincipal(h.db, {
        id: "prn-owner",
        tenantId: TENANT,
        kind: "workflow",
        refId: "run-scoped",
        status: "active",
      });
      await seedPrincipal(h.db, {
        id: "prn-other",
        tenantId: TENANT,
        kind: "workflow",
        refId: "run-unrelated",
        status: "active",
      });
      await seedWorkflowRun(h.db, {
        id: "run-scoped",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        principalId: "prn-owner",
      });

      await buildAndReceive("run-scoped", "RunCompleted");

      const [owner] = await h.db
        .select()
        .from(principal)
        .where(eq(principal.id, "prn-owner"));
      const [other] = await h.db
        .select()
        .from(principal)
        .where(eq(principal.id, "prn-other"));
      expect(owner?.status).toBe("deactivated");
      expect(other?.status).toBe("active");
    });

    test("deactivates a run principal that its run has not linked yet", async () => {
      // The principal deploy creates for a run answers for it before the run's
      // first trigger links it, so a run that ends unlinked loses it too.
      await seedPrincipal(h.db, {
        id: "prn-unlinked",
        tenantId: TENANT,
        kind: "workflow",
        refId: "run-unlinked",
        status: "active",
      });
      await seedWorkflowRun(h.db, {
        id: "run-unlinked",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        principalId: null,
        status: "deployed",
      });

      await buildAndReceive("run-unlinked", "RunFailed");

      const [run] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-unlinked"));
      expect(run?.status).toBe("failed");
      const [own] = await h.db
        .select()
        .from(principal)
        .where(eq(principal.id, "prn-unlinked"));
      expect(own?.status).toBe("deactivated");
    });

    test("an internal run with no principal is flipped and touches no principal", async () => {
      // An unrelated active workflow principal on the tenant, so a mis-scoped
      // deactivation would visibly hit it. The internal run has no principal
      // of its own, so nothing must be deactivated.
      await seedPrincipal(h.db, {
        id: "prn-bystander",
        tenantId: TENANT,
        kind: "workflow",
        refId: "run-bystander",
        status: "active",
      });
      await seedWorkflowRun(h.db, {
        id: "run-internal",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        principalId: null,
      });

      await buildAndReceive("run-internal", "RunCompleted");

      const [run] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-internal"));
      expect(run?.status).toBe("completed");
      expect(run?.endedAt).not.toBeNull();

      const [bystander] = await h.db
        .select()
        .from(principal)
        .where(eq(principal.id, "prn-bystander"));
      expect(bystander?.status).toBe("active");
    });

    test("settles a retained signal from its internal run event log", async () => {
      const dispatchStore = createWorkflowRunDispatchStore(h.db);
      const { dispatch: internalSignal } = await dispatchStore.enqueueSignal({
        anchorRunId: DEPLOYMENT,
        signal: {
          agentAddress: DEPLOYMENT_ADDRESS,
          runId: "run-internal-signal",
          signalName: "approval:resolved",
          signalId: "signal-internal",
          payload: { approved: true },
        },
      });

      const { pack, tip } = await buildPack([
        { runId: "run-internal-signal", signalId: "signal-internal" },
      ]);
      const verdict = await receiveWith(h.db, pack, tip);

      expect(verdict).toEqual({ accepted: true });
      expect((await dispatchStore.findById(internalSignal.id))?.status).toBe(
        "settled",
      );
    });

    test("preserves child acceptance across failed terminal projection and a stale pin", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const { dispatch: childSignal } = await dispatches.enqueueSignal({
        anchorRunId: DEPLOYMENT,
        signal: {
          agentAddress: DEPLOYMENT_ADDRESS,
          runId: "run-child",
          signalName: "continue",
          signalId: "child-after-anchor",
          payload: null,
        },
      });
      const before = await buildPack([
        { runId: DEPLOYMENT, terminalType: "RunCompleted" },
        { runId: "run-child" },
      ]);
      const after = await buildPack([
        { runId: DEPLOYMENT, terminalType: "RunCompleted" },
        { runId: "run-child", signalId: "child-after-anchor" },
      ]);
      const beforeStore = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-anchor-terminal-before-"),
        signingKey,
      });
      const afterStore = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-anchor-terminal-after-"),
        signingKey,
      });
      for (const [store, { pack, tip }] of [
        [beforeStore, before],
        [afterStore, after],
      ] as const) {
        await store.repoStore.initRepo({
          kind: "workflow-run",
          id: DEPLOYMENT_REPO_ID,
        });
        await applyWorkflowRunPack(
          store,
          { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
          pack,
          WFR_REF,
          tip,
        );
      }

      let currentStore = beforeStore;
      let switchOnRecheck = false;
      let mainReads = 0;
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        repoStore: {
          openCommittedReads: (...args) => {
            if (switchOnRecheck && args[2] === WFR_REF && ++mainReads === 2)
              currentStore = afterStore;
            return currentStore.repoStore.openCommittedReads(...args);
          },
        },
      });
      await projection.project(DEPLOYMENT);
      expect((await dispatches.findById(childSignal.id))?.status).toBe(
        "pending",
      );

      await h.db
        .update(workflowRun)
        .set({ status: "completed" })
        .where(eq(workflowRun.id, DEPLOYMENT));
      switchOnRecheck = true;
      mainReads = 0;
      await projection.project(DEPLOYMENT);
      expect((await dispatches.findById(childSignal.id))?.status).toBe(
        "pending",
      );

      switchOnRecheck = false;
      await projection.project(DEPLOYMENT);
      expect((await dispatches.findById(childSignal.id))?.status).toBe(
        "settled",
      );
    });

    test("fails a signal when its child run is terminal", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const { dispatch: terminalChildSignal } = await dispatches.enqueueSignal({
        anchorRunId: DEPLOYMENT,
        signal: {
          agentAddress: DEPLOYMENT_ADDRESS,
          runId: "run-terminal-child",
          signalName: "continue",
          signalId: "terminal-child-signal",
          payload: null,
        },
      });
      const { pack, tip } = await buildPack([
        { runId: DEPLOYMENT },
        { runId: "run-terminal-child", terminalType: "RunCompleted" },
      ]);
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-terminal-child-"),
        signingKey,
      });
      await store.repoStore.initRepo({
        kind: "workflow-run",
        id: DEPLOYMENT_REPO_ID,
      });
      await applyWorkflowRunPack(
        store,
        { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
        pack,
        WFR_REF,
        tip,
      );

      await createWorkflowDispatchProjection({
        db: h.db,
        repoStore: store.repoStore,
      }).project(DEPLOYMENT);
      expect(await dispatches.findById(terminalChildSignal.id)).toMatchObject({
        status: "failed",
        failureCode: "workflow_run_terminal",
      });
    });

    test("mail on a terminal run keeps a rejection recorded before history is final", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const { dispatch: lateRejected } = await dispatches.enqueue({
        anchorRunId: DEPLOYMENT,
        messageId: "late-rejected-mail",
        senderAddress: "sender@example.test",
        rawMessage: new Uint8Array([1]),
        stepGrants: [],
      });
      const { pack, tip } = await buildPack([
        { runId: DEPLOYMENT, terminalType: "RunCompleted" },
      ]);
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-late-rejection-"),
        signingKey,
      });
      const repoId = { kind: "workflow-run", id: DEPLOYMENT_REPO_ID } as const;
      await store.repoStore.initRepo(repoId);
      await applyWorkflowRunPack(store, repoId, pack, WFR_REF, tip);
      // The terminal status flip has not landed, so the worker can still push
      // the events ref that records how it handled the mail.
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        repoStore: store.repoStore,
      });
      await projection.project(DEPLOYMENT);
      expect((await dispatches.findById(lateRejected.id))?.status).toBe(
        "pending",
      );

      await recordMailRejection(
        store.repoStore,
        "late-rejected-mail",
        "sender@example.test",
      );
      await projection.project(DEPLOYMENT);
      expect(await dispatches.findById(lateRejected.id)).toMatchObject({
        status: "failed",
        failureCode: "malformed_mail",
        failureMessage: "Missing MIME bytes",
      });
    });

    test.each(["pending", "abandoned"] as const)(
      "recovers rejected mail without a workflow event ref (%s)",
      async (status) => {
        const dispatches = createWorkflowRunDispatchStore(h.db);
        const { dispatch: rejected } = await dispatches.enqueue({
          anchorRunId: DEPLOYMENT,
          messageId: "rejected-mail",
          senderAddress: "sender@example.test",
          rawMessage: new Uint8Array([1]),
          stepGrants: [],
        });
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-rejection-recovery-"),
          signingKey,
        });
        await recordMailRejection(
          store.repoStore,
          "rejected-mail",
          "sender@example.test",
        );
        // The claim-check history is independent of the workflow event ref.
        await git.deleteRef({
          fs,
          dir: store.repoStore.getRepoDir({
            kind: "workflow-run",
            id: DEPLOYMENT_REPO_ID,
          }),
          ref: WFR_REF,
        });
        if (status === "abandoned") {
          await h.db.update(workflowRun).set({ status: "cancelled" });
          await h.db.update(sidecarAllocation).set({ status: "released" });
          await dispatches.abandonUnsettled(
            DEPLOYMENT,
            "workflow_cancelled",
            "Stopped before projection recovered",
          );
        }
        expect(
          await store.repoStore.openCommittedReads(
            { kind: "hub" },
            { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
            WFR_REF,
          ),
        ).toBeNull();
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
        });
        await projection.project(DEPLOYMENT);
        expect(await dispatches.findById(rejected.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
          failureMessage: "Missing MIME bytes",
        });
      },
    );

    test.each(["without", "with"] as const)(
      "scans an abandoned delivery once after final history %s pushed events",
      async (history) => {
        const dispatches = createWorkflowRunDispatchStore(h.db);
        const { dispatch: lost } = await dispatches.enqueue({
          anchorRunId: DEPLOYMENT,
          messageId: "lost-mail",
          senderAddress: "sender@example.test",
          rawMessage: new Uint8Array([1]),
          stepGrants: [],
        });
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-final-scan-"),
          signingKey,
        });
        if (history === "with") {
          const { pack, tip } = await buildPack([{ runId: DEPLOYMENT }]);
          const repoId = {
            kind: "workflow-run",
            id: DEPLOYMENT_REPO_ID,
          } as const;
          await store.repoStore.initRepo(repoId);
          await applyWorkflowRunPack(store, repoId, pack, WFR_REF, tip);
        }
        await h.db.update(workflowRun).set({ status: "cancelled" });
        await h.db.update(sidecarAllocation).set({ status: "released" });
        await dispatches.abandonUnsettled(
          DEPLOYMENT,
          "workflow_cancelled",
          "Stopped before the delivery was consumed",
        );
        await h.db.insert(workflowPendingProjection).values({
          id: "unreconciled-receive",
          anchorRunId: DEPLOYMENT,
        });
        let reads = 0;
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            openCommittedReads: (...args) => {
              reads += 1;
              return store.repoStore.openCommittedReads(...args);
            },
          },
        });

        await projection.reconcileNext();
        expect(
          (await dispatches.findById(lost.id))?.nextAttemptAt,
        ).not.toBeNull();

        await h.db.delete(workflowPendingProjection);
        await projection.reconcileNext();
        expect(await dispatches.findById(lost.id)).toMatchObject({
          status: "abandoned",
          failureCode: "workflow_cancelled",
          nextAttemptAt: null,
        });

        reads = 0;
        await projection.reconcileNext();
        expect(reads).toBe(0);
      },
    );

    test.each(["completed", "running"] as const)(
      "recovers delivery outcomes after release when the database run is %s",
      async (status) => {
        const dispatches = createWorkflowRunDispatchStore(h.db);
        const ids = new Map<string, string>();
        for (const messageId of [
          "accepted-mail",
          "resumed-mail",
          "unconsumed-mail",
          "rejected-mail",
        ]) {
          const { dispatch } = await dispatches.enqueue({
            anchorRunId: DEPLOYMENT,
            messageId,
            senderAddress: "sender@example.test",
            rawMessage: new TextEncoder().encode(messageId),
            stepGrants: [],
          });
          ids.set(messageId, dispatch.id);
        }
        const { dispatch: acceptedSignal } = await dispatches.enqueueSignal({
          anchorRunId: DEPLOYMENT,
          signal: {
            agentAddress: DEPLOYMENT_ADDRESS,
            runId: "internal",
            signalName: "continue",
            signalId: "accepted-signal",
            payload: null,
          },
        });
        const { pack, tip } = await buildPack([
          {
            runId: DEPLOYMENT,
            consumedMessageId: "accepted-mail",
            signalId: "resumed-mail",
            signalName: signalName("resume-gate"),
            terminalType: "RunCompleted",
          },
          {
            runId: "internal",
            signalId: "accepted-signal",
            terminalType: "RunCompleted",
          },
        ]);
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-recovery-"),
          signingKey,
        });
        await recordMailRejection(
          store.repoStore,
          "rejected-mail",
          "sender@example.test",
        );
        // Git was accepted before the crash, but delivery outcomes have not
        // been projected when capacity is released.
        await applyWorkflowRunPack(
          store,
          { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
          pack,
          WFR_REF,
          tip,
        );
        await h.db
          .update(workflowRun)
          .set({ status })
          .where(eq(workflowRun.id, DEPLOYMENT));
        const allocations = createSidecarAllocationStore(h.db);
        expect(
          await allocations.beginRelease({
            allocationId: "allocation-terminal-flip",
            expectedStatus: "allocated",
            expectedGeneration: 1,
          }),
        ).toMatchObject({ status: "releasing", generation: 2 });
        expect(
          await allocations.markReleased({
            allocationId: "allocation-terminal-flip",
            generation: 2,
          }),
        ).toMatchObject({ status: "released" });
        const abandoned = await dispatches.listUnsettled(DEPLOYMENT);
        expect(abandoned).toHaveLength(5);
        expect(
          abandoned.every((dispatch) => dispatch.status === "abandoned"),
        ).toBe(true);
        let failRead = true;
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            async openCommittedReads(...args) {
              if (failRead && args[2] === "refs/heads/events")
                throw new Error("Consumed history temporarily unreadable");
              return store.repoStore.openCommittedReads(...args);
            },
          },
        });
        await projection.reconcileNext();
        expect((await dispatches.listUnsettled(DEPLOYMENT)).length).toBe(5);
        failRead = false;
        await Promise.all([
          projection.reconcileNext(),
          projection.reconcileNext(),
        ]);
        expect(
          (await dispatches.findById(namedDispatchId(ids, "accepted-mail")))
            ?.status,
        ).toBe("settled");
        expect(
          (await dispatches.findById(namedDispatchId(ids, "resumed-mail")))
            ?.status,
        ).toBe("settled");
        expect((await dispatches.findById(acceptedSignal.id))?.status).toBe(
          "settled",
        );
        expect(
          await dispatches.findById(namedDispatchId(ids, "unconsumed-mail")),
        ).toMatchObject({
          status: "failed",
          failureCode: "workflow_run_terminal",
        });
        expect(
          await dispatches.findById(namedDispatchId(ids, "rejected-mail")),
        ).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
          failureMessage: "Missing MIME bytes",
        });
        expect(await dispatches.listUnsettled(DEPLOYMENT)).toEqual([]);
        await projection.reconcileNext();
        expect(
          (await dispatches.findById(namedDispatchId(ids, "accepted-mail")))
            ?.status,
        ).toBe("settled");
        expect((await h.db.select().from(sidecarAllocation))[0]?.status).toBe(
          "released",
        );
      },
    );

    test.each(["before", "during", "after"] as const)(
      "confirmed stop %s acceptance projection preserves the actual delivery outcome",
      async (order) => {
        const dispatches = createWorkflowRunDispatchStore(h.db);
        const ids = new Map<string, string>();
        for (const messageId of [
          "accepted-before-stop",
          "unknown-after-stop",
        ]) {
          const { dispatch } = await dispatches.enqueue({
            anchorRunId: DEPLOYMENT,
            messageId,
            senderAddress: "sender@example.test",
            rawMessage: new Uint8Array([1]),
            stepGrants: [],
          });
          ids.set(messageId, dispatch.id);
        }
        const { pack, tip } = await buildPack([
          { runId: DEPLOYMENT, consumedMessageId: "accepted-before-stop" },
        ]);
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-stop-race-"),
          signingKey,
        });
        const repoId = {
          kind: "workflow-run",
          id: DEPLOYMENT_REPO_ID,
        } as const;
        await store.repoStore.initRepo(repoId);
        await applyWorkflowRunPack(store, repoId, pack, WFR_REF, tip);
        await h.db.insert(sidecar).values({
          id: "stop-worker",
          tokenHashSha256: new Uint8Array(32),
          provisionerId: "test",
          provisionerApiVersion: 2,
          provisionerBindingFingerprint: "test:v1",
          adapterManifestDigest: MANIFEST_DIGEST,
        });
        await h.db.update(sidecarAllocation).set({ sidecarId: "stop-worker" });
        const lifecycle = createWorkflowLifecycleService({
          standbyRouter: NO_STANDBY_ROUTER,
          retentionRouter: {
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            getRetentionCandidates: () => [],
            holdsAllocatedBinding: () => true,
            getAllocationRetention: () => "kept",
            retainAllocation: async () => "kept",
            stopTerminalAllocation: async () => undefined,
          },
          db: h.db,
          historyReceives: createWorkflowHistoryReceiveTracker(),
          dispatchProjection: NO_DISPATCH_RECOVERY,
          runReader: createWorkflowRunReader(store.repoStore),
          cancelGraceMs: 0,
          sendControl: async (_target, command) => {
            expect(command.action).toBe("stop");
          },
        });
        const stop = async () => {
          await lifecycle.requestCancellation(
            TENANT,
            DEPLOYMENT,
            "Stop confirmed",
          );
          await lifecycle.reconcileNext();
          expect((await lifecycle.getStatus(TENANT, DEPLOYMENT))?.status).toBe(
            "cancelled",
          );
        };
        const reading = Promise.withResolvers<undefined>();
        const release = Promise.withResolvers<undefined>();
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            async openCommittedReads(...args) {
              const reads = await store.repoStore.openCommittedReads(...args);
              reading.resolve(undefined);
              if (order === "during") await release.promise;
              return reads;
            },
          },
        });
        if (order === "before") await stop();
        const projecting = projection.project(DEPLOYMENT);
        try {
          if (order === "during") {
            await Promise.race([reading.promise, projecting]);
            await stop();
            expect(
              (
                await dispatches.findById(
                  namedDispatchId(ids, "accepted-before-stop"),
                )
              )?.status,
            ).toBe("abandoned");
            release.resolve(undefined);
          }
          await projecting;
          if (order === "after") await stop();
          expect(
            (
              await dispatches.findById(
                namedDispatchId(ids, "accepted-before-stop"),
              )
            )?.status,
          ).toBe("settled");
          expect(
            await dispatches.findById(
              namedDispatchId(ids, "unknown-after-stop"),
            ),
          ).toMatchObject({
            status: "abandoned",
            failureCode: "workflow_cancelled",
          });
          expect(await dispatches.requeueUnsettled(DEPLOYMENT)).toBe(0);
          expect(
            await dispatches.claimNextPending({
              leaseId: "must-not-retry",
              leaseDurationMs: 1000,
            }),
          ).toBeNull();
          await projection.reconcileNext();
          expect(
            (
              await dispatches.findById(
                namedDispatchId(ids, "unknown-after-stop"),
              )
            )?.status,
          ).toBe("abandoned");
        } finally {
          release.resolve(undefined);
          await projecting;
        }
      },
    );

    test("recovery resumes after a database failure in its delivery updates", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const ids = new Map<string, string>();
      for (const messageId of ["first-accepted", "second-accepted"]) {
        const { dispatch } = await dispatches.enqueue({
          anchorRunId: DEPLOYMENT,
          messageId,
          senderAddress: "sender@example.test",
          rawMessage: new Uint8Array([1]),
          stepGrants: [],
        });
        ids.set(messageId, dispatch.id);
      }
      const { pack, tip } = await buildPack([
        {
          runId: DEPLOYMENT,
          consumedMessageId: "first-accepted",
          signalId: "second-accepted",
          signalName: signalName("resume-gate"),
          terminalType: "RunCompleted",
        },
      ]);
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-write-retry-"),
        signingKey,
      });
      const repoId = { kind: "workflow-run", id: DEPLOYMENT_REPO_ID } as const;
      await store.repoStore.initRepo(repoId);
      await applyWorkflowRunPack(store, repoId, pack, WFR_REF, tip);
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        repoStore: store.repoStore,
      });
      await h.db
        .execute(sql`create function reject_second_settlement() returns trigger language plpgsql as $$
        begin
          if new.message_id = 'second-accepted' and new.status = 'settled' then
            raise exception 'injected settlement failure';
          end if;
          return new;
        end
      $$`);
      await h.db
        .execute(sql`create trigger reject_second_settlement before update on workflow_run_dispatch
        for each row execute function reject_second_settlement()`);
      try {
        await expect(projection.project(DEPLOYMENT)).rejects.toThrow();
        // The settlements go in one statement, so the failure writes none.
        expect(
          (await dispatches.findById(namedDispatchId(ids, "first-accepted")))
            ?.status,
        ).toBe("pending");
        expect(
          (await dispatches.findById(namedDispatchId(ids, "second-accepted")))
            ?.status,
        ).toBe("pending");
      } finally {
        await h.db.execute(
          sql`drop trigger reject_second_settlement on workflow_run_dispatch`,
        );
      }
      await projection.project(DEPLOYMENT);
      expect(
        (await dispatches.findById(namedDispatchId(ids, "first-accepted")))
          ?.status,
      ).toBe("settled");
      expect(
        (await dispatches.findById(namedDispatchId(ids, "second-accepted")))
          ?.status,
      ).toBe("settled");
    });

    describe("dispatches a receive brings the evidence of", () => {
      const repoId = { kind: "workflow-run", id: DEPLOYMENT_REPO_ID } as const;
      const writer = {
        kind: "supervisor",
        anchorRunId: DEPLOYMENT_REPO_ID,
      } as const;
      const dispatches = () => createWorkflowRunDispatchStore(h.db);

      async function enqueueMail(messageId: string, senderAddress: string) {
        return (
          await dispatches().enqueue({
            anchorRunId: DEPLOYMENT,
            messageId,
            senderAddress,
            rawMessage: new TextEncoder().encode(messageId),
            stepGrants: [],
          })
        ).dispatch;
      }

      async function enqueueSignalTo(runId: string, signalId: string) {
        return (
          await dispatches().enqueueSignal({
            anchorRunId: DEPLOYMENT,
            signal: {
              agentAddress: DEPLOYMENT_ADDRESS,
              runId,
              signalName: "continue",
              signalId,
              payload: null,
            },
          })
        ).dispatch;
      }

      // Reject the mail with `messageId` from `sender` on the events ref
      // of `store`, received and consumed at `at`.
      async function consumeRejected(
        store: RepoStore,
        messageId: string,
        sender: string,
        at: number,
        retentionHorizonMs?: number,
      ) {
        await enqueueInbox(store, writer, repoId, {
          address: DEPLOYMENT_ADDRESS,
          messageId,
          authenticatedSender: sender,
          receivedAt: at,
        });
        await dequeueToProcessing(store, writer, repoId, DEPLOYMENT_ADDRESS);
        await markConsumed(store, writer, repoId, {
          address: DEPLOYMENT_ADDRESS,
          identity: await deriveDeliveryKey(sender, messageId),
          runId: DEPLOYMENT,
          consumedAt: at,
          rejection: { code: "malformed_mail", message: "Missing MIME bytes" },
          ...(retentionHorizonMs === undefined ? {} : { retentionHorizonMs }),
        });
      }

      // Run `body` while every update that resolves a dispatch fails.
      async function rejectSettlement(body: () => Promise<void>) {
        await h.db
          .execute(sql`create or replace function reject_dispatch_settlement() returns trigger language plpgsql as $$
          begin
            if new.status is distinct from old.status then
              raise exception 'injected settlement failure';
            end if;
            return new;
          end
        $$`);
        await h.db
          .execute(sql`create trigger reject_dispatch_settlement before update on workflow_run_dispatch
          for each row execute function reject_dispatch_settlement()`);
        try {
          await body();
        } finally {
          await h.db.execute(
            sql`drop trigger reject_dispatch_settlement on workflow_run_dispatch`,
          );
        }
      }

      function recoveringLifecycle(
        repoStore: AgentRepoStore["repoStore"],
        dispatchProjection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore,
        }),
      ) {
        return createWorkflowLifecycleService({
          standbyRouter: NO_STANDBY_ROUTER,
          retentionRouter: {
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            getRetentionCandidates: () => [],
            holdsAllocatedBinding: () => true,
            getAllocationRetention: () => "kept",
            retainAllocation: async () => "kept",
            stopTerminalAllocation: async () => undefined,
          },
          db: h.db,
          historyReceives: createWorkflowHistoryReceiveTracker(),
          dispatchProjection,
          runReader: createWorkflowRunReader(repoStore),
        });
      }

      test("a receive settles mail and signals from the events its pack adds", async () => {
        const mail = await enqueueMail("mail-1", "sender@example.test");
        const signal = await enqueueSignalTo("run-child", "sig-1");
        const { pack, tip } = await buildPack([
          { runId: DEPLOYMENT, consumedDeliveryKey: mail.deliveryKey },
          { runId: "run-child", signalId: "sig-1" },
        ]);

        expect(await receiveWith(h.db, pack, tip)).toEqual({ accepted: true });

        expect((await dispatches().findById(mail.id))?.status).toBe("settled");
        expect((await dispatches().findById(signal.id))?.status).toBe(
          "settled",
        );
      });

      test("a receive takes run events only from main and consumed records only from events", async () => {
        const mail = await enqueueMail("mail-1", "sender@example.test");
        const signal = await enqueueSignalTo("run-child", "sig-1");
        const ending = await enqueueSignalTo("run-ended", "sig-2");
        const runs = await buildPack([
          { runId: DEPLOYMENT, consumedDeliveryKey: mail.deliveryKey },
          { runId: "run-child", signalId: "sig-1" },
          { runId: "run-ended", terminalType: "RunCompleted" },
        ]);
        expect(
          await receiveWith(
            h.db,
            runs.pack,
            runs.tip,
            undefined,
            WORKFLOW_RUN_CLAIM_CHECK_REF,
          ),
        ).toEqual({ accepted: true });

        const rejected = await enqueueMail("mail-a", "a@example.test");
        const records = await packThatRejects();
        expect(
          await receiveWith(h.db, records.pack, records.commitSha),
        ).toEqual({ accepted: true });

        for (const dispatch of [mail, signal, ending, rejected]) {
          expect((await dispatches().findById(dispatch.id))?.status).toBe(
            "pending",
          );
        }
      });

      test("a consumed record settles its mail even when a run log cannot be read", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-record-first-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await recordMailRejection(
          store.repoStore,
          "mail-1",
          "sender@example.test",
        );
        // An event an older store accepted without checking it, written
        // straight into the repository.
        const dir = store.repoStore.getRepoDir(repoId);
        const events = path.join("runs", DEPLOYMENT, "events");
        await fs.promises.mkdir(path.join(dir, events), { recursive: true });
        const files = {
          "0.json": JSON.stringify({ seq: 0, type: "RunStarted" }),
          "1.json": JSON.stringify({
            seq: 1,
            type: "SignalReceived",
            signalName: "continue",
            signalId: 7,
          }),
        };
        for (const [name, body] of Object.entries(files)) {
          await fs.promises.writeFile(path.join(dir, events, name), body);
          await git.add({ fs, dir, filepath: path.join(events, name) });
        }
        await git.commit({
          fs,
          dir,
          ref: WFR_REF,
          message: "older store",
          author: { name: "older", email: "older@example.test" },
        });
        const mail = await enqueueMail("mail-1", "sender@example.test");
        const signal = await enqueueSignalTo(DEPLOYMENT, "sig-open");

        await expect(
          createWorkflowDispatchProjection({
            db: h.db,
            repoStore: store.repoStore,
          }).project(DEPLOYMENT),
        ).rejects.toThrow("workflow_dispatch_signal_invalid");

        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
        expect((await dispatches().findById(signal.id))?.status).toBe(
          "pending",
        );
      });

      test("a consumed record settles its mail even when the run history cannot be opened", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-record-unopened-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await recordMailRejection(
          store.repoStore,
          "mail-1",
          "sender@example.test",
        );
        const mail = await enqueueMail("mail-1", "sender@example.test");

        await expect(
          createWorkflowDispatchProjection({
            db: h.db,
            repoStore: {
              openCommittedReads: async (principal, id, ref) => {
                if (ref === WFR_REF) throw new Error("run history unreadable");
                return store.repoStore.openCommittedReads(principal, id, ref);
              },
            },
          }).project(DEPLOYMENT),
        ).rejects.toThrow("run history unreadable");

        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a receive fails a signal to a run its pack ends", async () => {
        const signal = await enqueueSignalTo("run-child", "sig-late");
        const { pack, tip } = await buildPack([
          { runId: "run-child", terminalType: "RunCompleted" },
        ]);

        expect(await receiveWith(h.db, pack, tip)).toEqual({ accepted: true });

        expect(await dispatches().findById(signal.id)).toMatchObject({
          status: "failed",
          failureCode: "workflow_run_terminal",
        });
      });

      test("a receive decides a signal to a run its pack ends from the run's whole log", async () => {
        const line = await buildWorkflowRunLine(
          await makeTempDir("dispatch-ended-log-"),
          WFR_REF,
          [
            [{ runId: "run-child", signalId: "sig-1" }],
            [
              {
                runId: "run-child",
                signalId: "sig-1",
                terminalType: "RunCompleted",
              },
            ],
          ],
        );
        const [received, ended] = line.commits;
        if (received === undefined || ended === undefined) {
          throw new Error("buildWorkflowRunLine");
        }
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-ended-log-data-"),
          signingKey,
        });
        expect(
          await receiveWith(
            h.db,
            await line.packAt(received),
            received,
            repoStore,
          ),
        ).toEqual({ accepted: true });
        // Evidence reaches Git with its row unsettled when the Hub stops
        // between a ref move and its commit. A row queued after its
        // evidence stands in for that here.
        const signal = await enqueueSignalTo("run-child", "sig-1");

        expect(
          await receiveWith(h.db, await line.packAt(ended), ended, repoStore),
        ).toEqual({ accepted: true });

        expect((await dispatches().findById(signal.id))?.status).toBe(
          "settled",
        );
        // The second pack builds on the tip, so it validated everything
        // the ref now reaches and leaves nothing to recovery.
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(false);
      });

      // A pack that consumes mail-a with a rejection, then prunes mail-a's
      // record with a later consume whose watermark passes it.
      async function packThatPrunesARejection() {
        const source = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-prune-src-"),
          signingKey,
        });
        await source.repoStore.initRepo(repoId);
        await consumeRejected(
          source.repoStore,
          "mail-a",
          "a@example.test",
          1_000,
        );
        await consumeRejected(
          source.repoStore,
          "mail-z",
          "z@example.test",
          5_000,
          1_000,
        );
        const events = await source.repoStore.openCommittedReads(
          { kind: "hub" },
          repoId,
          WORKFLOW_RUN_CLAIM_CHECK_REF,
        );
        if (events === null) throw new Error("events ref");
        expect(
          await readConsumedWorkflowDispatches(
            events,
            DEPLOYMENT_ADDRESS,
            new Set([await deriveDeliveryKey("a@example.test", "mail-a")]),
          ),
        ).toEqual([]);
        return source.repoStore.createPack(
          { kind: "hub" },
          repoId,
          WORKFLOW_RUN_CLAIM_CHECK_REF,
        );
      }

      // A pack that consumes mail-a with a rejection and keeps its record.
      async function packThatRejects() {
        const source = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-reject-src-"),
          signingKey,
        });
        await source.repoStore.initRepo(repoId);
        await consumeRejected(
          source.repoStore,
          "mail-a",
          "a@example.test",
          1_000,
        );
        return source.repoStore.createPack(
          { kind: "hub" },
          repoId,
          WORKFLOW_RUN_CLAIM_CHECK_REF,
        );
      }

      test("a receive whose dispatches cannot settle leaves them to recovery", async () => {
        const mail = await enqueueMail("mail-a", "a@example.test");
        const { pack, commitSha } = await packThatRejects();
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-settle-failed-"),
          signingKey,
        });
        await rejectSettlement(async () => {
          expect(
            await receiveWith(
              h.db,
              pack,
              commitSha,
              repoStore,
              WORKFLOW_RUN_CLAIM_CHECK_REF,
            ),
          ).toEqual({ accepted: true });
        });
        expect((await dispatches().findById(mail.id))?.status).toBe("pending");
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(true);

        expect(
          await recoveringLifecycle(repoStore.repoStore).releaseCapacity(
            TENANT,
            DEPLOYMENT,
          ),
        ).toBe("live");

        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(false);
      });

      test("a receive that moves a ref onto commits the store held already leaves their dispatches to recovery", async () => {
        const mail = await enqueueMail("mail-a", "a@example.test");
        const { pack, commitSha } = await packThatRejects();
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-known-commits-"),
          signingKey,
        });
        // On main the record is not evidence, so the mail stays pending,
        // and the commit is in the store when the events ref moves to it.
        expect(
          await receiveWith(h.db, pack, commitSha, repoStore, WFR_REF),
        ).toEqual({ accepted: true });
        expect(
          await receiveWith(
            h.db,
            pack,
            commitSha,
            repoStore,
            WORKFLOW_RUN_CLAIM_CHECK_REF,
          ),
        ).toEqual({ accepted: true });
        expect((await dispatches().findById(mail.id))?.status).toBe("pending");
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(true);

        expect(
          await recoveringLifecycle(repoStore.repoStore).releaseCapacity(
            TENANT,
            DEPLOYMENT,
          ),
        ).toBe("live");

        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(false);
      });

      test("a receive whose transaction fails after Git moved leaves its dispatches to recovery", async () => {
        const mail = await enqueueMail("mail-a", "a@example.test");
        const { pack, commitSha } = await packThatRejects();
        const real = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-commit-failed-"),
          signingKey,
        });
        expect(
          await receiveWith(
            dbWithFailingCommit(h.db),
            pack,
            commitSha,
            real,
            WORKFLOW_RUN_CLAIM_CHECK_REF,
          ),
        ).toEqual({ accepted: false, reason: "unavailable" });
        expect(
          await real.repoStore.resolveRef(
            { kind: "hub" },
            repoId,
            WORKFLOW_RUN_CLAIM_CHECK_REF,
          ),
        ).toBe(commitSha);
        expect((await dispatches().findById(mail.id))?.status).toBe("pending");

        expect(
          await recoveringLifecycle(real.repoStore).releaseCapacity(
            TENANT,
            DEPLOYMENT,
          ),
        ).toBe("live");

        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a recovery whose dispatch projection fails still clears its row, and the pass retries the dispatches", async () => {
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-recover-failed-"),
          signingKey,
        });
        let historyUnreadable = true;
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            async openCommittedReads(...args) {
              if (historyUnreadable) throw new Error("history unreadable");
              return repoStore.repoStore.openCommittedReads(...args);
            },
          },
        });
        // The first pass reads which live deployments to visit before this
        // one has a dispatch, so only the failed recovery has it visited.
        await projection.reconcileNext();
        const mail = await enqueueMail("mail-a", "a@example.test");
        const { pack, commitSha } = await packThatRejects();
        await rejectSettlement(async () => {
          expect(
            await receiveWith(
              h.db,
              pack,
              commitSha,
              repoStore,
              WORKFLOW_RUN_CLAIM_CHECK_REF,
            ),
          ).toEqual({ accepted: true });
        });

        expect(
          await recoveringLifecycle(
            repoStore.repoStore,
            projection,
          ).releaseCapacity(TENANT, DEPLOYMENT),
        ).toBe("live");
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(false);
        expect((await dispatches().findById(mail.id))?.status).toBe("pending");

        historyUnreadable = false;
        await projection.reconcileNext();
        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a receive whose signals to ended runs cannot settle leaves them to recovery", async () => {
        const signal = await enqueueSignalTo("run-child", "sig-late");
        const { pack, tip } = await buildPack([
          { runId: "run-child", terminalType: "RunCompleted" },
        ]);
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-close-failed-"),
          signingKey,
        });
        await rejectSettlement(async () => {
          expect(await receiveWith(h.db, pack, tip, repoStore)).toEqual({
            accepted: true,
          });
        });
        expect((await dispatches().findById(signal.id))?.status).toBe(
          "pending",
        );
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(true);

        expect(
          await recoveringLifecycle(repoStore.repoStore).releaseCapacity(
            TENANT,
            DEPLOYMENT,
          ),
        ).toBe("live");

        expect(await dispatches().findById(signal.id)).toMatchObject({
          status: "failed",
          failureCode: "workflow_run_terminal",
        });
        expect(
          await createWorkflowPendingProjectionStore(h.db).hasAny(DEPLOYMENT),
        ).toBe(false);
      });

      test("an ended deployment's dispatches stay unresolved while its history drains", async () => {
        const mail = await enqueueMail("mail-draining", "a@example.test");
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-draining-"),
          signingKey,
        });
        const { pack, tip } = await buildPack([
          { runId: DEPLOYMENT, terminalType: "RunCompleted" },
        ]);
        expect(await receiveWith(h.db, pack, tip, repoStore)).toEqual({
          accepted: true,
        });
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: repoStore.repoStore,
        });
        // The pass leaves the deployment out, and a direct projection, as
        // recovery runs it, finds its history not final either.
        await projection.reconcileNext();
        await projection.reconcileNext();
        await projection.project(DEPLOYMENT);
        expect((await dispatches().findById(mail.id))?.status).toBe("pending");

        await h.db
          .update(sidecarAllocation)
          .set({
            historyClosedGeneration: sql`${sidecarAllocation.generation}`,
          })
          .where(eq(sidecarAllocation.anchorRunId, DEPLOYMENT));
        await projection.reconcileNext();
        await projection.reconcileNext();
        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "workflow_run_terminal",
        });
      });

      test("an ended deployment's dispatches fail once its history drained past the wait", async () => {
        const mail = await enqueueMail("mail-drained", "a@example.test");
        const repoStore = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-drained-"),
          signingKey,
        });
        const { pack, tip } = await buildPack([
          { runId: DEPLOYMENT, terminalType: "RunCompleted" },
        ]);
        expect(await receiveWith(h.db, pack, tip, repoStore)).toEqual({
          accepted: true,
        });
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: repoStore.repoStore,
          now: () => new Date(Date.now() + WORKFLOW_HISTORY_WAIT_MS + 1_000),
        });
        await projection.project(DEPLOYMENT);
        expect(await dispatches().findById(mail.id)).toMatchObject({
          status: "failed",
          failureCode: "workflow_run_terminal",
        });
      });

      test("mail queued while a receive moves the ref is out of reach of that push's evidence, and settles from Git once queued", async () => {
        const { pack, commitSha } = await packThatRejects();
        const real = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-queued-during-"),
          signingKey,
        });
        const moved = Promise.withResolvers<undefined>();
        const resume = Promise.withResolvers<undefined>();
        const pausing: AgentRepoStore = {
          ...real,
          prepareWorkflowRunPack: async (...args) => {
            const prepared = await real.prepareWorkflowRunPack(...args);
            return {
              ...prepared,
              commit: async () => {
                const committed = await prepared.commit();
                moved.resolve(undefined);
                await resume.promise;
                return committed;
              },
            };
          },
        };
        const receiving = receiveWith(
          h.db,
          pack,
          commitSha,
          pausing,
          WORKFLOW_RUN_CLAIM_CHECK_REF,
        );
        await moved.promise;
        // The same sender and Message-ID as the record the pack brings, queued
        // the way a trigger queues it: under the deployment's allocation lock.
        const queuePid = Promise.withResolvers<number>();
        const queueing = h.db.transaction(async (tx) => {
          const [backend] = await tx.execute(
            sql`select pg_backend_pid() as pid`,
          );
          queuePid.resolve(Number(backend?.["pid"]));
          await tx
            .select({ id: sidecarAllocation.id })
            .from(sidecarAllocation)
            .where(eq(sidecarAllocation.anchorRunId, DEPLOYMENT))
            .for("update");
          return (
            await dispatches().enqueue(
              {
                anchorRunId: DEPLOYMENT,
                messageId: "mail-a",
                senderAddress: "a@example.test",
                rawMessage: new TextEncoder().encode("mail-a"),
                stepGrants: [],
              },
              tx,
            )
          ).dispatch;
        });
        // No signal says the queueing transaction waits on the receive's lock.
        const pid = await queuePid.promise;
        while (
          (
            await h.db.execute(
              sql`select 1 from pg_stat_activity where pid = ${pid} and wait_event_type = 'Lock'`,
            )
          ).length === 0
        ) {
          await new Promise((res) => setTimeout(res, 12));
        }
        resume.resolve(undefined);

        expect(await receiving).toEqual({ accepted: true });
        const fresh = await queueing;
        expect((await dispatches().findById(fresh.id))?.status).toBe("pending");

        // What the trigger does once its enqueue commits.
        await settleQueuedMailFromGit(
          real.repoStore,
          dispatches(),
          h.db,
          { id: DEPLOYMENT, address: DEPLOYMENT_ADDRESS },
          fresh,
          new Date(),
        );
        expect(await dispatches().findById(fresh.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a receive leaves a rejection that a later commit of its pack prunes, and settles one the pack keeps", async () => {
        // Once pruned, the entry's sender and Message-ID are free for new
        // mail, so it cannot tell which delivery it settles.
        const mail = await enqueueMail("mail-a", "a@example.test");
        const kept = await enqueueMail("mail-z", "z@example.test");
        const { pack, commitSha } = await packThatPrunesARejection();

        expect(
          await receiveWith(
            h.db,
            pack,
            commitSha,
            undefined,
            WORKFLOW_RUN_CLAIM_CHECK_REF,
          ),
        ).toEqual({ accepted: true });

        expect((await dispatches().findById(mail.id))?.status).toBe("pending");
        expect(await dispatches().findById(kept.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("the first background pass after a start settles a live deployment's dispatch that has no pending row", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-first-pass-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        const sender = "sender@example.test";
        await recordMailRejection(store.repoStore, "stranded", sender);
        await recordMailRejection(store.repoStore, "later", sender);
        const stranded = await enqueueMail("stranded", sender);
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
        });

        await projection.reconcileNext();
        expect(await dispatches().findById(stranded.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });

        // Later passes leave a live deployment to its receives.
        const later = await enqueueMail("later", sender);
        await projection.reconcileNext();
        expect((await dispatches().findById(later.id))?.status).toBe("pending");
      });

      test("a live deployment whose first-pass visit fails is visited again until a visit succeeds", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-first-pass-retry-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await recordMailRejection(
          store.repoStore,
          "stranded",
          "sender@example.test",
        );
        const stranded = await enqueueMail("stranded", "sender@example.test");
        let failRead = true;
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            async openCommittedReads(...args) {
              if (failRead) throw new Error("history temporarily unreadable");
              return store.repoStore.openCommittedReads(...args);
            },
          },
        });

        await projection.reconcileNext();
        expect((await dispatches().findById(stranded.id))?.status).toBe(
          "pending",
        );
        failRead = false;
        await projection.reconcileNext();
        expect(await dispatches().findById(stranded.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a live deployment that holds a pending row at the first pass is visited once the row clears", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-first-pass-pending-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await recordMailRejection(
          store.repoStore,
          "stranded",
          "sender@example.test",
        );
        const stranded = await enqueueMail("stranded", "sender@example.test");
        const pending = createWorkflowPendingProjectionStore(h.db);
        await pending.open("receive-in-flight", DEPLOYMENT);
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
        });

        await projection.reconcileNext();
        expect((await dispatches().findById(stranded.id))?.status).toBe(
          "pending",
        );
        await pending.close("receive-in-flight");
        await projection.reconcileNext();
        expect(await dispatches().findById(stranded.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a deployment the projection is told to revisit is visited until a visit succeeds", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-revisit-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
        });
        await projection.reconcileNext();
        await recordMailRejection(
          store.repoStore,
          "unchecked",
          "sender@example.test",
        );
        const unchecked = await enqueueMail("unchecked", "sender@example.test");
        await projection.reconcileNext();
        expect((await dispatches().findById(unchecked.id))?.status).toBe(
          "pending",
        );

        projection.revisit(DEPLOYMENT);
        await projection.reconcileNext();

        expect(await dispatches().findById(unchecked.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      test("a revisit asked for while its deployment is visited is still made", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-revisit-during-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await enqueueMail("in-flight", "sender@example.test");
        let visits = 0;
        let gate: PromiseWithResolvers<undefined> | null =
          Promise.withResolvers();
        const reading = Promise.withResolvers<undefined>();
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            async openCommittedReads(...args) {
              if (args[2] === WFR_REF) {
                visits += 1;
                reading.resolve(undefined);
                if (gate !== null) await gate.promise;
              }
              return store.repoStore.openCommittedReads(...args);
            },
          },
        });

        const visiting = projection.reconcileNext();
        await reading.promise;
        projection.revisit(DEPLOYMENT);
        gate.resolve(undefined);
        gate = null;
        await visiting;
        expect(visits).toBe(1);

        await projection.reconcileNext();
        expect(visits).toBe(2);
        await projection.reconcileNext();
        expect(visits).toBe(2);
      });

      test("a revisit asked for after a pass dropped its deployment survives the visit in flight", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-revisit-dropped-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        const first = await enqueueMail("first", "sender@example.test");
        let visits = 0;
        let gate: PromiseWithResolvers<undefined> | null =
          Promise.withResolvers();
        const reading = Promise.withResolvers<undefined>();
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: {
            async openCommittedReads(...args) {
              if (args[2] === WFR_REF) {
                visits += 1;
                reading.resolve(undefined);
                if (gate !== null) await gate.promise;
              }
              return store.repoStore.openCommittedReads(...args);
            },
          },
        });

        const visiting = projection.reconcileNext();
        await reading.promise;
        // The row settles some other way, so the next pass drops the
        // deployment, and then a new request names it again.
        await dispatches().settle(DEPLOYMENT, first.deliveryKey);
        await projection.reconcileNext();
        await enqueueMail("second", "sender@example.test");
        projection.revisit(DEPLOYMENT);
        gate.resolve(undefined);
        gate = null;
        await visiting;
        expect(visits).toBe(1);

        await projection.reconcileNext();
        expect(visits).toBe(2);
      });

      test("a deployment asked to be revisited with nothing unresolved is dropped", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-revisit-resolved-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
        });
        projection.revisit(DEPLOYMENT);
        await projection.reconcileNext();

        await recordMailRejection(
          store.repoStore,
          "later",
          "sender@example.test",
        );
        const later = await enqueueMail("later", "sender@example.test");
        await projection.reconcileNext();

        expect((await dispatches().findById(later.id))?.status).toBe("pending");
      });

      test("deployments a pending row holds back do not starve the visits after them", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-visit-rotate-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        const projection = createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
          maxVisitBatch: 1,
        });
        await projection.reconcileNext();
        const blocked = "run-dispatch-blocked";
        await seedWorkflowRun(h.db, {
          id: blocked,
          anchorRunId: blocked,
          tenantId: TENANT,
          address: `run_${blocked}@tnt.example`,
        });
        await dispatches().enqueue({
          anchorRunId: blocked,
          messageId: "held",
          senderAddress: "sender@example.test",
          rawMessage: new TextEncoder().encode("held"),
          stepGrants: [],
        });
        await createWorkflowPendingProjectionStore(h.db).open(
          "receive-held",
          blocked,
        );
        await recordMailRejection(
          store.repoStore,
          "waiting",
          "sender@example.test",
        );
        const waiting = await enqueueMail("waiting", "sender@example.test");
        projection.revisit(blocked);
        projection.revisit(DEPLOYMENT);

        await projection.reconcileNext();
        await projection.reconcileNext();

        expect(await dispatches().findById(waiting.id)).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
        });
      });

      // What they record in SQL must outlive a crash that rolls back a ref
      // whose sync failed. A check that finds no record writes nothing, so
      // only one that finds a record reads the ref durably.
      test("a check of queued mail and a projection pin the refs they settle from durably", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-sync-first-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await recordMailRejection(
          store.repoStore,
          "relayed",
          "sender@example.test",
        );
        const pins: string[] = [];
        const recording = {
          async openCommittedReads(
            ...args: Parameters<RepoStore["openCommittedReads"]>
          ) {
            const [, , ref, opts] = args;
            pins.push(`${ref} ${opts?.durable === true ? "durable" : "plain"}`);
            return store.repoStore.openCommittedReads(...args);
          },
        };

        const check = (queued: { deliveryKey: string; messageId: string }) =>
          settleQueuedMailFromGit(
            recording,
            dispatches(),
            h.db,
            { id: DEPLOYMENT, address: DEPLOYMENT_ADDRESS },
            queued,
            new Date(),
          );

        const unrecorded = await enqueueMail(
          "unrecorded",
          "sender@example.test",
        );
        await check(unrecorded);
        expect(pins).toEqual([`${WORKFLOW_RUN_CLAIM_CHECK_REF} plain`]);
        expect((await dispatches().findById(unrecorded.id))?.status).toBe(
          "pending",
        );

        pins.length = 0;
        const queued = await enqueueMail("relayed", "sender@example.test");
        await check(queued);
        expect(pins).toEqual([
          `${WORKFLOW_RUN_CLAIM_CHECK_REF} plain`,
          `${WORKFLOW_RUN_CLAIM_CHECK_REF} durable`,
        ]);
        expect((await dispatches().findById(queued.id))?.status).toBe("failed");

        pins.length = 0;
        await enqueueMail("unconsumed", "sender@example.test");
        await createWorkflowDispatchProjection({
          db: h.db,
          repoStore: recording,
        }).project(DEPLOYMENT);
        expect(pins).toEqual([
          `${WFR_REF} durable`,
          `${WORKFLOW_RUN_CLAIM_CHECK_REF} durable`,
        ]);
      });

      test("mail queued after its consumed record is in Git settles when it is queued", async () => {
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-queued-late-"),
          signingKey,
        });
        await store.repoStore.initRepo(repoId);
        await recordMailRejection(
          store.repoStore,
          "relayed",
          "sender@example.test",
        );
        await recordMailRejection(store.repoStore, "legacy", null);

        for (const messageId of ["relayed", "legacy"]) {
          const queued = await enqueueMail(messageId, "sender@example.test");
          await settleQueuedMailFromGit(
            store.repoStore,
            dispatches(),
            h.db,
            { id: DEPLOYMENT, address: DEPLOYMENT_ADDRESS },
            queued,
            new Date(),
          );
          expect(await dispatches().findById(queued.id)).toMatchObject({
            status: "failed",
            failureCode: "malformed_mail",
          });
        }
      });
    });

    describe("evidence for mail that shares a Message-ID across senders", () => {
      async function enqueueMail(senderAddress: string, messageId: string) {
        const dispatches = createWorkflowRunDispatchStore(h.db);
        return (
          await dispatches.enqueue({
            anchorRunId: DEPLOYMENT,
            messageId,
            senderAddress,
            rawMessage: new TextEncoder().encode(messageId),
            stepGrants: [],
          })
        ).dispatch;
      }

      // Push a non-terminal run log so the projection settles only what the
      // evidence names and never fails a row on a terminal run.
      async function projectRuns(
        runs: WorkflowRunPackRun[],
        recordConsumed?: (store: RepoStore) => Promise<void>,
      ): Promise<void> {
        const { pack, tip } = await buildPack(runs);
        const store = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-shared-message-id-"),
          signingKey,
        });
        const repoId = {
          kind: "workflow-run",
          id: DEPLOYMENT_REPO_ID,
        } as const;
        await store.repoStore.initRepo(repoId);
        await applyWorkflowRunPack(store, repoId, pack, WFR_REF, tip);
        await recordConsumed?.(store.repoStore);
        await createWorkflowDispatchProjection({
          db: h.db,
          repoStore: store.repoStore,
        }).project(DEPLOYMENT);
      }

      async function statusOf(id: string) {
        return (await createWorkflowRunDispatchStore(h.db).findById(id))
          ?.status;
      }

      test("a legacy RunStarted settles the mail of every sender with that Message-ID", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await projectRuns([
          { runId: DEPLOYMENT, consumedMessageId: "shared-mail" },
        ]);
        expect(await statusOf(first.id)).toBe("settled");
        expect(await statusOf(second.id)).toBe("settled");
      });

      test("a RunStarted that names a delivery key settles only that sender's mail", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await projectRuns([
          { runId: DEPLOYMENT, consumedDeliveryKey: first.deliveryKey },
        ]);
        expect(await statusOf(first.id)).toBe("settled");
        expect(await statusOf(second.id)).toBe("pending");
      });

      test("a sender-scoped consumed rejection fails only that sender's mail", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await projectRuns([{ runId: DEPLOYMENT }], (store) =>
          recordMailRejection(store, "shared-mail", "a@example.test"),
        );
        expect(
          await createWorkflowRunDispatchStore(h.db).findById(first.id),
        ).toMatchObject({
          status: "failed",
          failureCode: "malformed_mail",
          failureMessage: "Missing MIME bytes",
        });
        expect(await statusOf(second.id)).toBe("pending");
      });

      test("a legacy consumed rejection fails the mail of every sender with that Message-ID", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await projectRuns([{ runId: DEPLOYMENT }], (store) =>
          recordMailRejection(store, "shared-mail", null),
        );
        for (const mail of [first, second]) {
          expect(
            await createWorkflowRunDispatchStore(h.db).findById(mail.id),
          ).toMatchObject({
            status: "failed",
            failureCode: "malformed_mail",
            failureMessage: "Missing MIME bytes",
          });
        }
      });

      test("an author-named signal id that equals a Message-ID does not settle the mail", async () => {
        const mail = await enqueueMail("a@example.test", "author-signal-id");
        await projectRuns([
          {
            runId: DEPLOYMENT,
            signalId: "author-signal-id",
            signalName: "continue",
          },
        ]);
        expect(await statusOf(mail.id)).toBe("pending");
      });

      // A control-plane signal with a bare Message-ID settles the matching
      // mail in "recovers delivery outcomes after release when the database
      // run is %s" and in "recovery resumes after a database failure in its
      // delivery updates".

      test("a control-plane signal that names a delivery key settles only the row with that key", async () => {
        const keyed = await enqueueMail("a@example.test", "keyed-mail");
        const lookalike = await enqueueMail(
          "b@example.test",
          keyed.deliveryKey,
        );
        await projectRuns([
          {
            runId: DEPLOYMENT,
            signalId: keyed.deliveryKey,
            signalName: signalName("resume-gate"),
          },
        ]);
        expect(await statusOf(keyed.id)).toBe("settled");
        expect(await statusOf(lookalike.id)).toBe("pending");
      });

      // The same evidence, settled by the receive that brings it rather than
      // by a projection of the tips.
      async function receiveRuns(runs: WorkflowRunPackRun[]) {
        const { pack, tip } = await buildPack(runs);
        expect(await receiveWith(h.db, pack, tip)).toEqual({ accepted: true });
      }

      async function receiveRejection(authenticatedSender: string | null) {
        const repoId = {
          kind: "workflow-run",
          id: DEPLOYMENT_REPO_ID,
        } as const;
        const source = createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir: await makeTempDir("dispatch-shared-claim-check-"),
          signingKey,
        });
        await source.repoStore.initRepo(repoId);
        await recordMailRejection(
          source.repoStore,
          "shared-mail",
          authenticatedSender,
        );
        const { pack, commitSha } = await source.repoStore.createPack(
          { kind: "hub" },
          repoId,
          WORKFLOW_RUN_CLAIM_CHECK_REF,
        );
        expect(
          await receiveWith(
            h.db,
            pack,
            commitSha,
            undefined,
            WORKFLOW_RUN_CLAIM_CHECK_REF,
          ),
        ).toEqual({ accepted: true });
      }

      test("a received legacy RunStarted settles the mail of every sender with that Message-ID", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await receiveRuns([
          { runId: DEPLOYMENT, consumedMessageId: "shared-mail" },
        ]);
        expect(await statusOf(first.id)).toBe("settled");
        expect(await statusOf(second.id)).toBe("settled");
      });

      test("a received legacy consumed rejection fails the mail of every sender with that Message-ID", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await receiveRejection(null);
        for (const mail of [first, second]) {
          expect(
            await createWorkflowRunDispatchStore(h.db).findById(mail.id),
          ).toMatchObject({ status: "failed", failureCode: "malformed_mail" });
        }
      });

      test("a received sender-scoped consumed rejection fails only that sender's mail", async () => {
        const first = await enqueueMail("a@example.test", "shared-mail");
        const second = await enqueueMail("b@example.test", "shared-mail");
        await receiveRejection("a@example.test");
        expect(await statusOf(first.id)).toBe("failed");
        expect(await statusOf(second.id)).toBe("pending");
      });

      test("a received control-plane signal with a bare Message-ID settles the mail that resumed a gate", async () => {
        const mail = await enqueueMail("a@example.test", "gate-mail");
        await receiveRuns([
          {
            runId: DEPLOYMENT,
            signalId: "gate-mail",
            signalName: signalName("resume-gate"),
          },
        ]);
        expect(await statusOf(mail.id)).toBe("settled");
      });
    });

    test("new arrivals cannot keep a sweep from revisiting earlier unresolved runs", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const addRun = async (id: string) => {
        await seedWorkflowRun(h.db, {
          id,
          anchorRunId: id,
          tenantId: TENANT,
          address: `${id}@tnt.example`,
        });
        // Only a deployment that ended is the background pass's work.
        await h.db
          .update(workflowRun)
          .set({ status: "completed" })
          .where(eq(workflowRun.id, id));
        await dispatches.enqueue({
          anchorRunId: id,
          messageId: id,
          senderAddress: "sender@example.test",
          rawMessage: new Uint8Array([1]),
          stepGrants: [],
        });
      };
      await addRun("run_a");
      await addRun("run_b");
      const readIds: string[] = [];
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        repoStore: {
          async openCommittedReads(_principal, repoId, ref) {
            if (ref !== WFR_REF) return null;
            readIds.push(repoId.id);
            return null;
          },
        },
      });
      await projection.reconcileNext();
      await addRun("run_c");
      await projection.reconcileNext();
      await projection.reconcileNext();
      expect(readIds).toEqual(
        ["run_a", "run_b", "run_a"].map(
          (id) => workflowRunRepoIdForAddress(`${id}@tnt.example`).id,
        ),
      );
    });

    test("a stalled projection keeps one bounded slot while other runs recover", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const runs = [
        { id: DEPLOYMENT, address: DEPLOYMENT_ADDRESS },
        { id: "dep-b", address: "run_dep_b@tnt.example" },
        { id: "dep-c", address: "run_dep_c@tnt.example" },
      ];
      const gates = runs.map(() => ({
        entered: Promise.withResolvers<undefined>(),
        release: Promise.withResolvers<undefined>(),
        reads: 0,
      }));
      for (const run of runs) {
        if (run.id !== DEPLOYMENT)
          await seedWorkflowRun(h.db, {
            id: run.id,
            anchorRunId: run.id,
            tenantId: TENANT,
            address: run.address,
          });
        await dispatches.enqueue({
          anchorRunId: run.id,
          messageId: run.id,
          senderAddress: "sender@example.test",
          rawMessage: new Uint8Array([1]),
          stepGrants: [],
        });
      }
      // Only a deployment that ended is the background pass's work.
      await h.db.update(workflowRun).set({ status: "completed" });
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        maxConcurrentProjections: 2,
        repoStore: {
          async openCommittedReads(_principal, repoId, ref) {
            if (ref !== WFR_REF) return null;
            const index = runs.findIndex(
              (run) =>
                workflowRunRepoIdForAddress(run.address).id === repoId.id,
            );
            const gate = gates[index];
            if (gate === undefined)
              throw new Error("Unexpected projection target");
            gate.reads += 1;
            gate.entered.resolve(undefined);
            await gate.release.promise;
            return null;
          },
        },
      });
      const [a, b, c] = gates;
      if (a === undefined || b === undefined || c === undefined)
        throw new Error("Missing gates");
      const first = projection.reconcileNext();
      const second = projection.reconcileNext();
      try {
        await Promise.all([a.entered.promise, b.entered.promise]);
        await projection.reconcileNext();
        expect(c.reads).toBe(0);
        b.release.resolve(undefined);
        await second;
        c.release.resolve(undefined);
        await projection.reconcileNext();
        expect(c.reads).toBe(1);
        await projection.reconcileNext();
        expect(a.reads).toBe(1);
      } finally {
        for (const gate of gates) gate.release.resolve(undefined);
        await Promise.all([first, second]);
      }
    });

    test("a stalled history read permits release and does not fail a later enqueue", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const enqueue = async (messageId: string) =>
        (
          await dispatches.enqueue({
            anchorRunId: DEPLOYMENT,
            messageId,
            senderAddress: "sender@example.test",
            rawMessage: new TextEncoder().encode(messageId),
            stepGrants: [],
          })
        ).dispatch;
      const oldMail = await enqueue("old-mail");
      const { pack, tip } = await buildPack([
        {
          runId: DEPLOYMENT,
          consumedMessageId: "later-mail",
          terminalType: "RunCompleted",
        },
      ]);
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-read-race-"),
        signingKey,
      });
      await store.repoStore.initRepo({
        kind: "workflow-run",
        id: DEPLOYMENT_REPO_ID,
      });
      await applyWorkflowRunPack(
        store,
        { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
        pack,
        WFR_REF,
        tip,
      );
      await h.db
        .update(workflowRun)
        .set({ status: "completed" })
        .where(eq(workflowRun.id, DEPLOYMENT));
      const reading = Promise.withResolvers<undefined>();
      const releaseRead = Promise.withResolvers<undefined>();
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        repoStore: {
          async openCommittedReads(...args) {
            const reads = await store.repoStore.openCommittedReads(...args);
            reading.resolve(undefined);
            await releaseRead.promise;
            return reads;
          },
        },
      });
      const projecting = projection.project(DEPLOYMENT);
      const result = projecting.catch((cause: unknown) => cause);
      try {
        await Promise.race([reading.promise, result]);
        const laterMail = await enqueue("later-mail");
        const lifecycle = createWorkflowLifecycleService({
          standbyRouter: NO_STANDBY_ROUTER,
          retentionRouter: {
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            getRetentionCandidates: () => [],
            holdsAllocatedBinding: () => true,
            getAllocationRetention: () => "kept",
            retainAllocation: async () => "kept",
            stopTerminalAllocation: async () => undefined,
          },
          db: h.db,
          historyReceives: createWorkflowHistoryReceiveTracker(),
          dispatchProjection: NO_DISPATCH_RECOVERY,
          runReader: {
            listRunIds: async () => [],
            readRunEvents: async () => {
              throw new Error("Terminal release does not need a Git read");
            },
            readLatestRunEvents: async () => {
              throw new Error("Terminal release does not need a Git read");
            },
            resolveRefTip: async () => {
              throw new Error("Terminal release does not need a Git read");
            },
            hasRepository: async () => {
              throw new Error("Terminal release does not need a Git read");
            },
          },
        });
        expect(await lifecycle.releaseCapacity(TENANT, DEPLOYMENT)).toBe(
          "pending",
        );
        await lifecycle.reconcileNext();
        expect(
          (await lifecycle.getStatus(TENANT, DEPLOYMENT))?.allocation?.status,
        ).toBe("releasing");
        releaseRead.resolve(undefined);
        expect(await result).toBeUndefined();
        expect((await dispatches.findById(oldMail.id))?.status).toBe("failed");
        expect((await dispatches.findById(laterMail.id))?.status).toBe(
          "pending",
        );
        await projection.project(DEPLOYMENT);
        expect((await dispatches.findById(laterMail.id))?.status).toBe(
          "settled",
        );
      } finally {
        releaseRead.resolve(undefined);
        await result;
      }
    });

    test("a later database terminal status cannot close deliveries from an older live Git view", async () => {
      const dispatches = createWorkflowRunDispatchStore(h.db);
      const { dispatch: waiting } = await dispatches.enqueue({
        anchorRunId: DEPLOYMENT,
        messageId: "waiting-mail",
        senderAddress: "sender@example.test",
        rawMessage: new TextEncoder().encode("waiting"),
        stepGrants: [],
      });
      const { pack, tip } = await buildPack([{ runId: DEPLOYMENT }]);
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("dispatch-old-view-"),
        signingKey,
      });
      await store.repoStore.initRepo({
        kind: "workflow-run",
        id: DEPLOYMENT_REPO_ID,
      });
      await applyWorkflowRunPack(
        store,
        { kind: "workflow-run", id: DEPLOYMENT_REPO_ID },
        pack,
        WFR_REF,
        tip,
      );
      const reading = Promise.withResolvers<undefined>();
      const release = Promise.withResolvers<undefined>();
      const projection = createWorkflowDispatchProjection({
        db: h.db,
        repoStore: {
          async openCommittedReads(...args) {
            const reads = await store.repoStore.openCommittedReads(...args);
            reading.resolve(undefined);
            await release.promise;
            return reads;
          },
        },
      });
      const projecting = projection
        .project(DEPLOYMENT)
        .catch((cause: unknown) => cause);
      try {
        await Promise.race([reading.promise, projecting]);
        await h.db
          .update(workflowRun)
          .set({ status: "completed" })
          .where(eq(workflowRun.id, DEPLOYMENT));
        release.resolve(undefined);
        expect(await projecting).toBeUndefined();
        expect((await dispatches.findById(waiting.id))?.status).toBe("pending");
      } finally {
        release.resolve(undefined);
        await projecting;
      }
    });

    test("a terminal event with no run row mints the row and settles it quietly", async () => {
      // A loop iteration parked on a plain signal gate never crosses the
      // correlation register, the only other path that mints an internal run
      // row, so its terminal event is the first the hub sees of the run. A
      // missing row is ordinary bookkeeping, not a deployment-boundary
      // violation: the seam must mint the row against this deployment's anchor
      // and settle it, with no ERROR.
      const errors: string[] = [];
      const restore = installErrorCapture(errors);
      try {
        const { pack, tip } = await buildPack([
          { runId: "run-plain-gate", terminalType: "RunCompleted" },
        ]);
        const verdict = await receiveWith(h.db, pack, tip);
        expect(verdict).toEqual({ accepted: true });
      } finally {
        restore();
      }

      const [minted] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-plain-gate"));
      expect(minted?.anchorRunId).toBe(DEPLOYMENT);
      expect(minted?.tenantId).toBe(TENANT);
      // An internal run inherits its deployment's grants and owns no principal.
      expect(minted?.principalId).toBeNull();
      expect(minted?.status).toBe("completed");
      expect(minted?.endedAt).not.toBeNull();

      expect(errors).toEqual([]);
    });

    test("a terminal event for another deployment's run is ignored loudly", async () => {
      // The deployment-boundary check. A run row that EXISTS and anchors on a
      // different deployment must not be settled by this deployment's pack: the
      // seam logs at ERROR and leaves the row untouched. This is the case the
      // missing-row mint above must not swallow.
      await seedWorkflowRun(h.db, {
        id: FOREIGN_DEPLOYMENT,
        anchorRunId: FOREIGN_DEPLOYMENT,
        tenantId: TENANT,
        address: FOREIGN_DEPLOYMENT_ADDRESS,
      });
      await seedWorkflowRun(h.db, {
        id: "run-foreign",
        anchorRunId: FOREIGN_DEPLOYMENT,
        tenantId: TENANT,
      });

      const errors: string[] = [];
      const restore = installErrorCapture(errors);
      try {
        const { pack, tip } = await buildPack([
          { runId: "run-foreign", terminalType: "RunCompleted" },
        ]);
        const verdict = await receiveWith(h.db, pack, tip);
        expect(verdict).toEqual({ accepted: true });
      } finally {
        restore();
      }

      // The foreign row kept its status, its end time, and its anchor.
      const [foreign] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-foreign"));
      expect(foreign?.status).toBe("running");
      expect(foreign?.endedAt).toBeNull();
      expect(foreign?.anchorRunId).toBe(FOREIGN_DEPLOYMENT);

      // The boundary violation surfaced loudly, naming the run and the
      // deployment that tried to settle it.
      expect(errors).toHaveLength(1);
      expect(errors[0]).toContain("run-foreign");
      expect(errors[0]).toContain(DEPLOYMENT);
    });

    test("markTerminal flips a running run once and is a no-op thereafter", async () => {
      // Direct store test of the `status = 'running'` guard -- the property the
      // pack-receive seam relies on for idempotency. This is the test that dies
      // if the guard is removed: a second flip on an already-completed row must
      // match nothing and mutate nothing.
      await seedWorkflowRun(h.db, {
        id: "run-guard",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
      });
      const store = createWorkflowRunStore(h.db);

      const endedAt = new Date();
      const won = await store.markTerminal("run-guard", "completed", endedAt);
      expect(won).not.toBeNull();
      expect(won?.status).toBe("completed");
      expect(won?.endedAt).toEqual(endedAt);

      const [afterFirst] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-guard"));
      const settledEndedAt = afterFirst?.endedAt ?? null;
      expect(settledEndedAt).not.toBeNull();

      // A second flip -- with a DIFFERENT status and a later timestamp -- must
      // find no running row, return null, and leave the settled row untouched.
      const secondEndedAt = new Date(endedAt.getTime() + 60_000);
      const again = await store.markTerminal(
        "run-guard",
        "failed",
        secondEndedAt,
      );
      expect(again).toBeNull();

      const [afterSecond] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-guard"));
      expect(afterSecond?.status).toBe("completed");
      expect(afterSecond?.endedAt ?? null).toEqual(settledEndedAt);
    });

    test("a terminal run stays terminal against a later anchor or create on its id", async () => {
      // Once a run is settled terminal, no later reservation attempt on the
      // same id may resurrect it. `markTerminal`
      // flips the row; a following `anchorWithPrincipal` (guarded on
      // status='deployed') updates zero rows, and `createIfAbsent` (guarded on
      // the id conflict) returns null. The row must remain terminal throughout.
      await seedWorkflowRun(h.db, {
        id: "run-terminal-guard",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        status: "deployed",
      });
      await seedPrincipal(h.db, {
        id: "prn-terminal-guard",
        tenantId: TENANT,
        kind: "workflow",
        refId: "run-terminal-guard",
        status: "active",
      });
      const store = createWorkflowRunStore(h.db);

      // The seeded run's definition id, carried through the anchor attempt so it
      // is a well-formed insert even though the row already exists.
      const [seeded] = await h.db
        .select({ definitionId: workflowRun.definitionId })
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-terminal-guard"));
      const seededDefinitionId = seeded?.definitionId ?? "";

      const endedAt = new Date();
      const settled = await store.markTerminal(
        "run-terminal-guard",
        "completed",
        endedAt,
      );
      expect(settled?.status).toBe("completed");

      // A later anchor attempt (the shape a first-fire trigger uses) must not
      // flip the terminal row back to running.
      const linked = await store.anchorWithPrincipal({
        id: "run-terminal-guard",
        anchorRunId: DEPLOYMENT,
        definitionId: seededDefinitionId,
        tenantId: TENANT,
        principalId: "prn-terminal-guard",
        status: "running",
      });
      expect(linked).toBe(false);

      // A later createIfAbsent on the same id is a no-op: the row exists.
      const created = await store.createIfAbsent({
        id: "run-terminal-guard",
        anchorRunId: DEPLOYMENT,
        definitionId: seededDefinitionId,
        tenantId: TENANT,
        status: "running",
      });
      expect(created).toBeNull();

      const [row] = await h.db
        .select()
        .from(workflowRun)
        .where(eq(workflowRun.id, "run-terminal-guard"));
      expect(row?.status).toBe("completed");
      expect(row?.endedAt).not.toBeNull();
    });

    test("markTerminal settles a deployed run torn down before its first trigger", async () => {
      // A deployment can be torn down while still in its "deployed" (pre-
      // trigger) window. The live-status guard must accept "deployed" so the
      // teardown settles the anchor instead of leaving it live forever.
      await seedWorkflowRun(h.db, {
        id: "run-deployed",
        anchorRunId: DEPLOYMENT,
        tenantId: TENANT,
        status: "deployed",
      });
      const store = createWorkflowRunStore(h.db);

      const endedAt = new Date();
      const won = await store.markTerminal(
        "run-deployed",
        "cancelled",
        endedAt,
      );
      expect(won).not.toBeNull();
      expect(won?.status).toBe("cancelled");
      expect(won?.endedAt).toEqual(endedAt);
    });

    test("a receive that fails before reaching Git clears its pending projection", async () => {
      const failLockDb = new Proxy(h.db, {
        get(target, prop, receiver) {
          if (prop === "transaction")
            return (): never => {
              throw new Error("injected lock failure");
            };
          return Reflect.get(target, prop, receiver);
        },
      });
      const { pack, tip } = await buildPack([
        { runId: DEPLOYMENT, terminalType: "RunCompleted" },
      ]);
      expect(await receiveWith(failLockDb, pack, tip)).toEqual({
        accepted: false,
        reason: "unavailable",
      });
      expect(await h.db.select().from(workflowPendingProjection)).toEqual([]);
    });

    test("a failed flip for one run does not block the batch or the ack", async () => {
      // The regression that proves the withdrawn crash-window is closed: with
      // two newly-terminal runs in one pack, if ONE run's DB flip throws,
      // (a) the pack is still acked (verdict accepted), and (b) the OTHER run is
      // still flipped and its principal deactivated. A throw that escaped the
      // per-run loop would drop the ack and abort the batch.
      //
      // The kind handler's run-enumeration order is not contractually fixed, so
      // the injected failure targets whichever run the seam happens to process
      // first; the assertions below are order-agnostic (exactly one run stuck,
      // exactly one flipped).
      for (const runId of ["run-a", "run-b"]) {
        await seedPrincipal(h.db, {
          id: `prn-${runId}`,
          tenantId: TENANT,
          kind: "workflow",
          refId: runId,
          status: "active",
        });
        await seedWorkflowRun(h.db, {
          id: runId,
          anchorRunId: DEPLOYMENT,
          tenantId: TENANT,
          principalId: `prn-${runId}`,
        });
      }

      // The first transaction fences pack ingestion under the allocation lock.
      // Throw from the following transaction, which is the first terminal-row
      // projection, then let the second run's projection commit normally.
      let transactionCalls = 0;
      const failFirstTxDb = new Proxy(h.db, {
        get(target, prop, receiver) {
          if (prop === "transaction") {
            return (
              ...args: Parameters<DB["db"]["transaction"]>
            ): ReturnType<DB["db"]["transaction"]> => {
              transactionCalls += 1;
              if (transactionCalls === 2) {
                throw new Error("injected terminal-flip failure");
              }
              return target.transaction(...args);
            };
          }
          return Reflect.get(target, prop, receiver);
        },
      });

      const { pack, tip } = await buildPack([
        { runId: "run-a", terminalType: "RunCompleted" },
        { runId: "run-b", terminalType: "RunCompleted" },
      ]);
      const repoStore = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("wfr-failed-flip-"),
        signingKey,
      });
      const verdict = await receiveWith(failFirstTxDb, pack, tip, repoStore);

      // The pack was acked despite the mid-loop throw.
      expect(verdict).toEqual({ accepted: true });
      // Ingestion and both run projections were attempted. With no deliveries
      // outstanding, delivery projection needs no write transaction.
      expect(transactionCalls).toBe(3);

      const runs = await h.db.select().from(workflowRun);
      const principals = await h.db.select().from(principal);
      const statusById = new Map(runs.map((r) => [r.id, r.status]));
      const principalStatusById = new Map(
        principals.map((p) => [p.id, p.status]),
      );

      // Exactly one run was left running (the injected failure) and exactly one
      // flipped to completed (the sibling the loop still processed).
      const runStatuses = [
        statusById.get("run-a"),
        statusById.get("run-b"),
      ].sort();
      expect(runStatuses).toEqual(["completed", "running"]);

      // The stuck run's principal stays active; the flipped run's is
      // deactivated. They move in lockstep with their run, whichever order the
      // seam processed them in.
      for (const runId of ["run-a", "run-b"]) {
        if (statusById.get(runId) === "completed") {
          expect(principalStatusById.get(`prn-${runId}`)).toBe("deactivated");
        } else {
          expect(principalStatusById.get(`prn-${runId}`)).toBe("active");
        }
      }

      // The failed flip left a durable record, and recovery settles the stuck
      // run from the accepted history instead of a manual flip.
      expect(await h.db.select().from(workflowPendingProjection)).toHaveLength(
        1,
      );
      const lifecycle = createWorkflowLifecycleService({
        standbyRouter: NO_STANDBY_ROUTER,
        retentionRouter: {
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          getRetentionCandidates: () => [],
          holdsAllocatedBinding: () => true,
          getAllocationRetention: () => "kept",
          retainAllocation: async () => "kept",
          stopTerminalAllocation: async () => undefined,
        },
        db: h.db,
        historyReceives: createWorkflowHistoryReceiveTracker(),
        dispatchProjection: NO_DISPATCH_RECOVERY,
        runReader: createWorkflowRunReader(repoStore.repoStore),
      });
      expect(await lifecycle.releaseCapacity(TENANT, DEPLOYMENT)).toBe("live");
      const recovered = await h.db
        .select({ id: workflowRun.id, status: workflowRun.status })
        .from(workflowRun)
        .where(inArray(workflowRun.id, ["run-a", "run-b"]));
      expect(recovered.map((row) => row.status)).toEqual([
        "completed",
        "completed",
      ]);
      const runPrincipals = await h.db
        .select({ status: principal.status })
        .from(principal)
        .where(inArray(principal.id, ["prn-run-a", "prn-run-b"]));
      expect(runPrincipals.map((row) => row.status)).toEqual([
        "deactivated",
        "deactivated",
      ]);
      expect(await h.db.select().from(workflowPendingProjection)).toEqual([]);
    });
  },
);
