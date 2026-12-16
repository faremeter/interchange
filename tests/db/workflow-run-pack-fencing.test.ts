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
import {
  sidecarAllocation,
  workflowPendingProjection,
  workflowRun,
} from "@intx/db/schema";
import { WORKFLOW_HISTORY_WAIT_MS } from "@intx/db";
import {
  createWorkflowHistoryReceiveTracker,
  createAgentRepoStore,
  createHubSessionLookups,
  encodeCombinedEventLog,
  IncorrectOldValueError,
  WORKFLOW_RUN_EVENTS_FILE,
  WORKFLOW_RUN_RUNS_PREFIX,
  RepoRemovedDuringReceiveError,
  CheckedTipMovedError,
  type AgentRepoStore,
  type NewlyTerminalRun,
  type PackCommitResult,
} from "@intx/hub-sessions";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import { seedTenants, seedWorkflowRun } from "@intx/test-harness/seed";
import type { KeyPair } from "@intx/types/key-pair";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import { applyWorkflowRunPack } from "../hub-agent/lib/deploy-flow-env";
import {
  buildWorkflowRunLine,
  dbWithFailingCommit,
  type WorkflowRunLine,
} from "./workflow-run-pack-test-helpers";
import {
  createNodeStorageRuntime,
  PackReadFaultError,
} from "@intx/storage-isogit/node";

const TENANT_ID = "tnt-pack-fence";
const ANCHOR_RUN_ID = "dep-pack-fence";
const ANCHOR_ADDRESS = "run_pack_fence@tenant.example";
const ALLOCATION_ID = "alloc-pack-fence";
const WORKFLOW_RUN_REPO_ID = workflowRunRepoIdForAddress(ANCHOR_ADDRESS).id;
const WORKFLOW_RUN_REPO = {
  kind: "workflow-run",
  id: WORKFLOW_RUN_REPO_ID,
} as const;
const WORKFLOW_RUN_REF = "refs/heads/events";
// The run-event ref, for the tests that push real packs of run history.
const RUN_EVENTS_REF = "refs/heads/main";
const MANIFEST_DIGEST = "1".repeat(64);

type PrepareWorkflowRunPack = AgentRepoStore["prepareWorkflowRunPack"];

// A prepared receive whose `commit()` is the test's, for the tests that
// exercise only the locking around it.
function preparedWith(
  commit: () => Promise<PackCommitResult>,
): PrepareWorkflowRunPack {
  return async () => ({
    dispatchEvidence: { consumed: [], accepted: [] },
    commit,
    discard: () => Promise.resolve(),
  });
}

const appliedNothing: PackCommitResult = {
  kind: "applied",
  findingsPartial: false,
  newlyTerminalRuns: [],
  approvalWaitChanges: [],
};

describe.skipIf(!harnessDbEnvAvailable())(
  "workflow-run pack allocation fencing (real DB)",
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
      await seedTenants(h.db, [{ id: TENANT_ID }]);
      await seedWorkflowRun(h.db, {
        id: ANCHOR_RUN_ID,
        anchorRunId: ANCHOR_RUN_ID,
        tenantId: TENANT_ID,
        address: ANCHOR_ADDRESS,
      });
      await h.db.insert(sidecarAllocation).values({
        id: ALLOCATION_ID,
        anchorRunId: ANCHOR_RUN_ID,
        tenantId: TENANT_ID,
        provisionerId: "test-provisioner",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "test-provisioner:pack-fence",
        adapterManifestDigest: MANIFEST_DIGEST,
        maxDisconnectedMs: 900_000,
        status: "allocated",
        generation: 1,
        ensureAcceptedGeneration: 1,
      });
    });

    afterEach(async () => {
      for (const dir of tempDirs.splice(0)) {
        await fs.promises
          .rm(dir, { recursive: true, force: true })
          .catch((_error) => {
            // Best-effort test cleanup.
          });
      }
    });

    async function makeTempDir(prefix: string): Promise<string> {
      const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
      tempDirs.push(dir);
      return dir;
    }

    // A real repo store whose `prepareWorkflowRunPack` is replaced when the
    // test passes `prepare`. `prepare` gets the real store, so it can wrap
    // the real call.
    async function createRepoStore(
      prepare?: (real: AgentRepoStore) => PrepareWorkflowRunPack,
    ): Promise<AgentRepoStore> {
      const real = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir: await makeTempDir("workflow-run-pack-fence-"),
        signingKey,
      });
      return prepare === undefined
        ? real
        : { ...real, prepareWorkflowRunPack: prepare(real) };
    }

    function createLookups(
      agentRepoStore: AgentRepoStore,
      historyReceives = createWorkflowHistoryReceiveTracker(),
      db: TestDb["db"] = h.db,
    ) {
      return createHubSessionLookups({
        db,
        agentRepoStore,
        historyReceives,
      });
    }

    async function receivePack(
      lookups: ReturnType<typeof createLookups>,
      push: {
        pack: Uint8Array;
        ref: string;
        commitSha: string;
        oldSha: string | null;
        generation?: number;
      } = {
        pack: new Uint8Array(),
        ref: WORKFLOW_RUN_REF,
        commitSha: "pack-tip",
        oldSha: null,
      },
    ) {
      return lookups.receiveWorkflowRunPack(
        WORKFLOW_RUN_REPO,
        push.pack,
        push.ref,
        push.commitSha,
        push.oldSha,
        {
          kind: "allocated",
          agentAddress: ANCHOR_ADDRESS,
          allocationId: ALLOCATION_ID,
          anchorRunId: ANCHOR_RUN_ID,
          generation: push.generation ?? 1,
        },
      );
    }

    async function runLine(
      steps: Parameters<typeof buildWorkflowRunLine>[2],
    ): Promise<WorkflowRunLine> {
      return buildWorkflowRunLine(
        await makeTempDir("workflow-run-pack-fence-src-"),
        RUN_EVENTS_REF,
        steps,
      );
    }

    function commitAt(line: WorkflowRunLine, index: number): string {
      const sha = line.commits[index];
      if (sha === undefined) throw new Error(`no commit ${String(index)}`);
      return sha;
    }

    // A push of the line up to `index` that names the commit before it, or
    // none for the first commit, as its old tip.
    async function pushOf(line: WorkflowRunLine, index: number) {
      const commitSha = commitAt(line, index);
      return {
        pack: await line.packAt(commitSha),
        ref: RUN_EVENTS_REF,
        commitSha,
        oldSha: index === 0 ? null : commitAt(line, index - 1),
      };
    }

    function repoDirOf(agentRepoStore: AgentRepoStore): string {
      return agentRepoStore.repoStore.getRepoDir(WORKFLOW_RUN_REPO);
    }

    async function refTip(agentRepoStore: AgentRepoStore): Promise<string> {
      return git.resolveRef({
        fs,
        dir: repoDirOf(agentRepoStore),
        ref: RUN_EVENTS_REF,
      });
    }

    async function publishedPacks(
      agentRepoStore: AgentRepoStore,
    ): Promise<string[]> {
      const entries = await fs.promises.readdir(
        path.join(repoDirOf(agentRepoStore), ".git", "objects", "pack"),
      );
      return entries.filter((entry) => entry.endsWith(".pack")).sort();
    }

    async function holdsLoose(
      agentRepoStore: AgentRepoStore,
      oid: string,
    ): Promise<boolean> {
      return fs.promises
        .access(
          path.join(
            repoDirOf(agentRepoStore),
            ".git",
            "objects",
            oid.slice(0, 2),
            oid.slice(2),
          ),
        )
        .then(
          () => true,
          () => false,
        );
    }

    async function stagedEntries(
      agentRepoStore: AgentRepoStore,
    ): Promise<string[]> {
      return fs.promises
        .readdir(
          path.join(
            repoDirOf(agentRepoStore),
            ".git",
            "objects",
            "pack-staging",
          ),
        )
        .catch(() => []);
    }

    async function pendingRows() {
      return h.db
        .select({ anchorRunId: workflowPendingProjection.anchorRunId })
        .from(workflowPendingProjection);
    }

    // Lock the allocation row from another connection and release it at
    // once. The await returns only once the lock is granted, so a receive
    // that holds the row makes this hang until the runner's budget fails
    // the test.
    async function lockAllocationRow(): Promise<void> {
      await h.db.transaction(async (tx) => {
        await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, ALLOCATION_ID))
          .for("update");
      });
    }

    async function releaseAllocation(): Promise<void> {
      await h.db
        .update(sidecarAllocation)
        .set({
          status: "releasing",
          generation: 2,
          ensureAcceptedGeneration: null,
        })
        .where(eq(sidecarAllocation.id, ALLOCATION_ID));
    }

    // A wrapper of the real prepare that stops each call it gates after the
    // pack is staged and validated, before the hub sees the result. `gate`
    // maps a pack tip to the promise that call waits on; `ready` resolves
    // per tip once that call is paused. Every commit result is recorded.
    function pausingPrepare(
      gates: Map<string, Promise<unknown>>,
      ready: Map<string, PromiseWithResolvers<boolean>>,
      commits: PackCommitResult[],
    ): (real: AgentRepoStore) => PrepareWorkflowRunPack {
      return (real) =>
        async (...args) => {
          const prepared = await real.prepareWorkflowRunPack(...args);
          const tip = args[3];
          const gate = gates.get(tip);
          if (gate !== undefined) {
            ready.get(tip)?.resolve(true);
            await gate;
          }
          return {
            dispatchEvidence: prepared.dispatchEvidence,
            commit: async () => {
              const result = await prepared.commit();
              commits.push(result);
              return result;
            },
            discard: prepared.discard,
          };
        };
    }
    // The concrete postgres transaction the harness hands to a `transaction`
    // callback, so raw `tx.execute` keeps its typed rows.
    type HarnessTx = Parameters<Parameters<TestDb["db"]["transaction"]>[0]>[0];

    async function getBackendPid(tx: HarnessTx): Promise<number> {
      const rows = await tx.execute(
        sql`select pg_backend_pid()::integer as pid`,
      );
      const pid = rows[0]?.["pid"];
      if (typeof pid !== "number") {
        throw new Error(`Expected numeric PostgreSQL backend pid, got ${pid}`);
      }
      return pid;
    }

    // Report whether `promise` has settled, without consuming it. The lock
    // waits below watch for a state that only exists while the other side is
    // still in flight, so that side settling is the signal that the state will
    // never appear -- which is exactly the fencing regression each test pins.
    // Both outcomes are handled here, so this second handler cannot turn a
    // rejection the test still awaits into an unhandled one.
    function settleReporter(promise: Promise<unknown>): () => boolean {
      let settled = false;
      const mark = (): void => {
        settled = true;
      };
      void promise.then(mark, mark);
      return () => settled;
    }

    // Wait until backend `pid` is blocked by another backend. The lock state
    // lives in PostgreSQL, not in this process, so a query is the only way to
    // read it; the 10ms is the interval between reads and decides nothing,
    // because the loop ends on observed state rather than on a budget. The
    // block persists until the caller releases the holder, so a slow poll
    // cannot sample past it.
    async function waitForBlockedBackend(
      pid: number,
      blockedSideSettled: () => boolean,
    ): Promise<void> {
      for (;;) {
        const rows = await h.db.execute(
          sql`select cardinality(pg_blocking_pids(${pid})) > 0 as blocked`,
        );
        if (rows[0]?.["blocked"] === true) return;
        if (blockedSideSettled()) {
          throw new Error(
            `PostgreSQL backend ${pid} finished without ever blocking`,
          );
        }
        await Bun.sleep(10);
      }
    }

    // The mirror of the above: wait until SOME backend is blocked by `pid`.
    // Same deadline-free loop, same release ordering.
    async function waitForBackendBlockedBy(
      pid: number,
      blockedSideSettled: () => boolean,
    ): Promise<void> {
      for (;;) {
        const rows = await h.db.execute(sql`
          select exists (
            select 1
            from pg_stat_activity activity
            where ${pid} = any(pg_blocking_pids(activity.pid))
          ) as blocked
        `);
        if (rows[0]?.["blocked"] === true) return;
        if (blockedSideSettled()) {
          throw new Error(
            `No PostgreSQL backend became blocked by backend ${pid}`,
          );
        }
        await Bun.sleep(10);
      }
    }

    test("release waits until an accepted pack finishes advancing the ref", async () => {
      const packEntered = Promise.withResolvers<boolean>();
      const releasePack = Promise.withResolvers<boolean>();
      const agentRepoStore = await createRepoStore(() =>
        preparedWith(async () => {
          packEntered.resolve(true);
          await releasePack.promise;
          return appliedNothing;
        }),
      );

      const receivePromise = receivePack(createLookups(agentRepoStore));
      await packEntered.promise;

      const releaseStarted = Promise.withResolvers<number>();
      const releasePromise = h.db.transaction(async (tx) => {
        releaseStarted.resolve(await getBackendPid(tx));
        const [updated] = await tx
          .update(sidecarAllocation)
          .set({
            status: "releasing",
            generation: 2,
            ensureAcceptedGeneration: null,
          })
          .where(eq(sidecarAllocation.id, ALLOCATION_ID))
          .returning();
        return updated;
      });

      try {
        await waitForBlockedBackend(
          await releaseStarted.promise,
          settleReporter(releasePromise),
        );
      } finally {
        releasePack.resolve(true);
      }

      expect(await receivePromise).toEqual({ accepted: true });
      expect((await releasePromise)?.generation).toBe(2);
    });

    test("an old pack waits for release and is rejected at the new generation", async () => {
      let commitCalls = 0;
      const agentRepoStore = await createRepoStore(() =>
        preparedWith(async () => {
          commitCalls += 1;
          return appliedNothing;
        }),
      );
      const releaseHolding = Promise.withResolvers<number>();
      const finishRelease = Promise.withResolvers<boolean>();
      const releasePromise = h.db.transaction(async (tx) => {
        await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, ALLOCATION_ID))
          .limit(1)
          .for("update");
        await tx
          .update(sidecarAllocation)
          .set({
            status: "releasing",
            generation: 2,
            ensureAcceptedGeneration: null,
          })
          .where(eq(sidecarAllocation.id, ALLOCATION_ID));
        releaseHolding.resolve(await getBackendPid(tx));
        await finishRelease.promise;
      });

      const releasePid = await releaseHolding.promise;
      const receivePromise = receivePack(createLookups(agentRepoStore));
      try {
        await waitForBackendBlockedBy(
          releasePid,
          settleReporter(receivePromise),
        );
      } finally {
        finishRelease.resolve(true);
      }

      await releasePromise;
      expect(await receivePromise).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      expect(commitCalls).toBe(0);
      expect(await pendingRows()).toEqual([]);
    });

    test("a receive that fails after it may have advanced Git keeps its pending projection", async () => {
      const agentRepoStore = await createRepoStore(() =>
        preparedWith(async () => {
          throw new Error("ref-update listener failed");
        }),
      );
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "corrupt",
      });
      expect(await pendingRows()).toEqual([{ anchorRunId: ANCHOR_RUN_ID }]);
      // The failure preceded any Git write, so the repository must already
      // exist for recovery to read it as never advanced, not as lost.
      expect(fs.existsSync(path.join(repoDirOf(agentRepoStore), ".git"))).toBe(
        true,
      );
    });

    test("a pack waiting behind a recorded stop is rejected", async () => {
      let commitCalls = 0;
      const agentRepoStore = await createRepoStore(() =>
        preparedWith(async () => {
          commitCalls += 1;
          return appliedNothing;
        }),
      );
      const stopHolding = Promise.withResolvers<number>();
      const releaseStop = Promise.withResolvers<boolean>();
      const stopPromise = h.db.transaction(async (tx) => {
        await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, ALLOCATION_ID))
          .limit(1)
          .for("update");
        await tx
          .update(workflowRun)
          .set({ status: "cancelled", endedAt: new Date() })
          .where(eq(workflowRun.id, ANCHOR_RUN_ID));
        stopHolding.resolve(await getBackendPid(tx));
        await releaseStop.promise;
      });

      const stopPid = await stopHolding.promise;
      const receivePromise = receivePack(createLookups(agentRepoStore));
      try {
        await waitForBackendBlockedBy(stopPid, settleReporter(receivePromise));
      } finally {
        releaseStop.resolve(true);
      }

      await stopPromise;
      expect(await receivePromise).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      expect(commitCalls).toBe(0);
      expect(await pendingRows()).toEqual([]);
    });

    test("a receive paused in validation holds no allocation lock and does not hold off another receive", async () => {
      const line = await runLine([[{ runId: "run-a" }], [{ runId: "run-b" }]]);
      const tipA = commitAt(line, 0);
      const tipB = commitAt(line, 1);
      const gateA = Promise.withResolvers<boolean>();
      const readyA = Promise.withResolvers<boolean>();
      const commits: PackCommitResult[] = [];
      const agentRepoStore = await createRepoStore(
        pausingPrepare(
          new Map([[tipA, gateA.promise]]),
          new Map([[tipA, readyA]]),
          commits,
        ),
      );
      const lookups = createLookups(agentRepoStore);

      const receiveA = receivePack(lookups, await pushOf(line, 0));
      try {
        await readyA.promise;
        await lockAllocationRow();
        // A resend of the line, as after a reconnect while A was in
        // flight, names the unborn tip the sender last saw, as A did.
        expect(
          await receivePack(lookups, {
            ...(await pushOf(line, 1)),
            oldSha: null,
          }),
        ).toEqual({
          accepted: true,
        });
        expect(await refTip(agentRepoStore)).toBe(tipB);
        await lockAllocationRow();
      } finally {
        gateA.resolve(true);
      }

      // B created the ref while A waited, so A's compare-and-set fails and
      // names B's tip.
      expect(await receiveA).toEqual({
        accepted: false,
        reason: "reference_already_exists",
        refTip: tipB,
      });
      expect(await refTip(agentRepoStore)).toBe(tipB);
      expect(commits.map(({ kind }) => kind)).toEqual(["applied"]);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    test("a release while a pack validates rejects the pack, moves no ref and leaves nothing staged", async () => {
      const line = await runLine([[{ runId: "run-a" }], [{ runId: "run-b" }]]);
      const seeded = commitAt(line, 0);
      const tip = commitAt(line, 1);
      const gate = Promise.withResolvers<boolean>();
      const ready = Promise.withResolvers<boolean>();
      const commits: PackCommitResult[] = [];
      const agentRepoStore = await createRepoStore(
        pausingPrepare(
          new Map([[tip, gate.promise]]),
          new Map([[tip, ready]]),
          commits,
        ),
      );
      await agentRepoStore.repoStore.initRepo(WORKFLOW_RUN_REPO);
      await applyWorkflowRunPack(
        agentRepoStore,
        WORKFLOW_RUN_REPO,
        await line.packAt(seeded),
        RUN_EVENTS_REF,
        seeded,
      );
      // The seed went through the same wrapper; only the receive's own
      // commit counts below.
      commits.splice(0);

      const receive = receivePack(
        createLookups(agentRepoStore),
        await pushOf(line, 1),
      );
      try {
        await ready.promise;
        await releaseAllocation();
      } finally {
        gate.resolve(true);
      }

      expect(await receive).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      expect(commits).toEqual([]);
      expect(await refTip(agentRepoStore)).toBe(seeded);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    test("a stale-generation source is rejected before any Git work", async () => {
      let prepareCalls = 0;
      const agentRepoStore = await createRepoStore(
        (real) =>
          async (...args) => {
            prepareCalls += 1;
            return real.prepareWorkflowRunPack(...args);
          },
      );
      const line = await runLine([[{ runId: "run-a" }]]);

      expect(
        await receivePack(createLookups(agentRepoStore), {
          ...(await pushOf(line, 0)),
          generation: 0,
        }),
      ).toEqual({ accepted: false, reason: "path_violation" });
      expect(prepareCalls).toBe(0);
      expect(fs.existsSync(repoDirOf(agentRepoStore))).toBe(false);
      expect(await pendingRows()).toEqual([]);
    });

    test("a re-push of the tip the Hub holds is rejected as incorrect_old_value with the Hub's tip and clears its pending row", async () => {
      let commitCalls = 0;
      const agentRepoStore = await createRepoStore(
        (real) =>
          async (...args) => {
            const prepared = await real.prepareWorkflowRunPack(...args);
            return {
              ...prepared,
              commit: () => {
                commitCalls += 1;
                return prepared.commit();
              },
            };
          },
      );
      const tracker = createWorkflowHistoryReceiveTracker();
      const begun: string[] = [];
      const lookups = createLookups(agentRepoStore, {
        ...tracker,
        begin: (id) => {
          begun.push(id);
          tracker.begin(id);
        },
      });
      const line = await runLine([[{ runId: "run-a" }], [{ runId: "run-b" }]]);
      const push = await pushOf(line, 1);

      expect(await receivePack(lookups, await pushOf(line, 0))).toEqual({
        accepted: true,
      });
      expect(await receivePack(lookups, push)).toEqual({ accepted: true });
      // A resend after a lost ack names the old tip the first send named.
      expect(await receivePack(lookups, push)).toEqual({
        accepted: false,
        reason: "incorrect_old_value",
        refTip: push.commitSha,
      });
      expect(commitCalls).toBe(3);
      expect(begun).toHaveLength(3);
      expect(await refTip(agentRepoStore)).toBe(push.commitSha);
      expect(await pendingRows()).toEqual([]);
    });

    test("a push whose old tip is its own tip and the Hub's tip is accepted, settles no runs, and leaves no pending row", async () => {
      const commits: PackCommitResult[] = [];
      const agentRepoStore = await createRepoStore(
        (real) =>
          async (...args) => {
            const prepared = await real.prepareWorkflowRunPack(...args);
            return {
              ...prepared,
              commit: async () => {
                const result = await prepared.commit();
                commits.push(result);
                return result;
              },
            };
          },
      );
      const lookups = createLookups(agentRepoStore);
      const line = await runLine([[{ runId: "run-a" }]]);
      const push = await pushOf(line, 0);

      expect(await receivePack(lookups, push)).toEqual({ accepted: true });
      expect(
        await receivePack(lookups, { ...push, oldSha: push.commitSha }),
      ).toEqual({ accepted: true });
      expect(commits).toHaveLength(2);
      expect(commits[1]).toEqual({
        kind: "applied",
        findingsPartial: false,
        newlyTerminalRuns: [],
        approvalWaitChanges: [],
      });
      expect(await refTip(agentRepoStore)).toBe(push.commitSha);
      expect(await pendingRows()).toEqual([]);
    });

    // A line that ends the anchor run, then folds its events, as the sidecar
    // does once the run has ended: the fold always reaches the Hub after the
    // pack that ended the anchor. The Hub has accepted the end, so the
    // deployment's history drains.
    async function endAnchorThenFold() {
      const agentRepoStore = await createRepoStore();
      const lookups = createLookups(agentRepoStore);
      const srcDir = await makeTempDir("workflow-run-pack-fence-src-");
      const line = await buildWorkflowRunLine(srcDir, RUN_EVENTS_REF, [
        [{ runId: ANCHOR_RUN_ID }],
        [{ runId: ANCHOR_RUN_ID, terminalType: "RunCompleted" }],
      ]);
      const terminal = commitAt(line, 1);

      const eventsDir = `${WORKFLOW_RUN_RUNS_PREFIX}/${ANCHOR_RUN_ID}/events`;
      const eventFiles = ["0.json", "1.json"].map(
        (name) => `${eventsDir}/${name}`,
      );
      const blobs = await Promise.all(
        eventFiles.map((rel) => fs.promises.readFile(path.join(srcDir, rel))),
      );
      const combined = `${WORKFLOW_RUN_RUNS_PREFIX}/${ANCHOR_RUN_ID}/${WORKFLOW_RUN_EVENTS_FILE}`;
      await fs.promises.writeFile(
        path.join(srcDir, combined),
        encodeCombinedEventLog(blobs),
      );
      await git.add({ fs, dir: srcDir, filepath: combined });
      for (const rel of eventFiles) {
        await git.remove({ fs, dir: srcDir, filepath: rel });
        await fs.promises.rm(path.join(srcDir, rel));
      }
      const fold = await git.commit({
        fs,
        dir: srcDir,
        message: `compact run ${ANCHOR_RUN_ID} events`,
        author: {
          name: "probe",
          email: "probe@example.com",
          timestamp: 0,
          timezoneOffset: 0,
        },
        parent: [terminal],
        ref: RUN_EVENTS_REF,
      });

      expect(
        await receivePack(lookups, {
          pack: await line.packAt(terminal),
          ref: RUN_EVENTS_REF,
          commitSha: terminal,
          oldSha: null,
        }),
      ).toEqual({ accepted: true });
      const foldPush = {
        pack: await line.packAt(fold),
        ref: RUN_EVENTS_REF,
        commitSha: fold,
        oldSha: terminal,
      };
      return { agentRepoStore, lookups, terminal, fold, foldPush };
    }

    const allocatedSource = {
      kind: "allocated",
      agentAddress: ANCHOR_ADDRESS,
      allocationId: ALLOCATION_ID,
      anchorRunId: ANCHOR_RUN_ID,
      generation: 1,
    } as const;

    async function drainingRow() {
      const [row] = await h.db
        .select({
          generation: sidecarAllocation.historyDrainingGeneration,
          closed: sidecarAllocation.historyClosedGeneration,
        })
        .from(sidecarAllocation)
        .where(eq(sidecarAllocation.id, ALLOCATION_ID));
      return row;
    }

    async function drainBegan(msAgo: number): Promise<void> {
      await h.db
        .update(sidecarAllocation)
        .set({ historyDrainingSince: new Date(Date.now() - msAgo) })
        .where(eq(sidecarAllocation.id, ALLOCATION_ID));
    }

    test("a fold pushed after the pack that ended the anchor run is accepted", async () => {
      const { agentRepoStore, lookups, fold, foldPush } =
        await endAnchorThenFold();
      const [anchor] = await h.db
        .select({ status: workflowRun.status })
        .from(workflowRun)
        .where(eq(workflowRun.id, ANCHOR_RUN_ID));
      expect(anchor?.status).toBe("completed");
      expect(await drainingRow()).toEqual({ generation: 1, closed: null });

      expect(await receivePack(lookups, foldPush)).toEqual({ accepted: true });
      expect(await refTip(agentRepoStore)).toBe(fold);
    });

    test("a source of another generation is refused while the history drains", async () => {
      const { lookups, foldPush } = await endAnchorThenFold();
      expect(
        await receivePack(lookups, { ...foldPush, generation: 2 }),
      ).toEqual({ accepted: false, reason: "path_violation" });
    });

    test("a worker whose tips match the Hub's closes the history, and a later pack is refused", async () => {
      const { lookups, terminal, foldPush } = await endAnchorThenFold();
      expect(
        await lookups.closeWorkflowRunHistory(allocatedSource, {
          [RUN_EVENTS_REF]: terminal,
          [WORKFLOW_RUN_REF]: null,
        }),
      ).toEqual({ closed: true });
      expect(await drainingRow()).toEqual({ generation: 1, closed: 1 });
      expect(await receivePack(lookups, foldPush)).toEqual({
        accepted: false,
        reason: "path_violation",
      });
    });

    test("the history stays open while the worker's tips differ, and closes once they match", async () => {
      const { lookups, fold, foldPush } = await endAnchorThenFold();
      const workerTips = { [RUN_EVENTS_REF]: fold, [WORKFLOW_RUN_REF]: null };
      expect(
        await lookups.closeWorkflowRunHistory(allocatedSource, workerTips),
      ).toEqual({
        closed: false,
        reason: expect.stringContaining(`${RUN_EVENTS_REF} is at`),
      });
      expect(await receivePack(lookups, foldPush)).toEqual({ accepted: true });
      expect(
        await lookups.closeWorkflowRunHistory(allocatedSource, workerTips),
      ).toEqual({ closed: true });
    });

    test.each([
      ["tips that differ", "differ"],
      ["no tips", "missing"],
    ] as const)(
      "a worker that reports %s closes the history only after the wait",
      async (_name, tips) => {
        const { lookups, fold } = await endAnchorThenFold();
        const workerTips =
          tips === "missing"
            ? undefined
            : { [RUN_EVENTS_REF]: fold, [WORKFLOW_RUN_REF]: null };
        await drainBegan(WORKFLOW_HISTORY_WAIT_MS - 5_000);
        expect(
          (await lookups.closeWorkflowRunHistory(allocatedSource, workerTips))
            .closed,
        ).toBe(false);
        await drainBegan(WORKFLOW_HISTORY_WAIT_MS + 1_000);
        expect(
          await lookups.closeWorkflowRunHistory(allocatedSource, workerTips),
        ).toEqual({ closed: true });
        expect(await drainingRow()).toEqual({ generation: 1, closed: 1 });
      },
    );

    test("a history nothing closed takes no pack once the wait has passed, though the copy stays allocated", async () => {
      const { lookups, foldPush } = await endAnchorThenFold();
      await drainBegan(WORKFLOW_HISTORY_WAIT_MS + 1_000);
      expect(await receivePack(lookups, foldPush)).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      const [allocation] = await h.db
        .select({ status: sidecarAllocation.status })
        .from(sidecarAllocation)
        .where(eq(sidecarAllocation.id, ALLOCATION_ID));
      expect(allocation?.status).toBe("allocated");
    });

    test("a drain cannot begin without its start time", async () => {
      const refused = await h.db
        .update(sidecarAllocation)
        .set({ historyDrainingGeneration: 1 })
        .where(eq(sidecarAllocation.id, ALLOCATION_ID))
        .then(
          () => undefined,
          (error: unknown) => error,
        );
      if (!(refused instanceof Error))
        throw new Error("the update without a start time was accepted");
      expect(String(refused.cause ?? refused)).toContain(
        "sidecar_allocation_history_drain_check",
      );
    });

    test("a closed history stays closed for a Hub that restarted", async () => {
      const { agentRepoStore, terminal } = await endAnchorThenFold();
      await createLookups(agentRepoStore).closeWorkflowRunHistory(
        allocatedSource,
        { [RUN_EVENTS_REF]: terminal, [WORKFLOW_RUN_REF]: null },
      );
      expect(
        await createLookups(agentRepoStore).closeWorkflowRunHistory(
          allocatedSource,
          undefined,
        ),
      ).toEqual({ closed: true });
    });

    test("a history the Hub closed while a receive validates rejects the receive", async () => {
      const line = await runLine([[{ runId: "run-a" }]]);
      const tip = commitAt(line, 0);
      const gate = Promise.withResolvers<boolean>();
      const ready = Promise.withResolvers<boolean>();
      const commits: PackCommitResult[] = [];
      const agentRepoStore = await createRepoStore(
        pausingPrepare(
          new Map([[tip, gate.promise]]),
          new Map([[tip, ready]]),
          commits,
        ),
      );
      const lookups = createLookups(agentRepoStore);
      const close = lookups.closeWorkflowRunHistory;

      const receive = receivePack(lookups, await pushOf(line, 0));
      let closing: Awaited<ReturnType<typeof close>>;
      try {
        await ready.promise;
        await h.db
          .update(workflowRun)
          .set({ status: "cancelled", endedAt: new Date() })
          .where(eq(workflowRun.id, ANCHOR_RUN_ID));
        closing = await close(
          {
            kind: "allocated",
            agentAddress: ANCHOR_ADDRESS,
            allocationId: ALLOCATION_ID,
            anchorRunId: ANCHOR_RUN_ID,
            generation: 1,
          },
          undefined,
        );
      } finally {
        gate.resolve(true);
      }

      // The Hub ended the run itself, so its history closed with the end. The
      // validating receive is not in flight yet, and its locked recheck then
      // finds the history closed.
      expect(closing).toEqual({ closed: true });
      expect(await receive).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      expect(commits).toEqual([]);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    // Each receive names the unborn tip as its old tip, so every receive
    // that commits after the first is refused with the first's tip. The
    // sender then pushes its line's tip again from that tip, unless it is
    // that tip.
    for (const { order, refused } of [
      { order: ["c", "a", "b"], refused: ["a", "b"] },
      { order: ["a", "c", "b"], refused: ["c", "b"] },
    ] as const) {
      test(`overlapping receives on one line that finish in the order ${order.join(", ")} project each terminal run once`, async () => {
        for (const runId of ["run-a", "run-b", "run-c"]) {
          await seedWorkflowRun(h.db, {
            id: runId,
            anchorRunId: ANCHOR_RUN_ID,
            tenantId: TENANT_ID,
          });
        }
        const line = await runLine([
          [{ runId: "run-a", terminalType: "RunCompleted" }],
          [{ runId: "run-b", terminalType: "RunFailed" }],
          [{ runId: "run-c", terminalType: "RunCompleted" }],
        ]);
        const indexOf = { a: 0, b: 1, c: 2 } as const;
        const gates = new Map<string, PromiseWithResolvers<boolean>>();
        const ready = new Map<string, PromiseWithResolvers<boolean>>();
        for (const index of [0, 1, 2]) {
          gates.set(commitAt(line, index), Promise.withResolvers<boolean>());
          ready.set(commitAt(line, index), Promise.withResolvers<boolean>());
        }
        const commits: PackCommitResult[] = [];
        const agentRepoStore = await createRepoStore(
          pausingPrepare(
            new Map([...gates].map(([tip, gate]) => [tip, gate.promise])),
            ready,
            commits,
          ),
        );
        await agentRepoStore.repoStore.initRepo(WORKFLOW_RUN_REPO);
        const lookups = createLookups(agentRepoStore);

        // Each push starts before any of them lands, so each names the
        // unborn tip the sender last saw, as a resend after a reconnect
        // does.
        const receives = new Map<string, ReturnType<typeof receivePack>>();
        for (const index of [0, 1, 2]) {
          receives.set(
            commitAt(line, index),
            receivePack(lookups, {
              ...(await pushOf(line, index)),
              oldSha: null,
            }),
          );
        }
        const verdicts: unknown[] = [];
        try {
          for (const signal of ready.values()) await signal.promise;
          for (const name of order) {
            const tip = commitAt(line, indexOf[name]);
            gates.get(tip)?.resolve(true);
            verdicts.push(await receives.get(tip));
          }
        } finally {
          for (const gate of gates.values()) gate.resolve(true);
          await Promise.all(receives.values());
        }

        const winnerTip = commitAt(line, indexOf[order[0]]);
        expect(verdicts).toEqual(
          order.map((name) =>
            refused.some((loser) => loser === name)
              ? {
                  accepted: false,
                  reason: "reference_already_exists",
                  refTip: winnerTip,
                }
              : { accepted: true },
          ),
        );
        expect(await refTip(agentRepoStore)).toBe(winnerTip);
        if (winnerTip !== commitAt(line, 2)) {
          expect(
            await receivePack(lookups, {
              ...(await pushOf(line, 2)),
              oldSha: winnerTip,
            }),
          ).toEqual({ accepted: true });
        }
        expect(await refTip(agentRepoStore)).toBe(commitAt(line, 2));
        const projected: NewlyTerminalRun[] = commits.flatMap(
          (result) => result.newlyTerminalRuns,
        );
        expect(projected.map(({ runId }) => runId).sort()).toEqual([
          "run-a",
          "run-b",
          "run-c",
        ]);
        expect(
          await h.db
            .select({ id: workflowRun.id, status: workflowRun.status })
            .from(workflowRun)
            .where(inArray(workflowRun.id, ["run-a", "run-b", "run-c"]))
            .orderBy(workflowRun.id),
        ).toEqual([
          { id: "run-a", status: "completed" },
          { id: "run-b", status: "failed" },
          { id: "run-c", status: "completed" },
        ]);
        expect(await pendingRows()).toEqual([]);
      });
    }

    // Two senders push different lines from one old tip, and both packs
    // validate before either commits. As in git's ref transaction, only
    // the first commit finds the ref at that old tip.
    for (const race of [
      {
        name: "two packs that fork from one tip",
        base: [[{ runId: "run-t" }]],
        first: [[{ runId: "run-x" }], [{ runId: "run-y" }]],
        second: [[{ runId: "run-z" }]],
        reason: "incorrect_old_value",
      },
      {
        name: "two creates of an unborn ref",
        base: [],
        first: [[{ runId: "run-x" }]],
        second: [[{ runId: "run-z" }]],
        reason: "reference_already_exists",
      },
    ] as const) {
      test(`of ${race.name}, the second to commit is rejected as ${race.reason} with the first's tip`, async () => {
        const winner = await runLine([...race.base, ...race.first]);
        const loser = await runLine([...race.base, ...race.second]);
        const oldSha =
          race.base.length === 0
            ? null
            : commitAt(winner, race.base.length - 1);
        if (oldSha !== null) {
          expect(commitAt(loser, race.base.length - 1)).toBe(oldSha);
        }
        const winnerTip = commitAt(winner, winner.commits.length - 1);
        const loserTip = commitAt(loser, loser.commits.length - 1);
        const gates = new Map([
          [winnerTip, Promise.withResolvers<boolean>()],
          [loserTip, Promise.withResolvers<boolean>()],
        ]);
        const ready = new Map([
          [winnerTip, Promise.withResolvers<boolean>()],
          [loserTip, Promise.withResolvers<boolean>()],
        ]);
        const commits: PackCommitResult[] = [];
        const agentRepoStore = await createRepoStore(
          pausingPrepare(
            new Map([...gates].map(([tip, gate]) => [tip, gate.promise])),
            ready,
            commits,
          ),
        );
        const lookups = createLookups(agentRepoStore);
        if (oldSha !== null) {
          expect(
            await receivePack(
              lookups,
              await pushOf(winner, race.base.length - 1),
            ),
          ).toEqual({ accepted: true });
        }

        const pushOn = async (line: WorkflowRunLine, tip: string) =>
          receivePack(lookups, {
            pack: await line.packAt(tip),
            ref: RUN_EVENTS_REF,
            commitSha: tip,
            oldSha,
          });
        const first = pushOn(winner, winnerTip);
        const second = pushOn(loser, loserTip);
        const verdicts: unknown[] = [];
        try {
          for (const signal of ready.values()) await signal.promise;
          gates.get(winnerTip)?.resolve(true);
          verdicts.push(await first);
          gates.get(loserTip)?.resolve(true);
          verdicts.push(await second);
        } finally {
          for (const gate of gates.values()) gate.resolve(true);
          await Promise.all([first, second]);
        }

        expect(verdicts).toEqual([
          { accepted: true },
          { accepted: false, reason: race.reason, refTip: winnerTip },
        ]);
        expect(await refTip(agentRepoStore)).toBe(winnerTip);
        const reachable = (
          await git.log({
            fs,
            dir: repoDirOf(agentRepoStore),
            ref: RUN_EVENTS_REF,
          })
        ).map(({ oid }) => oid);
        expect(reachable.toReversed()).toEqual(winner.commits);
        expect(await stagedEntries(agentRepoStore)).toEqual([]);
        expect(await pendingRows()).toEqual([]);
      });
    }

    test("a DB commit failure after the ref moved keeps the pack's objects and the pending projection", async () => {
      const line = await runLine([[{ runId: "run-a" }]]);
      const tip = commitAt(line, 0);
      const agentRepoStore = await createRepoStore();

      // The Hub failed, not the pack, so the sender may send it again.
      expect(
        await receivePack(
          createLookups(
            agentRepoStore,
            createWorkflowHistoryReceiveTracker(),
            dbWithFailingCommit(h.db),
          ),
          await pushOf(line, 0),
        ),
      ).toEqual({ accepted: false, reason: "unavailable" });
      expect(await refTip(agentRepoStore)).toBe(tip);
      expect(await publishedPacks(agentRepoStore)).toEqual([]);
      expect(await holdsLoose(agentRepoStore, tip)).toBe(true);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([{ anchorRunId: ANCHOR_RUN_ID }]);
      // Sent again once the Hub recovers, the pack is refused with the tip
      // Git holds already, which the sender adopts. Recovery settles the
      // runs from the pending row the first receive kept.
      expect(
        await receivePack(createLookups(agentRepoStore), await pushOf(line, 0)),
      ).toEqual({
        accepted: false,
        reason: "reference_already_exists",
        refTip: tip,
      });
      expect(await refTip(agentRepoStore)).toBe(tip);
      expect(await pendingRows()).toEqual([{ anchorRunId: ANCHOR_RUN_ID }]);
    });

    test("a failed deployment read is rejected as unavailable before any Git work", async () => {
      let prepareCalls = 0;
      const agentRepoStore = await createRepoStore(() => async () => {
        prepareCalls += 1;
        throw new Error("prepare must not run");
      });
      const failReadDb = new Proxy(h.db, {
        get(target, prop, receiver) {
          if (prop === "select")
            return (): never => {
              throw new Error("injected read failure");
            };
          return Reflect.get(target, prop, receiver);
        },
      });
      expect(
        await receivePack(
          createLookups(
            agentRepoStore,
            createWorkflowHistoryReceiveTracker(),
            failReadDb,
          ),
        ),
      ).toEqual({ accepted: false, reason: "unavailable" });
      expect(prepareCalls).toBe(0);
      expect(await pendingRows()).toEqual([]);
    });

    test("a failed allocation read is rejected as unavailable before any Git work", async () => {
      let prepareCalls = 0;
      const agentRepoStore = await createRepoStore(() => async () => {
        prepareCalls += 1;
        throw new Error("prepare must not run");
      });
      // The deployment read is the first select, the allocation read the
      // second.
      let selects = 0;
      const failSecondReadDb = new Proxy(h.db, {
        get(target, prop, receiver) {
          if (prop === "select") {
            selects += 1;
            if (selects === 2)
              return (): never => {
                throw new Error("injected allocation read failure");
              };
          }
          return Reflect.get(target, prop, receiver);
        },
      });
      expect(
        await receivePack(
          createLookups(
            agentRepoStore,
            createWorkflowHistoryReceiveTracker(),
            failSecondReadDb,
          ),
        ),
      ).toEqual({ accepted: false, reason: "unavailable" });
      expect(selects).toBe(2);
      expect(prepareCalls).toBe(0);
      expect(await pendingRows()).toEqual([]);
    });

    test("a repository the Hub cannot initialize is rejected as unavailable", async () => {
      const real = await createRepoStore();
      const agentRepoStore: AgentRepoStore = {
        ...real,
        repoStore: new Proxy(real.repoStore, {
          get(target, prop, receiver) {
            if (prop === "initRepo")
              return (): never => {
                throw new Error("injected disk failure");
              };
            return Reflect.get(target, prop, receiver);
          },
        }),
      };
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "unavailable",
      });
      expect(await pendingRows()).toEqual([]);
    });

    test("a pack that fails validation leaves no pending projection", async () => {
      const agentRepoStore = await createRepoStore(() => async () => {
        throw new Error("path_violation: the pack rewrites a run's history");
      });
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      expect(await pendingRows()).toEqual([]);
    });

    test("a pack that omits objects the Hub lacks is rejected as missing_objects", async () => {
      const agentRepoStore = await createRepoStore(() => async () => {
        throw new Error(
          "missing_objects: commit abc needs an object that is neither in the receiver's store nor in the pack",
        );
      });
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "missing_objects",
      });
      expect(await pendingRows()).toEqual([]);
    });

    test("a pack that does not build on the Hub's tip is rejected as non_fast_forward", async () => {
      const agentRepoStore = await createRepoStore();
      const lookups = createLookups(agentRepoStore);
      const line = await runLine([[{ runId: "run-a" }]]);
      // A line with its own root, as a sidecar that lost its history
      // starts.
      const other = await runLine([[{ runId: "run-b" }]]);
      const tip = commitAt(line, 0);

      expect(await receivePack(lookups, await pushOf(line, 0))).toEqual({
        accepted: true,
      });
      // The sender names the tip a welcome gave it, as a git push names the
      // advertised tip.
      expect(
        await receivePack(lookups, {
          ...(await pushOf(other, 0)),
          oldSha: tip,
        }),
      ).toEqual({
        accepted: false,
        reason: "non_fast_forward",
      });
      expect(await refTip(agentRepoStore)).toBe(tip);
      // As in git, the refused update keeps the pushed objects.
      const kept = await git.readCommit({
        fs,
        dir: repoDirOf(agentRepoStore),
        oid: commitAt(other, 0),
      });
      expect(kept.oid).toBe(commitAt(other, 0));
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    test("a pack built on a stale old tip is rejected as incorrect_old_value with the Hub's tip", async () => {
      const agentRepoStore = await createRepoStore();
      const lookups = createLookups(agentRepoStore);
      const line = await runLine([[{ runId: "run-a" }], [{ runId: "run-b" }]]);
      // A sender that missed the Hub's second commit builds on the first.
      const stale = await runLine([[{ runId: "run-a" }], [{ runId: "run-c" }]]);
      const first = commitAt(line, 0);
      const tip = commitAt(line, 1);
      expect(commitAt(stale, 0)).toBe(first);

      for (const index of [0, 1]) {
        expect(await receivePack(lookups, await pushOf(line, index))).toEqual({
          accepted: true,
        });
      }
      expect(await receivePack(lookups, await pushOf(stale, 1))).toEqual({
        accepted: false,
        reason: "incorrect_old_value",
        refTip: tip,
      });
      expect(await refTip(agentRepoStore)).toBe(tip);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    test("a pack whose old tip the Hub does not hold is rejected as bad_ref with no tip", async () => {
      const agentRepoStore = await createRepoStore();
      const lookups = createLookups(agentRepoStore);
      const line = await runLine([[{ runId: "run-a" }], [{ runId: "run-b" }]]);
      const first = commitAt(line, 0);

      expect(await receivePack(lookups, await pushOf(line, 0))).toEqual({
        accepted: true,
      });
      expect(
        await receivePack(lookups, {
          ...(await pushOf(line, 1)),
          oldSha: "f".repeat(40),
        }),
      ).toEqual({
        accepted: false,
        reason: "bad_ref",
      });
      expect(await refTip(agentRepoStore)).toBe(first);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    test("a pack whose tip is not a commit is rejected as invalid_new_value with no tip", async () => {
      const agentRepoStore = await createRepoStore();
      const lookups = createLookups(agentRepoStore);
      const line = await runLine([[{ runId: "run-a" }]]);
      expect(await receivePack(lookups, await pushOf(line, 0))).toEqual({
        accepted: true,
      });
      const dir = repoDirOf(agentRepoStore);
      const blob = await git.writeBlob({
        fs,
        dir,
        blob: new TextEncoder().encode("not a commit"),
      });
      const { packfile } = await git.packObjects({ fs, dir, oids: [blob] });
      if (packfile === undefined) throw new Error("packObjects");

      expect(
        await receivePack(lookups, {
          pack: packfile,
          ref: WORKFLOW_RUN_REF,
          commitSha: blob,
          oldSha: null,
        }),
      ).toEqual({
        accepted: false,
        reason: "invalid_new_value",
      });
      await expect(
        git.resolveRef({ fs, dir, ref: WORKFLOW_RUN_REF }),
      ).rejects.toThrow();
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });

    for (const [reason, expected, observed] of [
      ["incorrect_old_value", "a".repeat(40), "b".repeat(40)],
      ["reference_already_exists", null, "b".repeat(40)],
      ["reference_does_not_exist", "a".repeat(40), null],
    ] as const) {
      // The commit step throws the error a failed compare-and-set gives,
      // which leaves Git unchanged.
      test(`a commit whose compare-and-set fails is rejected as ${reason} with the ref's tip and clears its pending projection`, async () => {
        const agentRepoStore = await createRepoStore(() =>
          preparedWith(async () => {
            throw new IncorrectOldValueError(
              WORKFLOW_RUN_REF,
              expected,
              observed,
            );
          }),
        );
        expect(await receivePack(createLookups(agentRepoStore))).toEqual({
          accepted: false,
          reason,
          refTip: observed,
        });
        expect(await pendingRows()).toEqual([]);
      });
    }

    test("a commit that finds its repository removed clears its pending projection", async () => {
      const agentRepoStore = await createRepoStore(() =>
        preparedWith(async () => {
          throw new RepoRemovedDuringReceiveError(WORKFLOW_RUN_REPO);
        }),
      );
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "path_violation",
      });
      expect(await pendingRows()).toEqual([]);
    });

    // The Hub failed to read an object it holds while it indexed the pack,
    // so the pack is not at fault, and the sender retries.
    test("a prepare that fails to read an object the Hub holds is rejected as unavailable", async () => {
      const agentRepoStore = await createRepoStore(() => async () => {
        throw new PackReadFaultError({ cause: new Error("EIO") });
      });
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "unavailable",
      });
      expect(await pendingRows()).toEqual([]);
    });

    // A receive that relied on its ref's check at the pack tip found the
    // ref moved before its commit, so it moved nothing. The sender sends
    // again, and that receive is staged against the ref's live tip.
    test("a commit that relied on its ref's check and found the ref moved is rejected as unavailable and clears its pending projection", async () => {
      const agentRepoStore = await createRepoStore(() =>
        preparedWith(async () => {
          throw new CheckedTipMovedError(
            WORKFLOW_RUN_REF,
            "b".repeat(40),
            "a".repeat(40),
          );
        }),
      );
      expect(await receivePack(createLookups(agentRepoStore))).toEqual({
        accepted: false,
        reason: "unavailable",
      });
      expect(await pendingRows()).toEqual([]);
    });

    test("a failed pending-projection insert ends the tracked receive and discards the staged pack", async () => {
      const line = await runLine([[{ runId: "run-a" }]]);
      let discards = 0;
      const agentRepoStore = await createRepoStore(
        (real) =>
          async (...args) => {
            const prepared = await real.prepareWorkflowRunPack(...args);
            return {
              dispatchEvidence: prepared.dispatchEvidence,
              commit: prepared.commit,
              discard: async () => {
                discards += 1;
                await prepared.discard();
              },
            };
          },
      );
      const tracker = createWorkflowHistoryReceiveTracker();
      const begun: string[] = [];
      const ended: string[] = [];
      const lookups = createLookups(agentRepoStore, {
        begin: (id) => {
          begun.push(id);
          tracker.begin(id);
        },
        end: (id) => {
          ended.push(id);
          tracker.end(id);
        },
        isInFlight: (id) => tracker.isInFlight(id),
      });

      await h.db.execute(sql`
        create function fail_pending_projection_insert() returns trigger
        language plpgsql as $$
        begin
          raise exception 'injected pending projection failure';
        end $$
      `);
      try {
        await h.db.execute(sql`
          create trigger fail_pending_projection_insert
          before insert on workflow_pending_projection
          for each row execute function fail_pending_projection_insert()
        `);
        expect(await receivePack(lookups, await pushOf(line, 0))).toEqual({
          accepted: false,
          reason: "unavailable",
        });
      } finally {
        await h.db.execute(sql`
          drop trigger if exists fail_pending_projection_insert
          on workflow_pending_projection
        `);
        await h.db.execute(sql`drop function fail_pending_projection_insert()`);
      }
      expect(begun).toHaveLength(1);
      expect(ended).toEqual(begun);
      expect(discards).toBe(1);
      expect(await stagedEntries(agentRepoStore)).toEqual([]);
      expect(await pendingRows()).toEqual([]);
    });
  },
);
