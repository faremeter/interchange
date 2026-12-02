// Migration 0131 gives a deployment that finished initializing without
// credentials the empty refs it would record now. This replays it over seeded
// rows.

import { readFileSync } from "node:fs";
import { join } from "node:path";

import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";
import { eq, sql } from "drizzle-orm";

import {
  insertRunPrincipal,
  recordPublicKey,
  retireRunPrincipalKey,
} from "@intx/db";
import { workflowRun } from "@intx/db/schema";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedPrincipal,
  seedTenants,
  seedWorkflowRun,
} from "@intx/test-harness/seed";

const MIGRATION_SQL = readFileSync(
  join(
    import.meta.dir,
    "../../packages/db/migrations/0131_credential_refs_recorded.sql",
  ),
  "utf8",
);
const TENANT = "tnt-migration-0131";
const OTHER_TENANT = "tnt-migration-0131-other";
const NONE = { credentialIds: [], bindings: [] };
const REFS = { credentialIds: ["cred-1"], bindings: [] };

describe.skipIf(!harnessDbEnvAvailable())(
  "migration 0131 credential refs recorded",
  () => {
    let h: TestDb;
    let keyCounter = 0;
    beforeAll(async () => {
      h = await createTestDb();
    });
    afterAll(async () => {
      await h.close();
    });
    beforeEach(async () => {
      await h.reset();
      await seedTenants(h.db, [{ id: TENANT }, { id: OTHER_TENANT }]);
    });

    function nextKey(): string {
      keyCounter += 1;
      return keyCounter.toString(16).padStart(64, "0");
    }

    async function seedAnchor(
      runId: string,
      opts: {
        status?: "deployed" | "running" | "completed" | "failed" | "cancelled";
        key: "active" | "retired" | "none";
        credentialRefs?: typeof REFS | typeof NONE | null;
        principalTenant?: string;
      },
    ): Promise<void> {
      await seedWorkflowRun(h.db, {
        id: runId,
        anchorRunId: runId,
        tenantId: TENANT,
        status: opts.status ?? "running",
        credentialRefs: opts.credentialRefs ?? null,
      });
      const principalId = `prn_${runId}`;
      await seedPrincipal(h.db, {
        id: principalId,
        tenantId: opts.principalTenant ?? TENANT,
        kind: "workflow",
        refId: runId,
        status: "active",
      });
      if (opts.key === "none") return;
      await recordPublicKey(h.db, principalId, nextKey());
      if (opts.key === "retired") {
        await retireRunPrincipalKey(h.db, TENANT, runId);
      }
    }

    async function refsOf(runId: string) {
      const [row] = await h.db
        .select({ credentialRefs: workflowRun.credentialRefs })
        .from(workflowRun)
        .where(eq(workflowRun.id, runId));
      if (row === undefined) throw new Error(`missing run ${runId}`);
      return row.credentialRefs;
    }

    function replay(): Promise<unknown> {
      return Promise.resolve(h.db.execute(sql.raw(MIGRATION_SQL)));
    }

    test("backfills a live anchor with an active key and null refs", async () => {
      await seedAnchor("run_running", { status: "running", key: "active" });
      await seedAnchor("run_deployed", { status: "deployed", key: "active" });

      await replay();

      expect(await refsOf("run_running")).toEqual(NONE);
      expect(await refsOf("run_deployed")).toEqual(NONE);
    });

    test("leaves an anchor whose initialization has not recorded a key", async () => {
      await seedAnchor("run_unkeyed", { key: "none" });
      await seedAnchor("run_replacing", { key: "retired" });

      await replay();

      expect(await refsOf("run_unkeyed")).toBeNull();
      expect(await refsOf("run_replacing")).toBeNull();
    });

    test("leaves terminal anchors, recorded refs, and child runs", async () => {
      await seedAnchor("run_done", { status: "completed", key: "active" });
      await seedAnchor("run_refs", { key: "active", credentialRefs: REFS });
      await seedAnchor("run_parent", { key: "active", credentialRefs: REFS });
      await seedWorkflowRun(h.db, {
        id: "run_child",
        anchorRunId: "run_parent",
        tenantId: TENANT,
        status: "running",
      });

      await replay();

      expect(await refsOf("run_done")).toBeNull();
      expect(await refsOf("run_refs")).toEqual(REFS);
      expect(await refsOf("run_child")).toBeNull();
    });

    test("ignores a key held by a same-ref principal in another tenant", async () => {
      await seedAnchor("run_foreign", {
        key: "active",
        principalTenant: OTHER_TENANT,
      });

      await replay();

      expect(await refsOf("run_foreign")).toBeNull();
    });

    async function waitForBlocked(blockerPid: number) {
      for (;;) {
        const waiting = await h.db.execute(
          sql`select pid from pg_stat_activity where ${blockerPid} = any(pg_blocking_pids(pid))`,
        );
        if (waiting.length > 0) return;
        await new Promise<void>((resolve) => setImmediate(resolve));
      }
    }

    // A replacement clears the refs and retires the key in one transaction.
    // The migration waits for it on its table lock, so it reads the key the
    // replacement retired, not the one it found before.
    test("a replacement that commits while the migration waits keeps null refs", async () => {
      await seedAnchor("run_live", { key: "active" });
      const locked = Promise.withResolvers<number>();
      const commit = Promise.withResolvers<undefined>();
      const replacement = h.db.transaction(async (tx) => {
        await tx
          .update(workflowRun)
          .set({ credentialRefs: null })
          .where(eq(workflowRun.id, "run_live"));
        const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
        const pid = backend?.["pid"];
        if (typeof pid !== "number") throw new Error("Missing backend PID");
        locked.resolve(pid);
        await commit.promise;
        await retireRunPrincipalKey(tx, TENANT, "run_live");
      });
      void replacement.catch(locked.reject);
      const replacementPid = await locked.promise;

      const migration = replay();
      await waitForBlocked(replacementPid);
      commit.resolve(undefined);
      await replacement;
      await migration;

      expect(await refsOf("run_live")).toBeNull();
    });

    // A first trigger holds only the anchor row lock when it goes on to insert
    // a run principal. The migration must wait for that row lock before it
    // locks anything the insert needs, or the two deadlock.
    test("a trigger holding the anchor row lock commits before the migration", async () => {
      await seedAnchor("run_live", { key: "active" });
      const locked = Promise.withResolvers<number>();
      const commit = Promise.withResolvers<undefined>();
      const trigger = h.db.transaction(async (tx) => {
        await tx
          .select({ id: workflowRun.id })
          .from(workflowRun)
          .where(eq(workflowRun.id, "run_live"))
          .for("update");
        const [backend] = await tx.execute(sql`select pg_backend_pid() as pid`);
        const pid = backend?.["pid"];
        if (typeof pid !== "number") throw new Error("Missing backend PID");
        locked.resolve(pid);
        await commit.promise;
        await insertRunPrincipal(tx, {
          id: "prn_run_live_child",
          tenantId: TENANT,
          runId: "run_live_child",
          createdAt: new Date(),
        });
      });
      void trigger.catch(locked.reject);
      const triggerPid = await locked.promise;

      const migration = replay();
      await waitForBlocked(triggerPid);
      commit.resolve(undefined);
      await trigger;
      await migration;

      expect(await refsOf("run_live")).toEqual(NONE);
    });
  },
);
