import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { eq, sql } from "drizzle-orm";

import { sha256 } from "@intx/crypto";
import {
  createRunTokenStore,
  createSidecarAllocationStore,
  createSidecarRegistrationStore,
  readRunPlacement,
} from "@intx/db";
import { runToken, sidecar, sidecarAllocation } from "@intx/db/schema";
import { deriveRunPrincipalId } from "@intx/hub-common";
import {
  createRunCredentialsLoader,
  createSidecarHostingCheck,
} from "@intx/hub-sessions";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import { createTestCredentialCipher } from "@intx/test-harness/crypto";
import {
  seedAllocation,
  seedPrincipal,
  seedTenants,
  seedWorkflowRun,
} from "@intx/test-harness/seed";

// The loader turns a deployment run's tokens into the credential delivery its
// consumers resolve the reserved hub handle through.

const TENANT = "tnt_runcreds";
const RUN_ID = "run_runcreds";
const ORIGIN = "https://hub.example.test";
const SIDECAR_ID = "sc-runcreds";
const PLACEMENT = { allocationId: "alloc-runcreds", generation: 1 };
const cipher = createTestCredentialCipher();

describe.skipIf(!harnessDbEnvAvailable())(
  "createRunCredentialsLoader (real DB)",
  () => {
    let h: TestDb;
    let registrarMayRun = true;

    beforeAll(async () => {
      h = await createTestDb();
    });

    afterAll(async () => {
      await h.close();
    });

    beforeEach(async () => {
      registrarMayRun = true;
      await h.reset();
      await seedTenants(h.db, [{ id: TENANT }]);
      await seedWorkflowRun(h.db, {
        id: RUN_ID,
        tenantId: TENANT,
        anchorRunId: RUN_ID,
      });
      await seedAllocation(h.db, {
        tenantId: TENANT,
        anchorRunId: RUN_ID,
        sidecarId: SIDECAR_ID,
        ...PLACEMENT,
      });
    });

    async function mintTokens(consumers: string[]) {
      const principalId = await deriveRunPrincipalId(TENANT, RUN_ID);
      await seedPrincipal(h.db, {
        id: principalId,
        tenantId: TENANT,
        kind: "workflow",
        refId: RUN_ID,
      });
      const store = createRunTokenStore({ db: h.db, cipher });
      await store.mintIfAbsent({ principalId, consumers }, h.db);
      return { principalId, store };
    }

    function loader() {
      return createRunCredentialsLoader({
        db: h.db,
        runTokenStore: createRunTokenStore({ db: h.db, cipher }),
        hubApiOrigin: ORIGIN,
        sidecarMayHostWork: createSidecarHostingCheck({
          db: h.db,
          authorizeRegisteredSidecar: async () => registrarMayRun,
        }).sidecarMayHostWork,
      });
    }

    async function registerSidecar() {
      await h.db
        .update(sidecar)
        .set({ custodianTenantId: TENANT })
        .where(eq(sidecar.id, SIDECAR_ID));
    }

    // As an earlier move off a registered sidecar leaves them.
    async function dropSecrets(principalId: string) {
      await h.db
        .update(runToken)
        .set({ tokenHashSha256: null, sealedToken: null })
        .where(eq(runToken.principalId, principalId));
    }

    const authenticates = async (token: string) =>
      (await createRunTokenStore({ db: h.db, cipher }).findByHash(
        await sha256(token),
      )) !== undefined;

    // Delivers the run's tokens in `tx`, minting under the placement lock as
    // the loader does.
    async function deliverIn(
      tx: Parameters<Parameters<TestDb["db"]["transaction"]>[0]>[0],
      principalId: string,
    ) {
      const delivery = await createRunTokenStore({
        db: h.db,
        cipher,
      }).loadDelivery(
        principalId,
        tx,
        async (forNewSecret) =>
          (await readRunPlacement(tx, RUN_ID, PLACEMENT, {
            lock: forNewSecret,
          })) !== null,
      );
      return delivery.map(({ token }) => token);
    }

    // Polls Postgres's activity view, the only place it exposes lock waits,
    // until `pending` settles or waits on the transaction `holderPid` runs.
    async function settlesOrBlocks(
      pending: Promise<unknown>,
      holderPid: unknown,
    ): Promise<"settled" | "blocked"> {
      let settled = false;
      const mark = () => {
        settled = true;
      };
      pending.then(mark, mark);
      for (;;) {
        if (settled) return "settled";
        const waiting = await h.db.execute(
          sql`select pid from pg_stat_activity where ${holderPid} = any(pg_blocking_pids(pid))`,
        );
        if (typeof waiting[0]?.["pid"] === "number") return "blocked";
        await new Promise<void>((done) => setImmediate(done));
      }
    }

    test("delivers each token bound to the hub handle, pinned to the origin", async () => {
      const { principalId, store } = await mintTokens([
        "action:a",
        "tool:@acme/t",
      ]);
      const [token] = await store.loadDelivery(
        principalId,
        h.db,
        async () => true,
      );
      if (token === undefined) throw new Error("expected a token");

      const delivery = await loader()(RUN_ID, PLACEMENT);
      expect(delivery?.bindings).toEqual([
        {
          handle: "interchange.hub",
          credentialId: "hub:action:a",
          consumer: "action:a",
        },
        {
          handle: "interchange.hub",
          credentialId: "hub:tool:@acme/t",
          consumer: "tool:@acme/t",
        },
      ]);
      expect(delivery?.materials[0]).toEqual({
        credentialId: "hub:action:a",
        providerKey: "http",
        origin: ORIGIN,
        secret: token.token,
      });
    });

    test("is null for a run with no tokens", async () => {
      expect(await loader()(RUN_ID, PLACEMENT)).toBeNull();
    });

    test("is null for an unknown run", async () => {
      expect(await loader()("run_unknown", PLACEMENT)).toBeNull();
    });

    test("is null for a placement the run is not on", async () => {
      await mintTokens(["action:a"]);
      expect(
        await loader()(RUN_ID, { ...PLACEMENT, generation: 2 }),
      ).toBeNull();
    });

    test("is null on a registered sidecar that may no longer host work", async () => {
      await mintTokens(["action:a"]);
      await registerSidecar();
      expect(await loader()(RUN_ID, PLACEMENT)).not.toBeNull();

      registrarMayRun = false;
      expect(await loader()(RUN_ID, PLACEMENT)).toBeNull();
    });

    // The move commits while the delivery waits on it, which is when a copy
    // the run left could get the secret minted for its next placement.
    test("a delivery to the copy a run is moving off mints it no new secret", async () => {
      const { principalId } = await mintTokens(["action:a"]);
      await dropSecrets(principalId);
      let delivered: Promise<unknown> = Promise.resolve();
      await h.db.transaction(async (tx) => {
        await tx
          .update(sidecarAllocation)
          .set({ status: "replacing", generation: 2 })
          .where(eq(sidecarAllocation.id, PLACEMENT.allocationId));
        const [mover] = await tx.execute(sql`select pg_backend_pid() as pid`);
        delivered = loader()(RUN_ID, PLACEMENT);
        expect(await settlesOrBlocks(delivered, mover?.["pid"])).toBe(
          "blocked",
        );
      });

      expect(await delivered).toBeNull();
      const [row] = await h.db
        .select({ sealedToken: runToken.sealedToken })
        .from(runToken)
        .where(eq(runToken.principalId, principalId));
      expect(row?.sealedToken).toBeNull();
    });

    test("a copy the run left gets no secret minted for its next copy", async () => {
      const { principalId, store } = await mintTokens(["action:a"]);
      let nextSecret: string | undefined;
      const stale = createRunCredentialsLoader({
        db: h.db,
        runTokenStore: store,
        hubApiOrigin: ORIGIN,
        // Runs after the stale delivery read the placement and before it
        // reads the tokens: the run moves, and its next copy gets a secret.
        sidecarMayHostWork: async () => {
          await h.db.transaction(async (tx) => {
            await tx
              .update(sidecarAllocation)
              .set({ generation: 2 })
              .where(eq(sidecarAllocation.id, PLACEMENT.allocationId));
            await tx
              .update(runToken)
              .set({ tokenHashSha256: null, sealedToken: null })
              .where(eq(runToken.principalId, principalId));
          });
          nextSecret = (await loader()(RUN_ID, { ...PLACEMENT, generation: 2 }))
            ?.materials[0]?.secret;
          return true;
        },
      });

      expect(await stale(RUN_ID, PLACEMENT)).toBeNull();
      expect(nextSecret).toBeString();
    });

    test("a delivery that mints nothing does not wait behind a held allocation", async () => {
      await mintTokens(["action:a"]);
      let delivered: Promise<unknown> = Promise.resolve();
      await h.db.transaction(async (tx) => {
        await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, PLACEMENT.allocationId))
          .for("update");
        const [holder] = await tx.execute(sql`select pg_backend_pid() as pid`);
        delivered = loader()(RUN_ID, PLACEMENT);
        expect(await settlesOrBlocks(delivered, holder?.["pid"])).toBe(
          "settled",
        );
      });
      expect(await delivered).not.toBeNull();
    });

    test("concurrent deliveries mint a dropped token one new secret", async () => {
      const { principalId } = await mintTokens(["action:a", "tool:b"]);
      await dropSecrets(principalId);
      const secrets = (
        delivery: Awaited<ReturnType<ReturnType<typeof loader>>>,
      ) => delivery?.materials.map(({ secret }) => secret) ?? [];

      const [first, second] = await Promise.all([
        loader()(RUN_ID, PLACEMENT),
        loader()(RUN_ID, PLACEMENT),
      ]);

      expect(secrets(first)).toHaveLength(2);
      expect(secrets(second)).toEqual(secrets(first));
      for (const secret of secrets(first))
        expect(await authenticates(secret)).toBe(true);
    });

    test("a move that waits on a minting delivery drops the secret it minted", async () => {
      const { principalId } = await mintTokens(["action:a", "tool:b"]);
      await registerSidecar();
      await dropSecrets(principalId);
      await h.db
        .update(sidecarAllocation)
        .set({
          reconciliationLeaseId: "lease",
          reconciliationLeaseExpiresAt: new Date(Date.now() + 60_000),
        })
        .where(eq(sidecarAllocation.id, PLACEMENT.allocationId));
      let minted: string[] = [];
      let moved: Promise<unknown> = Promise.resolve();
      await h.db.transaction(async (tx) => {
        minted = await deliverIn(tx, principalId);
        expect(minted).toHaveLength(2);
        const [holder] = await tx.execute(sql`select pg_backend_pid() as pid`);
        moved = createSidecarAllocationStore(h.db).beginReplacement({
          allocationId: PLACEMENT.allocationId,
          expectedStatus: "allocated",
          expectedGeneration: PLACEMENT.generation,
          expectedLeaseId: "lease",
          nextAttemptAt: new Date(),
          firstAttemptAt: new Date(),
          failureCode: "sidecar_connect_failed",
          failureMessage: "The sidecar went away",
        });
        expect(await settlesOrBlocks(moved, holder?.["pid"])).toBe("blocked");
      });

      expect(await moved).not.toBeNull();
      for (const secret of minted)
        expect(await authenticates(secret)).toBe(false);
      expect(await loader()(RUN_ID, PLACEMENT)).toBeNull();
    });

    test("a revocation that waits on a minting delivery drops the secret it minted", async () => {
      const { principalId } = await mintTokens(["action:a"]);
      await registerSidecar();
      await dropSecrets(principalId);
      let minted: string[] = [];
      let revoked: Promise<unknown> = Promise.resolve();
      await h.db.transaction(async (tx) => {
        minted = await deliverIn(tx, principalId);
        expect(minted).toHaveLength(1);
        const [holder] = await tx.execute(sql`select pg_backend_pid() as pid`);
        revoked = createSidecarRegistrationStore(h.db).closeReconnectWindow({
          sidecarId: SIDECAR_ID,
          isConnected: () => true,
        });
        expect(await settlesOrBlocks(revoked, holder?.["pid"])).toBe("blocked");
      });

      await revoked;
      for (const secret of minted)
        expect(await authenticates(secret)).toBe(false);
    });

    // The delivery passed its hosting check before the revocation committed.
    test("a delivery that waits on a revocation mints the sidecar no secret", async () => {
      const { principalId } = await mintTokens(["action:a"]);
      await registerSidecar();
      await dropSecrets(principalId);
      let delivered: Promise<unknown> = Promise.resolve();
      await h.db.transaction(async (tx) => {
        // What revoking does: lock the work, then record the revocation.
        await tx
          .select({ id: sidecarAllocation.id })
          .from(sidecarAllocation)
          .where(eq(sidecarAllocation.id, PLACEMENT.allocationId))
          .for("update");
        await tx
          .update(sidecar)
          .set({ reconnectWindowEndedAt: new Date() })
          .where(eq(sidecar.id, SIDECAR_ID));
        const [revoker] = await tx.execute(sql`select pg_backend_pid() as pid`);
        delivered = loader()(RUN_ID, PLACEMENT);
        expect(await settlesOrBlocks(delivered, revoker?.["pid"])).toBe(
          "blocked",
        );
      });

      expect(await delivered).toBeNull();
      const [row] = await h.db
        .select({ sealedToken: runToken.sealedToken })
        .from(runToken)
        .where(eq(runToken.principalId, principalId));
      expect(row?.sealedToken).toBeNull();
    });
  },
);
