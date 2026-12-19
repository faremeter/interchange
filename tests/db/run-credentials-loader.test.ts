import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { eq } from "drizzle-orm";

import { createRunTokenStore } from "@intx/db";
import { sidecar } from "@intx/db/schema";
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

    test("delivers each token bound to the hub handle, pinned to the origin", async () => {
      const { principalId, store } = await mintTokens([
        "action:a",
        "tool:@acme/t",
      ]);
      const [token] = await store.loadDelivery(principalId);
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
  },
);
