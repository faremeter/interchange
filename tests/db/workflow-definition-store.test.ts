import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import { seedPrincipal, seedTenants } from "@intx/test-harness/seed";
import { asset, workflowDefinition } from "@intx/db/schema";
import { resolveDefinitionIdForAsset } from "@intx/db";

describe.skipIf(!harnessDbEnvAvailable())(
  "workflow definition store (real DB)",
  () => {
    let h: TestDb;

    beforeAll(async () => {
      h = await createTestDb();
    });

    afterAll(async () => {
      await h.close();
    });

    beforeEach(async () => {
      await h.reset();
    });

    test("resolveDefinitionIdForAsset resolves a folded selector and nulls a miss", async () => {
      await seedTenants(h.db, [{ id: "tnt_root" }]);
      await seedPrincipal(h.db, { id: "prn_creator", tenantId: "tnt_root" });
      await h.db.insert(asset).values({
        id: "ast_1",
        tenantId: "tnt_root",
        kind: "workflow",
        name: "wf",
        creatorPrincipalId: "prn_creator",
      });
      await h.db.insert(workflowDefinition).values({
        id: "wfd_asset",
        tenantId: "tnt_root",
        name: "asset-backed",
        assetId: "ast_1",
        wireHash: "hash_a",
      });

      expect(
        await resolveDefinitionIdForAsset(h.db, {
          assetId: "ast_1",
          wireHash: "hash_a",
        }),
      ).toBe("wfd_asset");
      // A selector the fold never covered has no definition: null, not an
      // error. Same asset, a different wire hash, resolves to nothing.
      expect(
        await resolveDefinitionIdForAsset(h.db, {
          assetId: "ast_1",
          wireHash: "hash_b",
        }),
      ).toBeNull();
      expect(
        await resolveDefinitionIdForAsset(h.db, {
          assetId: "ast_missing",
          wireHash: "hash_a",
        }),
      ).toBeNull();
    });
  },
);
