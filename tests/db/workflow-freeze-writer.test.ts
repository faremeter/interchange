import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { eq } from "drizzle-orm";

import {
  createDbFrozenApprovalWriter,
  ensureWorkflowDefinitionForAsset,
} from "@intx/hub-sessions";
import type { CredentialBinding, GrantWalkSnapshot } from "@intx/types";
import { workflowDefinition, workflowDefinitionVersion } from "@intx/db/schema";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import { seedAsset, seedPrincipal, seedTenants } from "@intx/test-harness/seed";

const TENANT = "tnt";
const CREATOR = "prn_creator";
const ASSET = "ast_wf";
const HASH = "a".repeat(64);
// A distinctive snapshot so the persist assertion proves the freeze stamps the
// grant-walk snapshot onto the version row alongside the approved wire hash.
const SNAPSHOT: GrantWalkSnapshot = {
  perStep: [
    {
      stepId: "work",
      grants: ["tool:read_file"],
      grantEffects: { "tool:read_file": "allow" },
    },
  ],
  grantRequirements: [],
};

// The same definition, with its tool asking for approval.
const ASKING: GrantWalkSnapshot = {
  ...SNAPSHOT,
  perStep: [
    {
      stepId: "work",
      grants: ["tool:read_file"],
      grantEffects: { "tool:read_file": "ask" },
    },
  ],
};
const BINDING: CredentialBinding = {
  action: "push",
  handle: "gh",
  provider: "github",
  locator: "tenant",
};
const APPROVAL = {
  assetId: ASSET,
  approvedWireHash: HASH,
  approvedGrants: [],
  grantSnapshot: SNAPSHOT,
  credentialBindings: [BINDING],
  hubConsumers: ["action:push"],
} as const;

// The freeze writer's gate-level callers substitute a mock `persist`, so this
// is the only direct coverage of the real DB writer.
describe.skipIf(!harnessDbEnvAvailable())(
  "createDbFrozenApprovalWriter (real DB)",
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
      await seedTenants(h.db, [{ id: TENANT }]);
      await seedPrincipal(h.db, {
        id: CREATOR,
        tenantId: TENANT,
        kind: "user",
        refId: "creator",
      });
      await seedAsset(h.db, {
        id: ASSET,
        tenantId: TENANT,
        kind: "workflow",
        name: "wf-name",
        displayName: "WF Display",
        creatorPrincipalId: CREATOR,
      });
    });

    test("projects the definition and stamps its version row in one transaction", async () => {
      const writer = createDbFrozenApprovalWriter(h.db);
      const { definitionId } = await writer(APPROVAL);

      // The ensure step created a definition keyed by (asset, wireHash) AND the
      // hash landed on its version row: both writes are present, so the freeze
      // committed atomically rather than leaving a NULL-hash "not yet approved"
      // row behind.
      const defs = await h.db
        .select()
        .from(workflowDefinition)
        .where(eq(workflowDefinition.assetId, ASSET));
      expect(defs).toHaveLength(1);
      expect(defs[0]?.id).toBe(definitionId);
      expect(defs[0]).toMatchObject({
        wireHash: HASH,
        status: "probed",
        credentialBindings: [BINDING],
        hubConsumers: ["action:push"],
      });

      const versions = await h.db
        .select()
        .from(workflowDefinitionVersion)
        .where(eq(workflowDefinitionVersion.definitionId, definitionId));
      expect(versions).toHaveLength(1);
      expect(versions[0]?.version).toBe("1");
      expect(versions[0]?.approvedWireHash).toBe(HASH);
      expect(versions[0]?.grantSnapshot).toEqual(SNAPSHOT);
    });

    test("same asset with different wire hashes yields two definitions", async () => {
      // The identity space is keyed on (assetId, wireHash), so one asset backs
      // many definitions -- a monorepo asset installs one definition per member,
      // each member projecting to its own wire hash.
      const writer = createDbFrozenApprovalWriter(h.db);
      const otherHash = "b".repeat(64);
      const first = await writer(APPROVAL);
      const second = await writer({
        ...APPROVAL,
        approvedWireHash: otherHash,
      });

      expect(second.definitionId).not.toBe(first.definitionId);
      const defs = await h.db
        .select()
        .from(workflowDefinition)
        .where(eq(workflowDefinition.assetId, ASSET));
      expect(defs).toHaveLength(2);
    });

    test("different assets with the same wire hash yield two definitions", async () => {
      // The unique key is (assetId, wireHash), NOT a global wireHash, so the
      // same hash under two assets is two distinct definitions.
      const otherAsset = "ast_wf_other";
      await seedAsset(h.db, {
        id: otherAsset,
        tenantId: TENANT,
        kind: "workflow",
        name: "wf-name-2",
        displayName: "WF Display 2",
        creatorPrincipalId: CREATOR,
      });
      const writer = createDbFrozenApprovalWriter(h.db);
      const first = await writer(APPROVAL);
      const second = await writer({ ...APPROVAL, assetId: otherAsset });

      expect(second.definitionId).not.toBe(first.definitionId);
      const forFirst = await h.db
        .select()
        .from(workflowDefinition)
        .where(eq(workflowDefinition.assetId, ASSET));
      const forSecond = await h.db
        .select()
        .from(workflowDefinition)
        .where(eq(workflowDefinition.assetId, otherAsset));
      expect(forFirst).toHaveLength(1);
      expect(forSecond).toHaveLength(1);
    });

    test("re-freezing the same asset+hash is idempotent and keeps the stamp", async () => {
      const writer = createDbFrozenApprovalWriter(h.db);
      const first = await writer(APPROVAL);
      const second = await writer(APPROVAL);

      // The (asset, wireHash) selector resolves to the same definition, so a
      // repeat freeze neither forks a second definition nor a second version
      // row, and the approved hash stays stamped.
      expect(second.definitionId).toBe(first.definitionId);

      const defs = await h.db
        .select()
        .from(workflowDefinition)
        .where(eq(workflowDefinition.assetId, ASSET));
      expect(defs).toHaveLength(1);

      const versions = await h.db
        .select()
        .from(workflowDefinitionVersion)
        .where(eq(workflowDefinitionVersion.definitionId, first.definitionId));
      expect(versions).toHaveLength(1);
      expect(versions[0]?.approvedWireHash).toBe(HASH);
    });

    test("other grants for a frozen definition add an inactive version and leave the first as it was", async () => {
      const writer = createDbFrozenApprovalWriter(h.db);
      const first = await writer(APPROVAL);
      const second = await writer({ ...APPROVAL, grantSnapshot: ASKING });
      const again = await writer(APPROVAL);

      expect(second.definitionId).toBe(first.definitionId);
      expect(again.definitionVersionId).toBe(first.definitionVersionId);
      const versions = await h.db
        .select({
          id: workflowDefinitionVersion.id,
          version: workflowDefinitionVersion.version,
          status: workflowDefinitionVersion.status,
          approvedWireHash: workflowDefinitionVersion.approvedWireHash,
          grantSnapshot: workflowDefinitionVersion.grantSnapshot,
        })
        .from(workflowDefinitionVersion)
        .orderBy(workflowDefinitionVersion.version);
      expect(versions).toEqual([
        {
          id: first.definitionVersionId,
          version: "1",
          status: "active",
          approvedWireHash: HASH,
          grantSnapshot: SNAPSHOT,
        },
        {
          id: second.definitionVersionId,
          version: "2",
          status: "inactive",
          approvedWireHash: HASH,
          grantSnapshot: ASKING,
        },
      ]);
    });

    test("concurrent freezes with different grants each get a version", async () => {
      const writer = createDbFrozenApprovalWriter(h.db);
      const steps = ["a", "b", "c", "d"];
      const frozen = await Promise.all(
        [...steps, ...steps].map((stepId) =>
          writer({
            ...APPROVAL,
            grantSnapshot: {
              perStep: [{ stepId, grants: [], grantEffects: {} }],
              grantRequirements: [],
            },
          }),
        ),
      );

      expect(new Set(frozen.map((f) => f.definitionId)).size).toBe(1);
      const versions = await h.db
        .select({ version: workflowDefinitionVersion.version })
        .from(workflowDefinitionVersion)
        .orderBy(workflowDefinitionVersion.version);
      expect(versions.map((row) => row.version)).toEqual(["1", "2", "3", "4"]);
      expect(new Set(frozen.map((f) => f.definitionVersionId)).size).toBe(4);
    });

    test("fills in a definition saved before any probe and keeps its status", async () => {
      const { definitionId } = await ensureWorkflowDefinitionForAsset(h.db, {
        assetId: ASSET,
        wireHash: HASH,
      });
      const savedAt = new Date("2020-01-01T00:00:00Z");
      await h.db.update(workflowDefinitionVersion).set({ createdAt: savedAt });
      const frozen = await createDbFrozenApprovalWriter(h.db)(APPROVAL);

      expect(frozen.definitionId).toBe(definitionId);
      expect(await h.db.select().from(workflowDefinition)).toMatchObject([
        {
          status: "deployed",
          credentialBindings: [BINDING],
          hubConsumers: ["action:push"],
        },
      ]);
      const versions = await h.db.select().from(workflowDefinitionVersion);
      expect(versions).toMatchObject([
        {
          id: frozen.definitionVersionId,
          version: "1",
          approvedWireHash: HASH,
          grantSnapshot: SNAPSHOT,
        },
      ]);
      expect(versions[0]?.createdAt.getTime()).toBeGreaterThan(
        savedAt.getTime(),
      );
    });
  },
);
