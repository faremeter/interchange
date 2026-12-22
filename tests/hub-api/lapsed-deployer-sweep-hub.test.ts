// The production hub runs the lapsed deployer sweep. A deployment whose
// deployer is no longer active holds an invoker row that the sweep removes,
// and the hub's first pass runs when it starts.
import { afterEach, describe, expect, test } from "bun:test";
import { eq } from "drizzle-orm";

import type { DB } from "@intx/db/postgres";
import { grant, principal, workflowDefinition } from "@intx/db/schema";
import {
  seedAsset,
  seedGrant,
  seedPrincipal,
  seedTenants,
  seedWorkflowRun,
  seedWorkflowRunLaunchSpec,
} from "@intx/test-harness/seed";

import { harnessHubEnvAvailable } from "./lib/git-harness";
import { startSeededHub, waitForSweep } from "./lib/seeded-hub";

const TENANT = "tnt_sweep";
const CREATOR = "prn_creator";
const LAPSED_DEPLOYER = "prn_lapsed_deployer";
const ACTIVE_DEPLOYER = "prn_active_deployer";
const VAULT = { resource: "secret:vault", action: "use" } as const;

const cleanups: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

// A live deployment with an invoker requirement whose run holds the
// unexpired invoker row the requirement produced. Returns the run principal.
async function seedDeployment(
  db: DB["db"],
  anchorRunId: string,
  deployer: string,
): Promise<string> {
  const runPrincipalId = `prn_${anchorRunId}`;
  await seedAsset(db, {
    id: `ast_${anchorRunId}`,
    tenantId: TENANT,
    kind: "workflow",
    name: `ast_${anchorRunId}`,
    creatorPrincipalId: CREATOR,
  });
  await db.insert(workflowDefinition).values({
    id: `wfd_${anchorRunId}`,
    tenantId: TENANT,
    name: `wfd_${anchorRunId}`,
    assetId: `ast_${anchorRunId}`,
  });
  await db.insert(principal).values({
    id: runPrincipalId,
    tenantId: TENANT,
    kind: "workflow",
    refId: anchorRunId,
    status: "active",
  });
  await seedWorkflowRun(db, {
    id: anchorRunId,
    tenantId: TENANT,
    anchorRunId,
    definitionId: `wfd_${anchorRunId}`,
    principalId: runPrincipalId,
    address: `${anchorRunId}@sweep.example`,
  });
  await seedWorkflowRunLaunchSpec(db, {
    anchorRunId,
    sourceAuthorityPrincipalId: deployer,
    grantSnapshot: {
      perStep: [],
      grantRequirements: [{ ...VAULT, source: "invoker" }],
    },
  });
  await seedGrant(db, {
    id: `grt_${anchorRunId}_vault`,
    tenantId: TENANT,
    principalId: runPrincipalId,
    ...VAULT,
    origin: "invoker",
    expiresAt: new Date(Date.now() + 60 * 60 * 1000),
  });
  return runPrincipalId;
}

describe.skipIf(!harnessHubEnvAvailable())(
  "the hub's lapsed deployer sweep",
  () => {
    test("removes the invoker row of a deployment whose deployer is not active", async () => {
      const { db, seeded, stop } = await startSeededHub(async (db) => {
        await seedTenants(db, [{ id: TENANT }]);
        for (const id of [CREATOR, LAPSED_DEPLOYER, ACTIVE_DEPLOYER]) {
          await seedPrincipal(db, {
            id,
            tenantId: TENANT,
            kind: "user",
            refId: `${id}-user`,
          });
          await seedGrant(db, {
            id: `grt_${id}_vault`,
            tenantId: TENANT,
            principalId: id,
            ...VAULT,
          });
        }
        await db
          .update(principal)
          .set({ status: "deactivated" })
          .where(eq(principal.id, LAPSED_DEPLOYER));
        return {
          lapsedRun: await seedDeployment(db, "run_lapsed", LAPSED_DEPLOYER),
          activeRun: await seedDeployment(db, "run_active", ACTIVE_DEPLOYER),
        };
      });
      cleanups.push(stop);

      const rowsOf = async (principalId: string) =>
        (
          await db
            .select({ id: grant.id })
            .from(grant)
            .where(eq(grant.principalId, principalId))
        ).map((r) => r.id);

      await waitForSweep(
        async () => (await rowsOf(seeded.lapsedRun)).length === 0,
        "the hub's sweep did not remove the lapsed row",
      );

      expect(await rowsOf(seeded.lapsedRun)).toEqual([]);
      expect(await rowsOf(seeded.activeRun)).toEqual(["grt_run_active_vault"]);
    });
  },
);
