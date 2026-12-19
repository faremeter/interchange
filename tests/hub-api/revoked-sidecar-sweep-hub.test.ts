// The production hub runs the revoked sidecar sweep. A registered sidecar
// whose registrar lost the grant for it gets no more time to reconnect, and one
// whose registrar holds it again does. The hub's first pass runs when it starts.

import { afterEach, describe, test } from "bun:test";
import { eq } from "drizzle-orm";

import { sha256 } from "@intx/crypto";
import type { DB } from "@intx/db/postgres";
import { sidecar } from "@intx/db/schema";
import {
  seedAllocation,
  seedGrant,
  seedPrincipal,
  seedTenants,
  seedWorkflowRun,
} from "@intx/test-harness/seed";

import { harnessHubEnvAvailable } from "./lib/git-harness";
import { startSeededHub, waitForSweep } from "./lib/seeded-hub";

const TENANT = "tnt_revoked";
const REVOKED = "prn_revoked";
const ALLOWED = "prn_allowed";

const cleanups: (() => Promise<void>)[] = [];

afterEach(async () => {
  for (const cleanup of cleanups.splice(0)) await cleanup();
});

// A principal's own sidecar with a deployment on it. Returns the sidecar id.
async function seedHostingSidecar(
  db: DB["db"],
  principalId: string,
  reconnectWindowEndedAt: Date | null,
): Promise<string> {
  const sidecarId = `sc_${principalId}`;
  const anchorRunId = `run_${principalId}`;
  await seedPrincipal(db, {
    id: principalId,
    tenantId: TENANT,
    kind: "user",
    refId: `${principalId}-user`,
  });
  await seedWorkflowRun(db, { id: anchorRunId, tenantId: TENANT, anchorRunId });
  await seedAllocation(db, {
    tenantId: TENANT,
    anchorRunId,
    sidecarId,
    allocationId: `sal_${principalId}`,
    generation: 1,
  });
  await db
    .update(sidecar)
    .set({
      tokenHashSha256: await sha256(sidecarId),
      custodianTenantId: TENANT,
      custodianPrincipalId: principalId,
      registeredByPrincipalId: principalId,
      reconnectWindowEndedAt,
    })
    .where(eq(sidecar.id, sidecarId));
  return sidecarId;
}

describe.skipIf(!harnessHubEnvAvailable())(
  "the hub's revoked sidecar sweep",
  () => {
    test("ends or reopens a sidecar's reconnect window as its registrar's grant says", async () => {
      const { db, seeded, stop } = await startSeededHub(async (db) => {
        await seedTenants(db, [{ id: TENANT }]);
        const revoked = await seedHostingSidecar(db, REVOKED, null);
        const allowed = await seedHostingSidecar(
          db,
          ALLOWED,
          new Date(Date.now() - 60_000),
        );
        await seedGrant(db, {
          id: "grt_allowed_sidecar",
          tenantId: TENANT,
          principalId: ALLOWED,
          resource: "sidecar:*",
          action: "create",
        });
        return { revoked, allowed };
      });
      cleanups.push(stop);

      const windowEnded = async (sidecarId: string) => {
        const row = await db.query.sidecar.findFirst({
          columns: { reconnectWindowEndedAt: true },
          where: eq(sidecar.id, sidecarId),
        });
        if (row === undefined) throw new Error(`no sidecar ${sidecarId}`);
        return row.reconnectWindowEndedAt !== null;
      };
      await waitForSweep(
        async () =>
          (await windowEnded(seeded.revoked)) &&
          !(await windowEnded(seeded.allowed)),
        "the hub's sweep did not update both reconnect windows",
      );
    });
  },
);
