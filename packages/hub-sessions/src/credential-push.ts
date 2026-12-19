// Hub-side producers that push credential-material changes to live
// deployments over `credentials.update`.
//
// Two shapes:
//   - Rotation (`pushCredentialRotation`): after a credential secret rotation,
//     push the rotated material to every live deployment that holds the
//     credential.
//   - Flat named revoke (`pushCredentialRevoke`): after a credential is deleted
//     or deliberately revoked, broadcast a `revoke` naming that credentialId so
//     every live deployment drops it. The removed id is NAMED by the actor,
//     so this needs no diff against a prior delivery.

import { eq, and, inArray, isNotNull } from "drizzle-orm";
import {
  type RunCredentialsLoader,
  withRunCredentials,
} from "./run-credentials";
import { getLogger } from "@intx/log";
import {
  hubConsumersOf,
  liveWorkflowRunStatuses,
  sidecarAllocation,
  workflowRun,
} from "@intx/db/schema";
import {
  findRemovedCredentialIds,
  findRotatedCredentialIds,
  getDescendantTenants,
  reresolveCurrentMaterials,
  runPrincipalHasActiveKey,
} from "@intx/db";
import type { DB } from "@intx/db";
import type { CredentialCipher } from "@intx/types";
import type {
  CredentialDelivery,
  CredentialMaterialEntry,
} from "@intx/types/credential-delivery";

import type { SidecarRouter } from "./ws/sidecar-contracts";

const log = getLogger(["hub", "credentials"]);

/**
 * After a credential's secret is rotated, deliver the new secret to every live
 * deployment in the tenant AND its descendants (which resolve an ancestor's
 * credential through the tenant walk-up) whose delivered refs
 * (`credentialRefs`) name the credential. The current material is pushed as a
 * merge. A deployment's child runs have no address and route through the
 * deployment's sidecar, so this push covers them. The material carries its
 * `secretVersion`, so a push that arrives after a later rotation's push cannot
 * restore the older secret.
 *
 * Callers fire this without awaiting, so it must never reject. A deployment
 * whose sidecar has no route fails its send; that is logged and not retried,
 * because the reconnect reconcile re-resolves the current secret.
 */
export async function pushCredentialRotation(
  db: DB["db"],
  sidecarRouter: Pick<SidecarRouter, "sendCredentialsUpdate">,
  tenantId: string,
  credentialId: string,
  credentialCipher: CredentialCipher,
): Promise<void> {
  let tenantIds: string[];
  try {
    tenantIds = await getDescendantTenants(db, tenantId);
  } catch (err: unknown) {
    log.warn`Failed to enumerate descendants for credential rotation: ${String(err)}`;
    return;
  }
  try {
    // Only a deployment anchor carries `credentialRefs`. A paused
    // deployment keeps them after its copy is removed, and removing a copy
    // retires the run key, so the key filter leaves out a deployment with no
    // copy to push to. The refs hold few ids and no index covers them, so the
    // credential filter runs here.
    const runs = await db
      .select({
        id: workflowRun.id,
        address: workflowRun.address,
        credentialRefs: workflowRun.credentialRefs,
      })
      .from(workflowRun)
      .where(
        and(
          inArray(workflowRun.tenantId, tenantIds),
          inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
          isNotNull(workflowRun.address),
          isNotNull(workflowRun.credentialRefs),
          runPrincipalHasActiveKey(workflowRun.tenantId, workflowRun.id),
        ),
      );
    const addresses = new Set<string>();
    for (const run of runs) {
      if (run.credentialRefs?.credentialIds.includes(credentialId) !== true) {
        continue;
      }
      // The isNotNull(address) filter guarantees a value; a null here is a
      // broken invariant, surfaced rather than silently skipped.
      if (run.address === null) {
        throw new Error(
          `live run ${run.id} matched the non-null-address filter but has a null address`,
        );
      }
      addresses.add(run.address);
    }
    if (addresses.size === 0) return;

    // Empty when the credential was removed after the rotation: its own
    // revoke push evicts it, so there is nothing to deliver.
    const materials = await reresolveCurrentMaterials(
      db,
      [credentialId],
      credentialCipher,
    );
    if (materials.length === 0) return;
    const delivery: CredentialDelivery = { bindings: [], materials };
    const results = await Promise.allSettled(
      [...addresses].map((address) =>
        deliverThenRevokeRemoved(db, sidecarRouter, address, { delivery }, [
          credentialId,
        ]),
      ),
    );
    for (const result of results) {
      if (result.status === "rejected") {
        log.warn`Failed to push rotated credential: ${String(result.reason)}`;
      }
    }
  } catch (err: unknown) {
    log.warn`Failed to push rotated credential: ${String(err)}`;
  }
}

/**
 * After a credential is deleted or deliberately revoked, evict it from every
 * live deployment in the tenant AND its descendants. A descendant resolves
 * an ancestor's tenant-owned credential through the tenant walk-up, so a
 * revoke in one tenant can affect a descendant's run. The push is a flat named
 * revocation: the child drops the credentialId's material and any binding that
 * references it, and a run that never held it no-ops. Because a flat revoke is
 * safe to broadcast, this needs no per-instance ledger of what was delivered.
 *
 * Callers fire this without awaiting, so it must never reject: a failure to
 * enumerate or push is logged and dropped. This closes the ONLINE revocation
 * window (a live deployment stops holding the credential now); the offline
 * window -- a run whose sidecar was disconnected when the revoke fired -- is
 * closed by the reconnect resync, not here.
 */
export async function pushCredentialRevoke(
  db: DB["db"],
  sidecarRouter: Pick<SidecarRouter, "sendCredentialsUpdate">,
  tenantId: string,
  credentialId: string,
): Promise<void> {
  let tenants: string[];
  try {
    tenants = await getDescendantTenants(db, tenantId);
  } catch (err: unknown) {
    log.warn`Failed to enumerate descendants for credential revoke: ${String(err)}`;
    return;
  }

  try {
    // Every live, addressable run in the subtree, deployment anchors included:
    // a deployed workflow is the primary credential consumer, and a flat revoke
    // is safe to deliver to any address -- a run that never held the credential
    // no-ops on it. "Live" includes a "deployed" anchor that no trigger has
    // started yet: it already holds its deploy-time credentials.
    const runs = await db.query.workflowRun.findMany({
      where: and(
        inArray(workflowRun.tenantId, tenants),
        inArray(workflowRun.status, [...liveWorkflowRunStatuses]),
        isNotNull(workflowRun.address),
      ),
      columns: { id: true, address: true },
    });

    const addresses = new Set<string>();
    for (const run of runs) {
      // The isNotNull(address) filter guarantees a value; a null here is a
      // broken invariant, surfaced rather than silently skipped.
      if (run.address === null) {
        throw new Error(
          `live run ${run.id} matched the non-null-address filter but has a null address`,
        );
      }
      addresses.add(run.address);
    }
    if (addresses.size === 0) return;

    const emptyDelivery: CredentialDelivery = { bindings: [], materials: [] };
    const results = await Promise.allSettled(
      [...addresses].map((address) =>
        sidecarRouter.sendCredentialsUpdate(address, emptyDelivery, [
          credentialId,
        ]),
      ),
    );
    for (const result of results) {
      if (result.status === "rejected") {
        log.warn`Failed to push credential revoke: ${String(result.reason)}`;
      }
    }
  } catch (err: unknown) {
    log.warn`Failed to push credential revoke: ${String(err)}`;
  }
}

/**
 * Revoke, on `agentAddress`, every id in `credentialIds` that is now removed
 * (deleted or `revoked`). A caller that delivered material it read EARLIER runs
 * this AFTER the delivery reaches the sidecar: a removal that committed before
 * this read is caught here, and one that commits after it is pushed by its own
 * online revoke, which the sidecar applies after the delivery because both ride
 * the address's ordered lane. Sends nothing when nothing was removed.
 *
 * Fire-and-forget safe: it never rejects; a failure is logged and dropped.
 */
export async function revokeRemovedCredentials(
  db: DB["db"],
  sidecarRouter: Pick<SidecarRouter, "sendCredentialsUpdate">,
  agentAddress: string,
  credentialIds: Iterable<string>,
): Promise<void> {
  try {
    const removed = await findRemovedCredentialIds(db, credentialIds);
    if (removed.length === 0) return;
    await sidecarRouter.sendCredentialsUpdate(
      agentAddress,
      { bindings: [], materials: [] },
      removed,
    );
  } catch (err: unknown) {
    log.warn`Failed to revoke removed credentials for ${agentAddress}: ${String(err)}`;
  }
}

/**
 * Bring a deployment's sidecar up to date with the credentials its deploy
 * frame delivered, once the deploy's initialization commits `credentialRefs`.
 * The frame carried material read during prepare. Until that commit, neither
 * the online revoke nor the rotation push can find the deployment, so a
 * credential removed or rotated in between is handled here: a removed one is
 * revoked, and a rotated one is re-sent at its current version. A change that
 * commits after this read is pushed by its own revoke or rotation, because
 * the refs are committed by then.
 *
 * It reads versions without decrypting, and re-resolves only the rotated
 * credentials. Fire-and-forget safe: it never rejects; a failure is logged and
 * dropped, and the reconnect reconcile re-resolves the current secrets.
 */
export async function recheckDeliveredCredentials(
  db: DB["db"],
  sidecarRouter: Pick<SidecarRouter, "sendCredentialsUpdate">,
  agentAddress: string,
  delivered: readonly Pick<
    CredentialMaterialEntry,
    "credentialId" | "secretVersion"
  >[],
  credentialCipher: CredentialCipher,
): Promise<void> {
  await revokeRemovedCredentials(
    db,
    sidecarRouter,
    agentAddress,
    delivered.map((material) => material.credentialId),
  );
  try {
    const rotated = await findRotatedCredentialIds(db, delivered);
    if (rotated.length === 0) return;
    const materials = await reresolveCurrentMaterials(
      db,
      rotated,
      credentialCipher,
    );
    if (materials.length === 0) return;
    await deliverThenRevokeRemoved(
      db,
      sidecarRouter,
      agentAddress,
      { delivery: { bindings: [], materials } },
      materials.map((material) => material.credentialId),
    );
  } catch (err: unknown) {
    log.warn`Failed to re-send rotated credentials to ${agentAddress}: ${String(err)}`;
  }
}

/**
 * Send a delivery of material read EARLIER, then re-check it with
 * `revokeRemovedCredentials`. Without the re-check, a removal that commits
 * after the read and is pushed while the delivery is in flight lands BEFORE the
 * delivery's upsert, and the upsert puts the removed secret back. The re-check
 * runs even when the send fails: a lost ack does not prove the sidecar did not
 * apply the delivery. The send's own failure still propagates.
 *
 * `upsertedCredentialIds` names the credential rows the delivery upserts. It
 * excludes hub run tokens, which are not credential rows: the re-check would
 * find no row for one and revoke it.
 */
async function deliverThenRevokeRemoved(
  db: DB["db"],
  sidecarRouter: Pick<SidecarRouter, "sendCredentialsUpdate">,
  agentAddress: string,
  frame: { delivery: CredentialDelivery; revoke?: string[] },
  upsertedCredentialIds: readonly string[],
): Promise<void> {
  try {
    await sidecarRouter.sendCredentialsUpdate(
      agentAddress,
      frame.delivery,
      frame.revoke,
    );
  } finally {
    await revokeRemovedCredentials(
      db,
      sidecarRouter,
      agentAddress,
      upsertedCredentialIds,
    );
  }
}

/**
 * Reconcile a reconnecting deployment's credentials against its deploy-time set.
 * Re-resolve the CURRENT material for every credentialId the deployment
 * persisted at deploy (`workflow_run.credentialRefs`), then push a MERGE that
 * upserts the survivors (picking up a same-id secret rotation) and REVOKES the
 * deploy-time ids that no longer resolve (deleted or revoked while the sidecar
 * was disconnected). Closes the OFFLINE revocation window (the online window is
 * closed by `pushCredentialRevoke`).
 *
 * Merge, not wholesale-replace: `credentialRefs` is only the deploy-time id set,
 * and the hub tokens below are not in it, so the reconcile names only what it
 * re-resolved. The merge upserts survivors and names the dead ids in `revoke`,
 * leaving anything else the child holds untouched. A hub token is never in
 * `revoke`: the Hub refuses a deleted one, so its material is inert. It does
 * NOT handle an id-CHANGING change of a deploy-time source (an offering
 * re-pointed to a provider with another credential): the new id is not in
 * `credentialRefs`, and a deployment resolves its sources only at deploy, so
 * the change reaches it at its next deploy.
 *
 * The run's hub credentials ride the same merge: its current run tokens when
 * it has any, and nothing when it has none. They are not credential rows, so
 * they never pass through the re-resolution.
 *
 * The upsert carries secrets read before the send, so a revoke that commits in
 * between could land first and be undone; the send therefore goes through
 * `deliverThenRevokeRemoved`, which re-checks the upserted ids after it.
 *
 * No-op when the run has no credential refs recorded, or its refs name
 * neither credentials nor hub consumers. Fire-and-forget
 * from the reconnect handler: it never rejects. A live-but-unresolvable credential (its provider vanished
 * or has no API base URL) makes `reresolveCurrentMaterials` throw, which aborts
 * the WHOLE reconcile (logged, not sent) so a partial set with a spurious
 * revoke never lands. This is deliberately all-or-nothing: one misconfigured
 * credential blocks this reconnect's revocation of the others too, trading
 * revocation timeliness for never falsely evicting a live credential. The next
 * reconnect (or an online revoke) retries.
 */
export async function pushCredentialReconcile(
  db: DB["db"],
  sidecarRouter: Pick<SidecarRouter, "sendCredentialsUpdate">,
  agentAddress: string,
  credentialCipher: CredentialCipher,
  loadRunCredentials: RunCredentialsLoader,
): Promise<void> {
  try {
    const run = await db.query.workflowRun.findFirst({
      where: eq(workflowRun.address, agentAddress),
      columns: { id: true, anchorRunId: true, credentialRefs: true },
    });
    if (run === undefined) return;
    const refs = run.credentialRefs;
    if (refs === null) return;
    const hubConsumers = hubConsumersOf(refs);
    if (refs.credentialIds.length === 0 && hubConsumers.length === 0) return;

    const materials = await reresolveCurrentMaterials(
      db,
      refs.credentialIds,
      credentialCipher,
    );
    const resolvedIds = new Set(
      materials.map((material) => material.credentialId),
    );
    // Deploy-time ids that no longer resolve: deleted or revoked while offline.
    const revoke = refs.credentialIds.filter((id) => !resolvedIds.has(id));
    // A binding whose credential dropped out of the re-resolution goes with it.
    const bindings = refs.bindings.filter((binding) =>
      resolvedIds.has(binding.credentialId),
    );
    // A run with no hub tokens gets nothing here, and no revoke either. The
    // tokens may not exist yet: the first trigger can mint them and deliver
    // them on its barrier after this read. A token the hub deleted is refused
    // by the hub, so the material a revoke would remove is already inert.
    // The tokens are loaded for the placement current now. The send checks
    // the routed copy is still current after this load, so a copy the run
    // has left gets nothing minted for the new one.
    const [placement] =
      hubConsumers.length > 0 && run.anchorRunId !== null
        ? await db
            .select({
              allocationId: sidecarAllocation.id,
              generation: sidecarAllocation.generation,
            })
            .from(sidecarAllocation)
            .where(
              and(
                eq(sidecarAllocation.anchorRunId, run.anchorRunId),
                eq(sidecarAllocation.status, "allocated"),
              ),
            )
        : [];
    const hub =
      placement === undefined
        ? null
        : await loadRunCredentials(run.id, placement);
    const delivery = withRunCredentials({ bindings, materials }, hub);

    await deliverThenRevokeRemoved(
      db,
      sidecarRouter,
      agentAddress,
      { delivery, ...(revoke.length > 0 ? { revoke } : {}) },
      [...resolvedIds],
    );
  } catch (err: unknown) {
    log.warn`Failed to reconcile credentials for ${agentAddress}: ${String(err)}`;
  }
}
