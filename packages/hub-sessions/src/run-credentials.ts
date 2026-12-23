import { readRunPlacement, type DB, type RunTokenStore } from "@intx/db";
import { deriveRunPrincipalId } from "@intx/hub-common";
import {
  HUB_CREDENTIAL_HANDLE,
  hubCredentialId,
  type CredentialDelivery,
} from "@intx/types/credential-delivery";

import type { SidecarHostingCheck } from "./sidecar-allocation/registered-sidecars";

/**
 * Load the hub credentials of a deployment's run for the placement they are
 * sent to: one origin-pinned `http` credential for each consumer that holds a
 * run token, bound to the reserved hub handle. Null when the run has no
 * tokens -- it declares no hub access, its principal does not exist yet, or
 * teardown deleted them -- is no longer placed there, or runs on a sidecar
 * that may no longer host work.
 */
export type RunCredentialsLoader = (
  runId: string,
  placement: { readonly allocationId: string; readonly generation: number },
) => Promise<CredentialDelivery | null>;

/**
 * Add a run's hub credentials, when it has any, to a delivery. A hub id
 * (`hub:<consumer>`) never names a catalog credential, so appending them is a
 * merge.
 */
export function withRunCredentials(
  delivery: CredentialDelivery,
  hub: CredentialDelivery | null,
): CredentialDelivery {
  if (hub === null) return delivery;
  return {
    bindings: [...delivery.bindings, ...hub.bindings],
    materials: [...delivery.materials, ...hub.materials],
  };
}

export type CreateRunCredentialsLoaderDeps = {
  db: DB["db"];
  runTokenStore: RunTokenStore;
  /** The origin a sidecar reaches the hub REST API at. */
  hubApiOrigin: string;
  sidecarMayHostWork: SidecarHostingCheck["sidecarMayHostWork"];
};

export function createRunCredentialsLoader({
  db,
  runTokenStore,
  hubApiOrigin,
  sidecarMayHostWork,
}: CreateRunCredentialsLoaderDeps): RunCredentialsLoader {
  return async (runId, placement) => {
    const run = await readRunPlacement(db, runId, placement);
    if (
      run === null ||
      run.sidecarId === null ||
      !(await sidecarMayHostWork(run.sidecarId))
    )
      return null;
    // The same derivation that names the principal the tokens were minted for.
    const principalId = await deriveRunPrincipalId(run.tenantId, runId);
    // A copy the run has left, even one another Hub still routes to, never
    // gets a secret minted after the move. Only a new secret needs the lock,
    // so other deliveries do not wait behind a pack commit.
    const tokens = await db.transaction((tx) =>
      runTokenStore.loadDelivery(
        principalId,
        tx,
        async (forNewSecret) =>
          (await readRunPlacement(tx, runId, placement, {
            lock: forNewSecret,
          })) !== null,
      ),
    );
    if (tokens.length === 0) return null;
    return {
      bindings: tokens.map((token) => ({
        handle: HUB_CREDENTIAL_HANDLE,
        credentialId: hubCredentialId(token.consumer),
        consumer: token.consumer,
      })),
      materials: tokens.map((token) => ({
        credentialId: hubCredentialId(token.consumer),
        providerKey: "http",
        origin: hubApiOrigin,
        secret: token.token,
      })),
    };
  };
}
