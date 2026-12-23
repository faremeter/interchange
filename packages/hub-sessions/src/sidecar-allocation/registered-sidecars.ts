import { and, eq } from "drizzle-orm";

import { authorize, HUB_CONDITION_REGISTRY } from "@intx/authz";
import { sha256 } from "@intx/crypto";
import {
  createGrantStore,
  createSidecarRegistrationStore,
  readDeploymentWork,
  readProbeWork,
  registeredSidecar,
  type DB,
  type RegisteredSidecar,
  type RegisteringCustodian,
  type SidecarProvisionerBinding,
} from "@intx/db";
import { principal, sidecar } from "@intx/db/schema";
import { getLogger } from "@intx/log";
import {
  adapterManifestDigest,
  REGISTERED_SIDECAR_HINT,
  registeredSidecarHint,
  type AdapterManifest,
  type SidecarRegistrationResponse,
} from "@intx/types";
import type { GrantStore } from "@intx/types/authz";

import type {
  SidecarAllocationRouter,
  SidecarRouter,
} from "../ws/sidecar-contracts";
import type {
  EnsureSidecarResult,
  SidecarProvisioner,
  SidecarProvisionerHost,
} from "./contracts";
import { runSidecarOperation } from "./operation";
import { randomSidecarId, randomSidecarToken } from "./sidecar-credentials";

const logger = getLogger(["hub", "sidecar-registration"]);

// A sync waits behind its connection's other frames, which the machine's
// holder controls, so the sweep and an unregister wait this long at most.
const REVOKED_SIDECAR_SYNC_WAIT_MS = 5_000;

type RevokedSidecarRouter = Pick<SidecarRouter, "disconnectSidecar"> &
  Pick<SidecarAllocationRouter, "syncSidecar" | "holdsAllocatedBinding">;

const REGISTERED_SIDECAR_BINDING = {
  provisionerId: REGISTERED_SIDECAR_HINT,
  provisionerApiVersion: 2,
  provisionerBindingFingerprint: "registered:v1",
} as const satisfies SidecarProvisionerBinding;

/** The grant registering a sidecar for this custodian needs on `sidecar:*`. */
export function sidecarRegistrationAction(
  custodian: RegisteringCustodian,
): "create" | "manage" {
  return custodian.kind === "tenant" ? "manage" : "create";
}

/**
 * Whether whoever registered a sidecar is still active and still holds the
 * grant registering it needed. A sidecar that fails it takes no work, since
 * everything it is sent reaches that person, and connects only to hand back
 * cleanup.
 */
export type RegisteredSidecarAuthorizer = (
  registered: RegisteredSidecar,
) => Promise<boolean>;

export function createRegisteredSidecarAuthorizer({
  db,
  grantStore = createGrantStore(db),
}: {
  readonly db: DB["db"];
  readonly grantStore?: GrantStore;
}): RegisteredSidecarAuthorizer {
  return async ({ custodian, registeredByPrincipalId }) => {
    if (registeredByPrincipalId === null) return false;
    const [registrar] = await db
      .select({ status: principal.status })
      .from(principal)
      .where(eq(principal.id, registeredByPrincipalId));
    if (registrar?.status !== "active") return false;
    const result = await authorize(
      grantStore,
      registeredByPrincipalId,
      custodian.tenantId,
      "sidecar:*",
      sidecarRegistrationAction(custodian),
      { conditions: HUB_CONDITION_REGISTRY },
    );
    return result.effect === "allow";
  };
}

/** The sidecar columns `SidecarHostingCheck.mayHostWork` reads. */
export const sidecarHostingColumns = {
  id: true,
  retiredAt: true,
  custodianTenantId: true,
  custodianPrincipalId: true,
  registeredByPrincipalId: true,
} as const;

type SidecarHostingRow = Parameters<typeof registeredSidecar>[0] & {
  readonly retiredAt: Date | null;
};

export type SidecarHostingCheck = {
  mayHostWork(row: SidecarHostingRow): Promise<boolean>;
  /** True for a sidecar that does not exist, which hosts nothing to protect. */
  sidecarMayHostWork(sidecarId: string): Promise<boolean>;
};

/**
 * Whoever controls a registered sidecar's machine reads all it is sent, so one
 * that was unregistered, or whose registrar may no longer run work on it, may
 * host only its cleanup. An operator's sidecar may always host work.
 */
export function createSidecarHostingCheck({
  db,
  authorizeRegisteredSidecar,
}: {
  readonly db: DB["db"];
  readonly authorizeRegisteredSidecar: RegisteredSidecarAuthorizer;
}): SidecarHostingCheck {
  async function mayHostWork(row: SidecarHostingRow): Promise<boolean> {
    const registered = registeredSidecar(row);
    if (registered === null) return true;
    return row.retiredAt === null && authorizeRegisteredSidecar(registered);
  }
  return {
    mayHostWork,
    async sidecarMayHostWork(sidecarId) {
      const row = await db.query.sidecar.findFirst({
        columns: sidecarHostingColumns,
        where: eq(sidecar.id, sidecarId),
      });
      return row === undefined || mayHostWork(row);
    },
  };
}

/**
 * Places work on a connected registered sidecar with a free slot whose
 * custodian may run it and whose registrar is still authorized. It starts and
 * stops nothing, so a destroy leaves the sidecar running and the Hub removes
 * the deployment over its connection. Once the sidecar is unregistered or
 * revoked, what is left on its machine is the custodian's to remove.
 */
export function createRegisteredSidecarProvisioner({
  db,
  authorizeRegisteredSidecar,
}: {
  readonly db: DB["db"];
  readonly authorizeRegisteredSidecar: RegisteredSidecarAuthorizer;
}): SidecarProvisioner {
  const store = createSidecarRegistrationStore(db);
  const { mayHostWork } = createSidecarHostingCheck({
    db,
    authorizeRegisteredSidecar,
  });
  let host: SidecarProvisionerHost | undefined;

  return {
    id: REGISTERED_SIDECAR_BINDING.provisionerId,
    apiVersion: REGISTERED_SIDECAR_BINDING.provisionerApiVersion,
    bindingFingerprint:
      REGISTERED_SIDECAR_BINDING.provisionerBindingFingerprint,
    // The Hub cannot check what a machine it does not run guarantees.
    capabilities: [],
    attach(attached) {
      host = attached;
    },
    async ensure(request) {
      if (host === undefined)
        throw new Error("The registered sidecar provisioner is not attached");
      const hint = registeredSidecarHint(request.placementHint);
      if (hint === null)
        return rejected(
          "registered_sidecar_not_requested",
          "The placement hint does not ask for a registered sidecar",
          false,
        );
      // A probe has no launch spec, and its ensure names it as the allocation.
      const work =
        (await readDeploymentWork(db, request)) ??
        (await readProbeWork(db, request.allocationId));
      if (work === undefined)
        throw new Error(
          `Allocation ${request.allocationId} is neither a deployment nor a probe`,
        );
      const [person] = await db
        .select({ status: principal.status })
        .from(principal)
        .where(
          and(
            eq(principal.id, work.principalId),
            eq(principal.tenantId, work.tenantId),
          ),
        );
      if (person?.status !== "active")
        return rejected(
          "registered_sidecar_not_allowed",
          `Principal ${work.principalId}, whom this work is for, is not active`,
          false,
        );
      const [placeable, digest] = await Promise.all([
        store.placeable({
          binding: REGISTERED_SIDECAR_BINDING,
          work,
          ...(hint.label !== undefined ? { label: hint.label } : {}),
        }),
        adapterManifestDigest(request.adapterManifest),
      ]);
      const listed =
        placeable.length === 0
          ? []
          : await host.listSidecars({
              sidecarIds: placeable.map((candidate) => candidate.sidecarId),
            });
      const views = new Map(listed.map((view) => [view.sidecarId, view]));
      const connected = placeable.flatMap((candidate) => {
        const view = views.get(candidate.sidecarId);
        // Capacity is known only for a sidecar connected to this Hub.
        return view?.capacity === undefined || view.retired
          ? []
          : [{ candidate, view, capacity: view.capacity }];
      });
      const ready = connected.flatMap(({ candidate, view, capacity }) => {
        if (view.adapterManifestDigest !== digest) return [];
        const free = capacity.maxActiveDeployments - capacity.activeDeployments;
        return free > 0 ? [{ ...candidate, free }] : [];
      });
      const authorizedSince = await store.readTime();
      const authorized = await Promise.all(
        ready.map(authorizeRegisteredSidecar),
      );
      const candidates = ready
        .filter((_, index) => authorized[index])
        .sort(byPreference);
      // The Hub places work only on a sidecar whose reconnect window is open,
      // and one revoked since it was authorized keeps it ended.
      for (const { sidecarId } of candidates)
        if (await store.reopenReconnectWindow(sidecarId, authorizedSince))
          return { kind: "accepted", sidecarId };
      // A sidecar left on the manifest an operator replaced stays connected
      // but takes no work, which its owner cannot tell from it being gone.
      const outdated = (
        await Promise.all(
          connected
            .filter(({ view }) => view.adapterManifestDigest !== digest)
            .map(({ candidate }) => authorizeRegisteredSidecar(candidate)),
        )
      ).filter(Boolean).length;
      return rejected(
        "no_registered_sidecar",
        [
          `No registered sidecar${hint.label !== undefined ? ` labelled ${hint.label}` : ""} that may run this work is connected with a free slot`,
          ...(work.tenantSidecarsOnly
            ? [
                "only a tenant's sidecar may run it, since one had this work or the run that deployed it",
              ]
            : []),
          ...(outdated > 0
            ? [
                `${String(outdated)} connected that may run it ${outdated === 1 ? "loads another adapter manifest and takes" : "load another adapter manifest and take"} work once restarted with the Hub's current one`,
              ]
            : []),
        ].join("; "),
        true,
      );
    },
    async destroy(request) {
      const row = await db.query.sidecar.findFirst({
        columns: { ...sidecarHostingColumns, reconnectWindowEndedAt: true },
        where: eq(sidecar.id, request.sidecarId),
      });
      // Only a sidecar that may still host work gets its deployment removed
      // over its connection. The machine of one that may not can be gone for
      // good, so waiting for it would hold its cleanup for nothing. An ended
      // window counts as revoked: a wait started now would outlast the next
      // revocation, which wakes only the work of a window it ends.
      const removesOverConnection =
        row !== undefined &&
        registeredSidecar(row) !== null &&
        row.reconnectWindowEndedAt === null &&
        (await mayHostWork(row));
      return {
        kind: "destroyed",
        cleanup: removesOverConnection ? "required" : "confirmed",
      };
    },
  };
}

/**
 * Ends the work of each revoked registered sidecar connected to this Hub or
 * hosting work, as unregistering it would, and restores the reconnect window
 * of one that may take work again. Losing a grant has no event of its own,
 * and the run token of work left waiting would stay valid. Also closes the
 * connection of a sidecar deleted with its principal custodian on another Hub,
 * and sends new Hub tokens to runs that stayed connected here through a
 * revocation that dropped theirs.
 */
export async function syncRevokedSidecars({
  db,
  router,
  authorizeRegisteredSidecar,
  resyncCredentials,
  syncWaitMs = REVOKED_SIDECAR_SYNC_WAIT_MS,
}: {
  readonly db: DB["db"];
  readonly router: Pick<SidecarRouter, "getConnectedSidecars"> &
    RevokedSidecarRouter;
  readonly authorizeRegisteredSidecar: RegisteredSidecarAuthorizer;
  /** Sends a run its current credentials. Never throws. */
  readonly resyncCredentials: (agentAddress: string) => void;
  readonly syncWaitMs?: number;
}): Promise<void> {
  const store = createSidecarRegistrationStore(db);
  const connectedSidecarIds = router.getConnectedSidecars();
  for (const sidecarId of await store.listDeleted(connectedSidecarIds))
    router.disconnectSidecar(sidecarId);
  const authorizedSince = await store.readTime();
  const registered = await store.listForRevocationCheck(connectedSidecarIds);
  const revokedSidecarIds: string[] = [];
  // One at a time: a role change can revoke many sidecars at once, and each
  // check takes database connections every Hub shares.
  for (const candidate of registered) {
    try {
      const revoked =
        candidate.retired || !(await authorizeRegisteredSidecar(candidate));
      if (!revoked) {
        if (candidate.reconnectWindowEnded)
          await store.reopenReconnectWindow(
            candidate.sidecarId,
            authorizedSince,
          );
        continue;
      }
      // Unregistering already ended a retired sidecar's work.
      if (!candidate.retired)
        await store.closeReconnectWindow({
          sidecarId: candidate.sidecarId,
          isConnected: (target) => router.holdsAllocatedBinding(target),
        });
    } catch (error) {
      logger.warn`Could not check revoked sidecar ${candidate.sidecarId}: ${error instanceof Error ? error.message : String(error)}`;
      continue;
    }
    revokedSidecarIds.push(candidate.sidecarId);
  }
  // Together: each sync waits behind its own connection's frames.
  await Promise.all(
    revokedSidecarIds.map((sidecarId) =>
      syncRevoked(router, sidecarId, syncWaitMs),
    ),
  );
  // Read from the tokens, not from the windows reopened above: placing work
  // reopens one too, and so does another Hub, which cannot reach these runs.
  for (const address of await store.listRunsMissingTokenSecrets(
    connectedSidecarIds,
  ))
    resyncCredentials(address);
}

// Connected work has no deadline to end it, so a connection that does not
// drop it in time is closed, and the work ends as if the sidecar had dropped.
async function syncRevoked(
  router: RevokedSidecarRouter,
  sidecarId: string,
  waitMs: number,
): Promise<void> {
  try {
    await runSidecarOperation(
      `Sync of revoked sidecar ${sidecarId}`,
      waitMs,
      () => router.syncSidecar(sidecarId),
    );
  } catch (error) {
    logger.warn`Closing the connection of revoked sidecar ${sidecarId}: ${error instanceof Error ? error.message : String(error)}`;
    router.disconnectSidecar(sidecarId);
  }
}

/** Sidecars of the principal the work is for first, then the one with the most free slots. */
function byPreference(
  left: RegisteredSidecar & { readonly free: number },
  right: RegisteredSidecar & { readonly free: number },
): number {
  const own = (candidate: RegisteredSidecar) =>
    candidate.custodian.kind === "principal" ? 0 : 1;
  return (
    own(left) - own(right) ||
    right.free - left.free ||
    left.sidecarId.localeCompare(right.sidecarId)
  );
}

function rejected(
  code: string,
  message: string,
  retryable: boolean,
): EnsureSidecarResult {
  return { kind: "rejected", code, message, retryable };
}

export type SidecarRegistrationService = {
  /** The adapter manifest a registered sidecar must load to take work. */
  readonly adapterManifest: AdapterManifest | undefined;
  /** Whether a sidecar reporting this digest loaded `adapterManifest`. */
  loadsCurrentAdapterManifest(digest: string): Promise<boolean>;
  register(args: {
    readonly custodian: RegisteringCustodian;
    readonly registeredByPrincipalId: string;
    readonly labels: readonly string[];
  }): Promise<SidecarRegistrationResponse>;
  /**
   * Retires the sidecar and ends its work as if the sidecar had stopped for
   * good. Returns false when the caller may see no such sidecar.
   */
  unregister(args: {
    readonly sidecarId: string;
    readonly tenantId: string;
    readonly principalId: string;
    readonly allInTenant: boolean;
  }): Promise<boolean>;
};

export type SidecarRegistrationServiceDeps = {
  readonly db: DB["db"];
  readonly router: RevokedSidecarRouter;
  readonly hubWebSocketUrl: string;
  readonly adapterManifest?: AdapterManifest;
  readonly createSidecarId?: () => string;
  readonly createToken?: () => string;
  readonly syncWaitMs?: number;
};

export function createSidecarRegistrationService({
  db,
  router,
  hubWebSocketUrl,
  adapterManifest,
  createSidecarId = randomSidecarId,
  createToken = randomSidecarToken,
  syncWaitMs = REVOKED_SIDECAR_SYNC_WAIT_MS,
}: SidecarRegistrationServiceDeps): SidecarRegistrationService {
  const store = createSidecarRegistrationStore(db);
  const digest = adapterManifestDigest(adapterManifest);

  return {
    adapterManifest,
    async loadsCurrentAdapterManifest(reported) {
      return reported === (await digest);
    },
    async register({ custodian, registeredByPrincipalId, labels }) {
      const sidecarId = createSidecarId();
      const token = createToken();
      await store.register({
        sidecarId,
        tokenHashSha256: await sha256(token),
        custodian,
        registeredByPrincipalId,
        labels: [...new Set(labels)],
        binding: REGISTERED_SIDECAR_BINDING,
        adapterManifestDigest: await digest,
      });
      return {
        sidecarId,
        token,
        hubWebSocketUrl,
        ...(adapterManifest !== undefined ? { adapterManifest } : {}),
      };
    },
    async unregister(args) {
      if (
        !(await store.unregister({
          ...args,
          isConnected: (target) => router.holdsAllocatedBinding(target),
        }))
      )
        return false;
      // A sidecar connected to another Hub stops its work at that Hub's next
      // sweep.
      await syncRevoked(router, args.sidecarId, syncWaitMs);
      return true;
    },
  };
}
