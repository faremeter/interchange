import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { eq } from "drizzle-orm";

import { createInMemoryGrantStore } from "@intx/authz";
import { sha256 } from "@intx/crypto";
import {
  createRunTokenStore,
  createSidecarAllocationStore,
  createSidecarRegistrationStore,
  readRunPlacement,
  SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
  SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
  SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
} from "@intx/db";
import {
  asset,
  principal,
  sidecar,
  sidecarAllocation,
  workflowDefinition,
  workflowPendingProjection,
  workflowProbe,
} from "@intx/db/schema";
import {
  createRegisteredSidecarAuthorizer,
  createRegisteredSidecarProvisioner,
  createSidecarCredentialResolver,
  createSidecarRegistrationService,
  syncRevokedSidecars,
  type EnsureSidecarRequest,
  type RegisteredSidecarAuthorizer,
  type SidecarProvisioner,
} from "@intx/hub-sessions";
import { createTestCredentialCipher } from "@intx/test-harness/crypto";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedPrincipal,
  seedTenants,
  seedWorkflowRun,
  seedWorkflowRunLaunchSpec,
} from "@intx/test-harness/seed";
import type { RegisteringCustodian } from "@intx/db";
import type { GrantRule } from "@intx/types/authz";
import { DEFAULT_SIDECAR_CAPACITY } from "@intx/types/sidecar";

const TENANT_ID = "tnt-registered";
const OTHER_TENANT_ID = "tnt-registered-other";
const OWNER_ID = "prn-owner";
const OTHER_ID = "prn-other";
const NEWCOMER_ID = "prn-newcomer";
const OUTSIDER_ID = "prn-outsider";
const ADMIN_ID = "prn-admin";
const PROBED_ASSET_ID = "ast-probed";

function notImpl(name: string): never {
  throw new Error(`mock: ${name} not implemented`);
}

function sidecarGrant(principalId: string, action: string): GrantRule {
  return {
    id: `grant-${principalId}-sidecar-${action}`,
    resource: "sidecar:*",
    action,
    effect: "allow",
    origin: "system",
    conditions: null,
    expiresAt: null,
    roleId: null,
    principalId,
  };
}

describe.skipIf(!harnessDbEnvAvailable())("registered sidecars", () => {
  let h: TestDb;
  let provisioner: (
    authorize: RegisteredSidecarAuthorizer,
  ) => SidecarProvisioner;
  let pool: SidecarProvisioner;
  let authorizeRegisteredSidecar: RegisteredSidecarAuthorizer;
  let grants: GrantRule[];
  // Sidecars connected to this Hub, with their free active slots.
  let connected: Map<string, number>;
  let synced: string[];
  let disconnected: string[];
  let resynced: string[];
  let probes: number;

  beforeAll(async () => {
    h = await createTestDb();
  });

  afterAll(async () => {
    await h.close();
  });

  beforeEach(async () => {
    await h.reset();
    await seedTenants(h.db, [{ id: TENANT_ID }, { id: OTHER_TENANT_ID }]);
    for (const id of [OWNER_ID, OTHER_ID, NEWCOMER_ID, ADMIN_ID])
      await seedPrincipal(h.db, { id, tenantId: TENANT_ID });
    await seedPrincipal(h.db, { id: OUTSIDER_ID, tenantId: OTHER_TENANT_ID });
    await seedAsset(h.db, {
      id: PROBED_ASSET_ID,
      tenantId: TENANT_ID,
      kind: "workflow",
      name: "probed",
    });
    probes = 0;
    connected = new Map();
    synced = [];
    disconnected = [];
    resynced = [];
    held = new Set();
    const allocations = createSidecarAllocationStore(h.db, {
      getSidecarInventory: (sidecarId) => {
        const slots = connected.get(sidecarId);
        return slots === undefined
          ? undefined
          : {
              capacity: {
                ...DEFAULT_SIDECAR_CAPACITY,
                maxActiveDeployments: slots,
              },
              retainedIncarnations: [],
            };
      },
    });
    grants = [
      ...[OWNER_ID, OTHER_ID, NEWCOMER_ID].map((id) =>
        sidecarGrant(id, "create"),
      ),
      sidecarGrant(ADMIN_ID, "manage"),
      sidecarGrant(OUTSIDER_ID, "manage"),
    ];
    authorizeRegisteredSidecar = createRegisteredSidecarAuthorizer({
      db: h.db,
      grantStore: createInMemoryGrantStore(grants),
    });
    provisioner = (authorize) => {
      const attached = createRegisteredSidecarProvisioner({
        db: h.db,
        authorizeRegisteredSidecar: authorize,
      });
      attached.attach?.({
        listSidecars: (options) =>
          allocations.listProvisionerSidecars(
            {
              provisionerId: attached.id,
              provisionerApiVersion: attached.apiVersion,
              provisionerBindingFingerprint: attached.bindingFingerprint,
            },
            options,
          ),
        retireIfIdle: () => notImpl("retireIfIdle"),
        sidecarStopped: () => notImpl("sidecarStopped"),
      });
      return attached;
    };
    pool = provisioner(authorizeRegisteredSidecar);
  });

  // Allocations whose sidecar is connected to this Hub.
  let held: Set<string>;
  const router = {
    getConnectedSidecars: () => [...connected.keys()],
    syncSidecar: async (sidecarId: string) => {
      synced.push(sidecarId);
    },
    disconnectSidecar: (sidecarId: string) => {
      disconnected.push(sidecarId);
    },
    holdsAllocatedBinding: ({ allocationId }: { allocationId: string }) =>
      held.has(allocationId),
  };

  const sweep = (
    overrides: Partial<Parameters<typeof syncRevokedSidecars>[0]> = {},
  ) =>
    syncRevokedSidecars({
      db: h.db,
      router,
      authorizeRegisteredSidecar,
      resyncCredentials: (address) => {
        resynced.push(address);
      },
      ...overrides,
    });

  function registrationService(sidecarId = "sc-unused") {
    return createSidecarRegistrationService({
      db: h.db,
      router,
      hubWebSocketUrl: "wss://hub.example/api/sidecars/ws",
      createSidecarId: () => sidecarId,
      createToken: () => `intx_sc_${sidecarId}`,
    });
  }

  async function register(
    sidecarId: string,
    custodian: RegisteringCustodian,
    labels: readonly string[] = [],
    { connect = true } = {},
  ): Promise<void> {
    await registrationService(sidecarId).register({
      custodian,
      registeredByPrincipalId:
        custodian.kind === "principal"
          ? custodian.principalId
          : custodian.tenantId === TENANT_ID
            ? ADMIN_ID
            : OUTSIDER_ID,
      labels,
    });
    if (connect) connected.set(sidecarId, 1);
  }

  const tenantSidecar = { kind: "tenant", tenantId: TENANT_ID } as const;
  const personal = (principalId: string) =>
    ({ kind: "principal", tenantId: TENANT_ID, principalId }) as const;

  function ensure(
    principalId: string,
    placementHint: string | undefined,
    overrides: Partial<EnsureSidecarRequest> = {},
    through: SidecarProvisioner = pool,
  ) {
    return through.ensure({
      allocationId: "alc-1",
      generation: 1,
      tenantId: TENANT_ID,
      anchorRunId: "run-1",
      principalId,
      ...(placementHint !== undefined ? { placementHint } : {}),
      sidecarId: "sc-offered",
      token: "intx_sc_offered",
      hubWebSocketUrl: "wss://hub.example/api/sidecars/ws",
      ...overrides,
    });
  }

  async function ensureProbe(
    principalId: string,
    placementHint: string | undefined,
    overrides: Partial<EnsureSidecarRequest> = {},
    {
      through = pool,
      tenantSidecarsOnly = false,
    }: { through?: SidecarProvisioner; tenantSidecarsOnly?: boolean } = {},
  ) {
    probes += 1;
    const id = `alc-probe-${String(probes)}`;
    await h.db.insert(workflowProbe).values({
      id,
      tenantId: TENANT_ID,
      principalId,
      tenantSidecarsOnly,
      definitionAssetId: PROBED_ASSET_ID,
      source: { kind: "registry", registry: "npmjs" },
      entry: "./workflow.js",
      provisionerId: pool.id,
      provisionerApiVersion: 2,
      provisionerBindingFingerprint: pool.bindingFingerprint,
      adapterManifestDigest: "digest",
    });
    return ensure(
      principalId,
      placementHint,
      { allocationId: id, anchorRunId: id, ...overrides },
      through,
    );
  }

  test("places work on the deployer's own sidecar first, then the tenant's", async () => {
    // The tenant's sidecar sorts first by id and has more free slots, so only
    // the own-first rule picks the personal ones.
    await register("sc-a-tenant", tenantSidecar);
    connected.set("sc-a-tenant", 2);
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-other", personal(OTHER_ID));

    expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-owner",
    });
    expect(await ensureProbe(OTHER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-other",
    });
    expect(await ensureProbe(NEWCOMER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-a-tenant",
    });
  });

  test("otherwise places work on the sidecar with the most free slots", async () => {
    await register("sc-a-tenant", tenantSidecar);
    await register("sc-b-tenant", tenantSidecar);
    connected.set("sc-b-tenant", 2);

    expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-b-tenant",
    });
  });

  test("a label in the hint selects only sidecars carrying it", async () => {
    await register("sc-owner", personal(OWNER_ID), ["laptop"]);
    await register("sc-tenant", tenantSidecar, ["gpu"]);

    expect(await ensureProbe(OWNER_ID, "registered:gpu")).toEqual({
      kind: "accepted",
      sidecarId: "sc-tenant",
    });
    expect(await ensureProbe(OWNER_ID, "registered:phone")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
      retryable: true,
    });
  });

  test("never places work on another principal's or another tenant's sidecar", async () => {
    await register("sc-other", personal(OTHER_ID));
    await register("sc-outside", { kind: "tenant", tenantId: OTHER_TENANT_ID });

    expect(await ensureProbe(OWNER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });
  });

  test("skips a sidecar that is disconnected, full, or booted with another manifest", async () => {
    await register("sc-owner", personal(OWNER_ID), [], { connect: false });
    await register("sc-tenant", tenantSidecar);
    connected.set("sc-tenant", 0);
    expect(await ensureProbe(OWNER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });

    connected.set("sc-tenant", 1);
    const replaced = {
      adapterManifest: [
        { provider: "custom", specifier: "custom-adapter", export: "x" },
      ],
    } satisfies Partial<EnsureSidecarRequest>;
    const outdated = await ensureProbe(OWNER_ID, "registered", replaced);
    expect(outdated).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });
    expect(outdated.kind === "rejected" && outdated.message).toEndWith(
      "; 1 connected that may run it loads another adapter manifest and takes work once restarted with the Hub's current one",
    );
    expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-tenant",
    });
  });

  test("names only connected sidecars that may run the work when their manifest is outdated", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-tenant", tenantSidecar);
    await register("sc-other", personal(OTHER_ID));
    const replaced = {
      adapterManifest: [
        { provider: "custom", specifier: "custom-adapter", export: "x" },
      ],
    } satisfies Partial<EnsureSidecarRequest>;
    const message = async () => {
      const result = await ensureProbe(OWNER_ID, "registered", replaced);
      return result.kind === "rejected" ? result.message : undefined;
    };

    expect(await message()).toContain("; 2 connected that may run it load ");
    grants.splice(
      grants.findIndex((grant) => grant.principalId === OWNER_ID),
      1,
    );
    expect(await message()).toContain("; 1 connected that may run it loads ");
    grants.splice(
      grants.findIndex((grant) => grant.principalId === ADMIN_ID),
      1,
    );
    expect(await message()).toBe(
      "No registered sidecar that may run this work is connected with a free slot",
    );
  });

  test("a sidecar whose registrar lost the grant or left takes no work", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-tenant", tenantSidecar);
    const resolver = createSidecarCredentialResolver({
      db: h.db,
      authorizeRegisteredSidecar,
    });
    expect(await resolver.resolve("intx_sc_sc-owner")).toEqual({
      sidecarId: "sc-owner",
    });

    grants.splice(
      grants.findIndex((grant) => grant.principalId === OWNER_ID),
      1,
    );
    expect(await resolver.resolve("intx_sc_sc-owner")).toEqual({
      sidecarId: "sc-owner",
      retired: true,
    });
    expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-tenant",
    });

    await h.db
      .update(principal)
      .set({ status: "deactivated" })
      .where(eq(principal.id, ADMIN_ID));
    expect(await resolver.resolve("intx_sc_sc-tenant")).toEqual({
      sidecarId: "sc-tenant",
      retired: true,
    });
    expect(await ensureProbe(OWNER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });
  });

  // Deploys run-1 for OWNER_ID from an asset whose creator's authority it
  // delegates.
  async function deployDelegatingCreator(creatorPrincipalId: string) {
    await seedAsset(h.db, {
      id: "ast-delegating",
      tenantId: TENANT_ID,
      kind: "workflow",
      name: "delegating",
      creatorPrincipalId,
    });
    await h.db.insert(workflowDefinition).values({
      id: "def-delegating",
      tenantId: TENANT_ID,
      name: "delegating",
      assetId: "ast-delegating",
    });
    await seedWorkflowRun(h.db, {
      id: "run-1",
      anchorRunId: "run-1",
      tenantId: TENANT_ID,
      definitionId: "def-delegating",
    });
    await seedWorkflowRunLaunchSpec(h.db, {
      anchorRunId: "run-1",
      sourceAuthorityPrincipalId: OWNER_ID,
      grantSnapshot: {
        perStep: [],
        grantRequirements: [{ resource: "*", action: "*", source: "creator" }],
      },
    });
  }

  test("work delegating its creator's authority goes only to the creator's own sidecar", async () => {
    await register("sc-tenant", tenantSidecar);
    await register("sc-owner", personal(OWNER_ID), [], { connect: false });
    await deployDelegatingCreator(OWNER_ID);

    expect(await ensure(OWNER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });
    connected.set("sc-owner", 1);
    expect(await ensure(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-owner",
    });

    await h.db
      .update(asset)
      .set({ creatorPrincipalId: OTHER_ID })
      .where(eq(asset.id, "ast-delegating"));
    expect(await ensure(OWNER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });
  });

  test("places a deployment for the person it acts for, and nowhere once they are inactive", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await seedWorkflowRun(h.db, {
      id: "run-1",
      anchorRunId: "run-1",
      tenantId: TENANT_ID,
    });
    await seedWorkflowRunLaunchSpec(h.db, {
      anchorRunId: "run-1",
      sourceAuthorityPrincipalId: OTHER_ID,
      grantSnapshot: { perStep: [], grantRequirements: [] },
      placementHint: "registered",
      actingForPrincipalId: OWNER_ID,
    });

    expect(await ensure(OTHER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-owner",
    });

    await h.db
      .update(principal)
      .set({ status: "suspended" })
      .where(eq(principal.id, OWNER_ID));
    expect(await ensure(OTHER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "registered_sidecar_not_allowed",
    });
  });

  test("work a tenant's sidecar had goes only to a tenant's sidecar", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-tenant", tenantSidecar);
    await seedWorkflowRun(h.db, {
      id: "run-1",
      anchorRunId: "run-1",
      tenantId: TENANT_ID,
    });
    await seedWorkflowRunLaunchSpec(h.db, {
      anchorRunId: "run-1",
      sourceAuthorityPrincipalId: OWNER_ID,
      grantSnapshot: { perStep: [], grantRequirements: [] },
      placementHint: "registered",
      actingForPrincipalId: OWNER_ID,
      tenantSidecarsOnly: true,
    });
    const placements = () =>
      Promise.all([
        ensure(OWNER_ID, "registered"),
        ensureProbe(OWNER_ID, "registered", {}, { tenantSidecarsOnly: true }),
      ]);

    const onTenant = { kind: "accepted", sidecarId: "sc-tenant" } as const;
    expect(await placements()).toEqual([onTenant, onTenant]);
    connected.delete("sc-tenant");
    // The owner's own sidecar is connected and free, so the reason says why
    // it was skipped.
    const refused = {
      kind: "rejected",
      code: "no_registered_sidecar",
      message:
        "No registered sidecar that may run this work is connected with a free slot; only a tenant's sidecar may run it, since one had this work or the run that deployed it",
      retryable: true,
    } as const;
    expect(await placements()).toEqual([refused, refused]);
  });

  test("a hint that does not ask for a registered sidecar is refused", async () => {
    await register("sc-owner", personal(OWNER_ID));

    expect(await ensureProbe(OWNER_ID, undefined)).toMatchObject({
      kind: "rejected",
      code: "registered_sidecar_not_requested",
      retryable: false,
    });
  });

  test("destroy leaves a sidecar that may host work running and confirms any other", async () => {
    await register("sc-owner", personal(OWNER_ID));
    const destroy = (sidecarId: string) =>
      pool.destroy({ allocationId: "alc-1", generation: 1, sidecarId });

    expect(await destroy("sc-owner")).toEqual({
      kind: "destroyed",
      cleanup: "required",
    });
    expect(await destroy("sc-offered")).toEqual({
      kind: "destroyed",
      cleanup: "confirmed",
    });

    const ownerGrant = grants.findIndex(
      (grant) => grant.principalId === OWNER_ID,
    );
    const [revokedGrant] = grants.splice(ownerGrant, 1);
    expect(await destroy("sc-owner")).toEqual({
      kind: "destroyed",
      cleanup: "confirmed",
    });
    if (revokedGrant !== undefined) grants.push(revokedGrant);

    await registrationService().unregister({
      sidecarId: "sc-owner",
      tenantId: TENANT_ID,
      principalId: OWNER_ID,
      allInTenant: false,
    });
    expect(await destroy("sc-owner")).toEqual({
      kind: "destroyed",
      cleanup: "confirmed",
    });
  });

  test("unregistering retires only a sidecar the caller may see", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-tenant", tenantSidecar);
    const store = createSidecarRegistrationStore(h.db);
    const unregister = (
      sidecarId: string,
      principalId: string,
      allInTenant: boolean,
    ) =>
      store.unregister({
        sidecarId,
        tenantId: TENANT_ID,
        principalId,
        allInTenant,
        isConnected: () => false,
      });

    expect(await unregister("sc-owner", OTHER_ID, false)).toBe(false);
    expect(await unregister("sc-tenant", OTHER_ID, false)).toBe(false);
    expect(
      await store.unregister({
        sidecarId: "sc-owner",
        tenantId: OTHER_TENANT_ID,
        principalId: OUTSIDER_ID,
        allInTenant: true,
        isConnected: () => false,
      }),
    ).toBe(false);
    expect(await unregister("sc-tenant", OTHER_ID, true)).toBe(true);
    expect(await unregister("sc-owner", OWNER_ID, false)).toBe(true);
    expect(await unregister("sc-owner", OWNER_ID, false)).toBe(false);

    await register("sc-left", personal(OTHER_ID));
    expect(await unregister("sc-left", ADMIN_ID, true)).toBe(true);

    expect(await ensureProbe(OWNER_ID, "registered")).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
    });
  });

  // An allocation `id` of its own run on `sidecarId`.
  async function seedAllocation(
    id: string,
    sidecarId: string,
    overrides: Partial<typeof sidecarAllocation.$inferInsert> = {},
  ): Promise<void> {
    const runId = `run-${id}`;
    await seedWorkflowRun(h.db, {
      id: runId,
      anchorRunId: runId,
      tenantId: TENANT_ID,
      address: `${runId}@registered.example`,
    });
    await h.db.insert(sidecarAllocation).values({
      id,
      anchorRunId: runId,
      tenantId: TENANT_ID,
      provisionerId: pool.id,
      provisionerApiVersion: 2,
      provisionerBindingFingerprint: pool.bindingFingerprint,
      sidecarId,
      adapterManifestDigest: "digest",
      status: "allocated",
      generation: 1,
      ensureAcceptedGeneration: 1,
      maxDisconnectedMs: 900_000,
      ...overrides,
    });
  }

  async function seedRunToken(allocationId: string): Promise<void> {
    await seedPrincipal(h.db, {
      id: `prn-${allocationId}`,
      tenantId: TENANT_ID,
      kind: "workflow",
      refId: `run-${allocationId}`,
    });
    await runTokens().mintIfAbsent(
      { principalId: `prn-${allocationId}`, consumers: ["tool:pkg"] },
      h.db,
    );
  }

  const runTokens = () =>
    createRunTokenStore({ db: h.db, cipher: createTestCredentialCipher() });

  // A delivery that mints a dropped secret only while the run is placed.
  const deliverRunToken = (allocationId: string) =>
    h.db.transaction(async (tx) => {
      const [token] = await runTokens().loadDelivery(
        `prn-${allocationId}`,
        tx,
        async (forNewSecret) =>
          (await readRunPlacement(
            tx,
            `run-${allocationId}`,
            { allocationId, generation: 1 },
            { lock: forNewSecret },
          )) !== null,
      );
      return token?.token;
    });

  const authenticates = async (token: string | undefined) =>
    token !== undefined &&
    (await runTokens().findByHash(await sha256(token))) !== undefined;

  const allocationRow = (id: string) =>
    h.db.query.sidecarAllocation.findFirst({
      columns: {
        status: true,
        connectDeadline: true,
        nextAttemptAt: true,
        destroyAttempts: true,
      },
      where: eq(sidecarAllocation.id, id),
    });

  const reconnectWindowEnded = async (sidecarId: string) =>
    (
      await h.db.query.sidecar.findFirst({
        columns: { reconnectWindowEndedAt: true },
        where: eq(sidecar.id, sidecarId),
      })
    )?.reconnectWindowEndedAt !== null;

  test("unregistering ends the sidecar's work at once", async () => {
    await register("sc-owner", personal(OWNER_ID));

    expect(
      await registrationService().unregister({
        sidecarId: "sc-owner",
        tenantId: TENANT_ID,
        principalId: OTHER_ID,
        allInTenant: false,
      }),
    ).toBe(false);
    expect(synced).toEqual([]);
    expect(await reconnectWindowEnded("sc-owner")).toBe(false);

    expect(
      await registrationService().unregister({
        sidecarId: "sc-owner",
        tenantId: TENANT_ID,
        principalId: OWNER_ID,
        allInTenant: false,
      }),
    ).toBe(true);
    expect(synced).toEqual(["sc-owner"]);
    expect(await reconnectWindowEnded("sc-owner")).toBe(true);
  });

  const cleanupStops = [
    SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
    SIDECAR_CLEANUP_RETRY_EXHAUSTED_FAILURE_CODE,
    SIDECAR_CLEANUP_PREPARATION_TIMEOUT_FAILURE_CODE,
  ];

  const seedStoppedCleanup = (id: string, sidecarId: string, code: string) =>
    seedAllocation(id, sidecarId, {
      status: "destroy_failed",
      failureCode: code,
      failureMessage: "Cleanup stopped",
      destroyAttempts: 10,
    });

  test("unregistering wakes cleanup that waits for the sidecar or stopped", async () => {
    await register("sc-owner", personal(OWNER_ID), [], { connect: false });
    const later = new Date(Date.now() + 600_000);
    for (const code of cleanupStops)
      await seedStoppedCleanup(`alc-${code}`, "sc-owner", code);
    await seedStoppedCleanup(
      "alc-rejected",
      "sc-owner",
      "sidecar_provisioner_cleanup_rejected",
    );
    await seedAllocation("alc-parked", "sc-owner", {
      status: "releasing",
      connectDeadline: later,
      nextAttemptAt: later,
    });
    await seedAllocation("alc-backing-off", "sc-owner", {
      status: "releasing",
      destroyAttempts: 1,
      nextAttemptAt: later,
    });
    const leaseExpiresAt = new Date(Date.now() + 60_000);
    // A wake from a pause whose old copy was already removed.
    await seedAllocation("alc-resuming", "sc-owner", {
      status: "replacing",
      generation: 2,
      deploymentCleanupConfirmed: true,
      providerHoldReleased: true,
      nextAttemptAt: later,
      reconciliationLeaseId: "pass",
      reconciliationLeaseExpiresAt: leaseExpiresAt,
    });

    await registrationService().unregister({
      sidecarId: "sc-owner",
      tenantId: TENANT_ID,
      principalId: OWNER_ID,
      allInTenant: false,
    });
    for (const id of [
      ...cleanupStops.map((code) => `alc-${code}`),
      "alc-parked",
    ]) {
      const woken = await allocationRow(id);
      expect(woken?.status).toBe("releasing");
      expect(woken?.connectDeadline).toBeNull();
      expect(woken?.nextAttemptAt?.getTime()).toBeLessThan(later.getTime());
      expect(woken?.destroyAttempts).toBe(0);
    }
    expect((await allocationRow("alc-rejected"))?.status).toBe(
      "destroy_failed",
    );
    expect(await allocationRow("alc-backing-off")).toMatchObject({
      nextAttemptAt: later,
      destroyAttempts: 1,
    });
    expect(
      await h.db.query.sidecarAllocation.findFirst({
        columns: { nextAttemptAt: true, reconciliationLeaseId: true },
        where: eq(sidecarAllocation.id, "alc-resuming"),
      }),
    ).toEqual({ nextAttemptAt: later, reconciliationLeaseId: "pass" });
  });

  // Each case is the sidecar's only work, so the sweep must find it by it.
  test.each(["parked", ...cleanupStops])(
    "revoking an offline sidecar wakes cleanup that waits for it or stopped (%s)",
    async (cleanup) => {
      await register("sc-owner", personal(OWNER_ID), [], { connect: false });
      const later = new Date(Date.now() + 600_000);
      if (cleanup === "parked")
        await seedAllocation("alc-cleanup", "sc-owner", {
          status: "releasing",
          connectDeadline: later,
          nextAttemptAt: later,
        });
      else await seedStoppedCleanup("alc-cleanup", "sc-owner", cleanup);

      grants.splice(
        grants.findIndex((grant) => grant.principalId === OWNER_ID),
        1,
      );
      await sweep();
      const woken = await allocationRow("alc-cleanup");
      expect(woken?.status).toBe("releasing");
      expect(woken?.connectDeadline).toBeNull();
      expect(woken?.nextAttemptAt?.getTime()).toBeLessThan(later.getTime());
      expect(woken?.destroyAttempts).toBe(0);
    },
  );

  test("unregistering stops a cleanup pass already under way", async () => {
    await register("sc-owner", personal(OWNER_ID), [], { connect: false });
    await seedAllocation("alc-cleaning", "sc-owner", {
      status: "releasing",
      reconciliationLeaseId: "pass",
      reconciliationLeaseExpiresAt: new Date(Date.now() + 60_000),
    });

    await registrationService().unregister({
      sidecarId: "sc-owner",
      tenantId: TENANT_ID,
      principalId: OWNER_ID,
      allInTenant: false,
    });
    const allocations = createSidecarAllocationStore(h.db);
    expect(
      await allocations.recordCleanupConnection({
        allocationId: "alc-cleaning",
        generation: 1,
        expectedLeaseId: "pass",
        connected: false,
      }),
    ).toBeNull();
    expect(
      await allocations.markDestroyFailed({
        allocationId: "alc-cleaning",
        expectedGeneration: 1,
        expectedLeaseId: "pass",
        code: SIDECAR_CLEANUP_DISCONNECT_TIMEOUT_FAILURE_CODE,
        message: "Sidecar did not reconnect",
      }),
    ).toBeNull();
    const woken = await allocationRow("alc-cleaning");
    expect(woken?.status).toBe("releasing");
    expect(woken?.connectDeadline).toBeNull();
  });

  test("runs that leave a registered sidecar keep their tokens under new secrets", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await h.db.insert(sidecar).values({
      id: "sc-operator",
      tokenHashSha256: new Uint8Array(32),
      provisionerId: "operator",
      provisionerApiVersion: 2,
      provisionerBindingFingerprint: "operator:1",
      adapterManifestDigest: "digest",
    });
    const lease = {
      reconciliationLeaseId: "lease",
      reconciliationLeaseExpiresAt: new Date(Date.now() + 60_000),
    };
    await seedAllocation("alc-registered", "sc-owner", lease);
    await seedAllocation("alc-operator", "sc-operator", lease);
    // A run the registered deployment started for a mail it received.
    await seedWorkflowRun(h.db, {
      id: "run-mailed",
      anchorRunId: "run-alc-registered",
      tenantId: TENANT_ID,
    });
    const tokens = createRunTokenStore({
      db: h.db,
      cipher: createTestCredentialCipher(),
    });
    const delivered = new Map<string, string>();
    for (const runId of [
      "run-alc-registered",
      "run-mailed",
      "run-alc-operator",
    ]) {
      await seedPrincipal(h.db, {
        id: `prn-${runId}`,
        tenantId: TENANT_ID,
        kind: "workflow",
        refId: runId,
      });
      await tokens.mintIfAbsent(
        { principalId: `prn-${runId}`, consumers: ["tool:pkg"] },
        h.db,
      );
      const [token] = await tokens.loadDelivery(
        `prn-${runId}`,
        h.db,
        async () => true,
      );
      if (token !== undefined) delivered.set(runId, token.token);
    }

    const allocations = createSidecarAllocationStore(h.db);
    for (const allocationId of ["alc-registered", "alc-operator"])
      expect(
        await allocations.beginReplacement({
          allocationId,
          expectedStatus: "allocated",
          expectedGeneration: 1,
          expectedLeaseId: "lease",
          nextAttemptAt: new Date(),
          firstAttemptAt: new Date(),
          failureCode: "sidecar_connect_failed",
          failureMessage: "The sidecar went away",
        }),
      ).not.toBeNull();

    const authenticates = async (token: string | undefined) =>
      token !== undefined &&
      (await tokens.findByHash(await sha256(token))) !== undefined;
    for (const runId of ["run-alc-registered", "run-mailed"]) {
      expect(await authenticates(delivered.get(runId))).toBe(false);
      const [renewed] = await tokens.loadDelivery(
        `prn-${runId}`,
        h.db,
        async () => true,
      );
      expect(renewed?.token).not.toBe(delivered.get(runId));
      expect(await authenticates(renewed?.token)).toBe(true);
    }
    expect(await authenticates(delivered.get("run-alc-operator"))).toBe(true);
  });

  // A pending projection keeps the run live, so release cannot delete its
  // tokens yet.
  test("a run released from a registered sidecar while its history settles loses its token secret", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await seedAllocation("alc-registered", "sc-owner", {
      reconciliationLeaseId: "lease",
      reconciliationLeaseExpiresAt: new Date(Date.now() + 60_000),
    });
    await h.db
      .insert(workflowPendingProjection)
      .values({ id: "pp-registered", anchorRunId: "run-alc-registered" });
    const principalId = "prn-run-alc-registered";
    await seedPrincipal(h.db, {
      id: principalId,
      tenantId: TENANT_ID,
      kind: "workflow",
      refId: "run-alc-registered",
    });
    const tokens = createRunTokenStore({
      db: h.db,
      cipher: createTestCredentialCipher(),
    });
    await tokens.mintIfAbsent({ principalId, consumers: ["tool:pkg"] }, h.db);
    const [delivered] = await tokens.loadDelivery(
      principalId,
      h.db,
      async () => true,
    );
    if (delivered === undefined) throw new Error("expected a token");

    expect(
      await createSidecarAllocationStore(h.db).beginUnrecoverableRelease({
        allocationId: "alc-registered",
        expectedStatus: "allocated",
        expectedGeneration: 1,
        expectedLeaseId: "lease",
        failureCode: "sidecar_connect_failed",
        failureMessage: "The registered sidecar was revoked",
      }),
    ).not.toBeNull();

    const [run] = await h.db
      .select({ status: principal.status })
      .from(principal)
      .where(eq(principal.id, principalId));
    expect(run?.status).toBe("active");
    expect(
      await tokens.findByHash(await sha256(delivered.token)),
    ).toBeUndefined();
  });

  test("unregistering or revoking a sidecar stops the tokens its runs were sent", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-other", personal(OTHER_ID));
    await register("sc-tenant", tenantSidecar);
    const delivered = new Map<string, string | undefined>();
    for (const [allocationId, sidecarId] of [
      ["alc-owner", "sc-owner"],
      ["alc-other", "sc-other"],
      ["alc-tenant", "sc-tenant"],
    ] as const) {
      await seedAllocation(allocationId, sidecarId);
      await seedRunToken(allocationId);
      delivered.set(allocationId, await deliverRunToken(allocationId));
    }

    await registrationService().unregister({
      sidecarId: "sc-owner",
      tenantId: TENANT_ID,
      principalId: OWNER_ID,
      allInTenant: false,
    });
    const otherGrant = grants.findIndex(
      (grant) => grant.principalId === OTHER_ID,
    );
    grants.splice(otherGrant, 1);
    await sweep();

    expect(await authenticates(delivered.get("alc-owner"))).toBe(false);
    expect(await authenticates(delivered.get("alc-other"))).toBe(false);
    expect(await authenticates(delivered.get("alc-tenant"))).toBe(true);
    expect(await deliverRunToken("alc-owner")).toBeUndefined();
    expect(await deliverRunToken("alc-other")).toBeUndefined();
  });

  test.each(["the sweep", "placing work"])(
    "a run still connected when %s reopens its sidecar's window is sent new tokens",
    async (reopenedBy) => {
      await register("sc-owner", personal(OWNER_ID));
      connected.set("sc-owner", 2);
      await seedAllocation("alc-owner", "sc-owner");
      await seedWorkflowRunLaunchSpec(h.db, {
        anchorRunId: "run-alc-owner",
        sourceAuthorityPrincipalId: OWNER_ID,
        grantSnapshot: { perStep: [], grantRequirements: [] },
      });
      held.add("alc-owner");
      await seedRunToken("alc-owner");
      const sent = await deliverRunToken("alc-owner");
      const ownerGrant = grants.findIndex(
        (grant) => grant.principalId === OWNER_ID,
      );
      const [revokedGrant] = grants.splice(ownerGrant, 1);
      if (revokedGrant === undefined) throw new Error("expected a grant");
      await sweep();
      expect(await authenticates(sent)).toBe(false);
      expect(resynced).toEqual([]);

      grants.push(revokedGrant);
      if (reopenedBy === "placing work")
        expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
          kind: "accepted",
          sidecarId: "sc-owner",
        });
      // A Hub the sidecar is not connected to cannot reach the run.
      await sweep({ router: { ...router, getConnectedSidecars: () => [] } });
      expect(resynced).toEqual([]);
      await sweep();
      expect(resynced).toEqual(["run-alc-owner@registered.example"]);

      const renewed = await deliverRunToken("alc-owner");
      expect(renewed).not.toBe(sent);
      expect(await authenticates(renewed)).toBe(true);
      await sweep();
      expect(resynced).toHaveLength(1);
    },
  );

  test("a revoked sidecar stays registered while its work is cleaned up and takes work once it may again", async () => {
    await register("sc-owner", personal(OWNER_ID));
    const ownerGrant = grants.findIndex(
      (grant) => grant.principalId === OWNER_ID,
    );
    const [revokedGrant] = grants.splice(ownerGrant, 1);
    await sweep();
    expect(await reconnectWindowEnded("sc-owner")).toBe(true);
    expect(
      await pool.destroy({
        allocationId: "alc-1",
        generation: 1,
        sidecarId: "sc-owner",
      }),
    ).toEqual({ kind: "destroyed", cleanup: "confirmed" });
    // What the Hub does once a provisioner confirms cleanup.
    await createSidecarAllocationStore(h.db).retireSidecar({
      sidecarId: "sc-owner",
    });

    // Allowed again, but only the next revocation would wake a cleanup that
    // waited for the sidecar while its window is still ended.
    if (revokedGrant !== undefined) grants.push(revokedGrant);
    const destroy = () =>
      pool.destroy({
        allocationId: "alc-1",
        generation: 1,
        sidecarId: "sc-owner",
      });
    expect(await destroy()).toEqual({
      kind: "destroyed",
      cleanup: "confirmed",
    });

    // Placement reopens the window before the next sweep would.
    expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-owner",
    });
    expect(await reconnectWindowEnded("sc-owner")).toBe(false);
    expect(await destroy()).toEqual({
      kind: "destroyed",
      cleanup: "required",
    });
  });

  test("a sidecar revoked while ensure authorizes it takes no work, and the next one may", async () => {
    await register("sc-owner", personal(OWNER_ID));
    const ownerGrant = grants.find((grant) => grant.principalId === OWNER_ID);
    if (ownerGrant === undefined) throw new Error("expected a grant");
    // The owner's grant goes, and a sweep records it, after ensure
    // authorized the owner's sidecar and before it reopens the window.
    const racing = provisioner(async (candidate) => {
      const allowed = await authorizeRegisteredSidecar(candidate);
      if (candidate.sidecarId === "sc-owner") {
        grants.splice(grants.indexOf(ownerGrant), 1);
        await sweep();
      }
      return allowed;
    });

    expect(
      await ensureProbe(OWNER_ID, "registered", {}, { through: racing }),
    ).toMatchObject({
      kind: "rejected",
      code: "no_registered_sidecar",
      retryable: true,
    });
    expect(await reconnectWindowEnded("sc-owner")).toBe(true);

    // Again, with the window still ended from the last revocation.
    grants.push(ownerGrant);
    await register("sc-tenant", tenantSidecar);
    expect(
      await ensureProbe(OWNER_ID, "registered", {}, { through: racing }),
    ).toEqual({
      kind: "accepted",
      sidecarId: "sc-tenant",
    });
    expect(await reconnectWindowEnded("sc-owner")).toBe(true);

    grants.push(ownerGrant);
    expect(await ensureProbe(OWNER_ID, "registered")).toEqual({
      kind: "accepted",
      sidecarId: "sc-owner",
    });
    expect(await reconnectWindowEnded("sc-owner")).toBe(false);
  });

  test("the sweep ends the work of revoked sidecars and gives it back once they may take work again", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-other", personal(OTHER_ID));
    await register("sc-tenant", tenantSidecar, [], { connect: false });
    const later = new Date(Date.now() + 600_000);
    await seedAllocation("alc-owner", "sc-owner");
    held.add("alc-owner");
    await seedAllocation("alc-tenant", "sc-tenant", {
      connectDeadline: later,
      nextAttemptAt: later,
    });

    await sweep();
    expect(synced).toEqual([]);
    expect((await allocationRow("alc-tenant"))?.connectDeadline).toEqual(later);

    const ownerGrant = grants.findIndex(
      (grant) => grant.principalId === OWNER_ID,
    );
    const [revokedGrant] = grants.splice(ownerGrant, 1);
    await h.db.delete(principal).where(eq(principal.id, ADMIN_ID));
    await sweep();
    expect(synced.sort()).toEqual(["sc-owner", "sc-tenant"]);
    expect(await reconnectWindowEnded("sc-other")).toBe(false);
    expect(await reconnectWindowEnded("sc-tenant")).toBe(true);
    const ended = await allocationRow("alc-tenant");
    expect(ended?.connectDeadline?.getTime()).toBeLessThan(later.getTime());
    expect(ended?.nextAttemptAt?.getTime()).toBeLessThan(later.getTime());
    // Connected work is left to the sync, whose disconnect then gets no window.
    expect((await allocationRow("alc-owner"))?.connectDeadline).toBeNull();
    const lostAt = new Date();
    await createSidecarAllocationStore(h.db).markConnectionLost({
      allocationId: "alc-owner",
      generation: 1,
      now: lostAt,
      firstConnectDeadline: later,
    });
    expect((await allocationRow("alc-owner"))?.connectDeadline).toEqual(lostAt);

    if (revokedGrant !== undefined) grants.push(revokedGrant);
    await sweep();
    expect(await reconnectWindowEnded("sc-owner")).toBe(false);
    expect(await reconnectWindowEnded("sc-tenant")).toBe(true);
  });

  test("the sweep does not hold one revoked sidecar's sync behind another's", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-other", personal(OTHER_ID));
    for (const id of [OWNER_ID, OTHER_ID])
      grants.splice(
        grants.findIndex((grant) => grant.principalId === id),
        1,
      );
    const blocked = Promise.withResolvers<undefined>();
    const bothStarted = Promise.withResolvers<undefined>();
    const started: string[] = [];
    const running = sweep({
      router: {
        ...router,
        syncSidecar: async (sidecarId) => {
          started.push(sidecarId);
          if (started.length === 2) bothStarted.resolve(undefined);
          await blocked.promise;
        },
      },
    });

    await bothStarted.promise;
    expect(started.sort()).toEqual(["sc-other", "sc-owner"]);
    blocked.resolve(undefined);
    await running;
    expect(disconnected).toEqual([]);
  });

  test("a revoked sidecar whose connection does not drop its work in time is disconnected", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-other", personal(OTHER_ID));
    for (const id of [OWNER_ID, OTHER_ID])
      grants.splice(
        grants.findIndex((grant) => grant.principalId === id),
        1,
      );
    const busyRouter = {
      ...router,
      syncSidecar: async (sidecarId: string) => {
        if (sidecarId === "sc-owner")
          await Promise.withResolvers<undefined>().promise;
        synced.push(sidecarId);
      },
    };

    await sweep({ router: busyRouter, syncWaitMs: 50 });
    expect(synced).toEqual(["sc-other"]);
    expect(disconnected).toEqual(["sc-owner"]);

    disconnected = [];
    expect(
      await createSidecarRegistrationService({
        db: h.db,
        router: busyRouter,
        hubWebSocketUrl: "wss://hub.example/api/sidecars/ws",
        syncWaitMs: 50,
      }).unregister({
        sidecarId: "sc-owner",
        tenantId: TENANT_ID,
        principalId: OWNER_ID,
        allInTenant: false,
      }),
    ).toBe(true);
    expect(disconnected).toEqual(["sc-owner"]);
  });

  // Only the Hub holding the connection can stop routing to it.
  test("a Hub still connected to a sidecar unregistered elsewhere syncs it until it leaves", async () => {
    await register("sc-elsewhere", personal(OWNER_ID));
    expect(
      await createSidecarRegistrationStore(h.db).unregister({
        sidecarId: "sc-elsewhere",
        tenantId: TENANT_ID,
        principalId: OWNER_ID,
        allInTenant: false,
        isConnected: () => false,
      }),
    ).toBe(true);

    await sweep();
    expect(synced).toEqual(["sc-elsewhere"]);

    connected.delete("sc-elsewhere");
    synced = [];
    await sweep();
    expect(synced).toEqual([]);
  });

  test("a Hub still connected to a sidecar deleted with its principal elsewhere closes the connection", async () => {
    await register("sc-owner", personal(OWNER_ID));
    await register("sc-other", personal(OTHER_ID));
    await h.db.delete(principal).where(eq(principal.id, OWNER_ID));

    await sweep();
    expect(disconnected).toEqual(["sc-owner"]);
    expect(synced).toEqual([]);
  });
});
