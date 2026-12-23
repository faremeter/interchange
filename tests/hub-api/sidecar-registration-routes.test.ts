import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import { type } from "arktype";

import { eq } from "drizzle-orm";

import { createInMemoryGrantStore } from "@intx/authz";
import { createRunTokenStore } from "@intx/db";
import { sidecar } from "@intx/db/schema";
import { createApp, type GetSession } from "@intx/hub-api";
import {
  createSidecarEmitter,
  createSidecarRegistrationService,
  type EventCollectorRegistry,
  type SessionService,
  type SidecarRouter,
} from "@intx/hub-sessions";
import type { AdapterManifest } from "@intx/types";
import type { GrantRule } from "@intx/types/authz";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import { createTestCredentialCipher } from "@intx/test-harness/crypto";
import { seedPrincipal, seedTenants } from "@intx/test-harness/seed";

const TENANT_ID = "tnt_sidecars";
const OTHER_TENANT_ID = "tnt_sidecars_other";
const OWNER = { principalId: "prn_owner", userId: "usr_owner" };
const OTHER = { principalId: "prn_other", userId: "usr_other" };
const ADMIN = { principalId: "prn_admin", userId: "usr_admin" };
const OUTSIDER = { principalId: "prn_outsider", userId: "usr_outsider" };
const SIDECARS = `/api/tenants/${TENANT_ID}/sidecars`;
const CIPHER = createTestCredentialCipher();

const Registered = type({
  sidecarId: "string",
  token: "string",
  hubWebSocketUrl: "string",
});
const Listed = type({
  data: type({
    sidecarId: "string",
    custodian: "string",
    "principalId?": "string",
    adapterManifestCurrent: "boolean",
  }).array(),
});
const MANIFEST: AdapterManifest = [
  { provider: "custom", specifier: "custom-adapter", export: "createAdapter" },
];

function createMockGetSession(userId: string): GetSession {
  const now = new Date("2025-01-01");
  return async () => ({
    user: {
      id: userId,
      email: "test@example.com",
      emailVerified: true,
      name: "Test User",
      createdAt: now,
      updatedAt: now,
    },
    session: {
      id: "session_test",
      userId,
      token: "tok_test",
      expiresAt: new Date("2999-01-01"),
      createdAt: now,
      updatedAt: now,
    },
  });
}

function notImpl(name: string): never {
  throw new Error(`mock: ${name} not implemented`);
}

function createMockSidecarRouter(): SidecarRouter {
  return {
    handleOpen: () => notImpl("handleOpen"),
    handleMessage: () => notImpl("handleMessage"),
    handleClose: () => notImpl("handleClose"),
    routeMail: () => notImpl("routeMail"),
    noteSenderDeployStarted: () => notImpl("noteSenderDeployStarted"),
    noteSenderDeploySettled: () => notImpl("noteSenderDeploySettled"),
    sendAgentUndeploy: () => notImpl("sendAgentUndeploy"),
    sendCredentialsUpdate: () => notImpl("sendCredentialsUpdate"),
    sendRunGrants: () => notImpl("sendRunGrants"),
    sendSignalDeliver: () => notImpl("sendSignalDeliver"),
    sendDrain: () => notImpl("sendDrain"),
    subscribeAgent: () => notImpl("subscribeAgent"),
    dispatchAgentEvent: () => undefined,
    getConnectedSidecars: () => [],
    disconnectSidecar: () => undefined,
    getRoutableAddresses: () => [],
    getConnectorState: () => null,
    events: createSidecarEmitter(),
  };
}

function createMockSessionService(): SessionService {
  return {
    endSession: () => notImpl("endSession"),
  };
}

function createMockEventCollectors(): EventCollectorRegistry {
  return {
    create: () => notImpl("create"),
    dispatch: () => notImpl("dispatch"),
    abandon: () => notImpl("abandon"),
    has: () => false,
    getStatus: () => undefined,
    getAccumulatedText: () => undefined,
    getCurrentTurnId: () => undefined,
    getLastTurnId: () => undefined,
  };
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

let h: TestDb;

beforeAll(async () => {
  if (!harnessDbEnvAvailable()) return;
  h = await createTestDb();
});

afterAll(async () => {
  if (!harnessDbEnvAvailable()) return;
  await h.close();
});

beforeEach(async () => {
  if (!harnessDbEnvAvailable()) return;
  await h.reset();
  await seedTenants(h.db, [{ id: TENANT_ID }, { id: OTHER_TENANT_ID }]);
  for (const caller of [OWNER, OTHER, ADMIN])
    await seedPrincipal(h.db, {
      id: caller.principalId,
      tenantId: TENANT_ID,
      refId: caller.userId,
    });
  await seedPrincipal(h.db, {
    id: OUTSIDER.principalId,
    tenantId: OTHER_TENANT_ID,
    refId: OUTSIDER.userId,
  });
});

function registrationService(adapterManifest?: AdapterManifest) {
  return createSidecarRegistrationService({
    db: h.db,
    router: {
      syncSidecar: () => Promise.resolve(),
      disconnectSidecar: () => undefined,
      holdsAllocatedBinding: () => false,
    },
    hubWebSocketUrl: "wss://hub.example/api/sidecars/ws",
    ...(adapterManifest !== undefined ? { adapterManifest } : {}),
  });
}

function appFor(
  caller: { principalId: string; userId: string },
  grants: readonly GrantRule[] = [sidecarGrant(caller.principalId, "create")],
  adapterManifest?: AdapterManifest,
) {
  return createApp({
    getSession: createMockGetSession(caller.userId),
    authHandler: () => new Response("", { status: 404 }),
    db: h.db,
    grantStore: createInMemoryGrantStore([...grants]),
    sidecarRouter: createMockSidecarRouter(),
    sessionService: createMockSessionService(),
    sidecarRegistrationService: registrationService(adapterManifest),
    eventCollectors: createMockEventCollectors(),
    credentialCipher: CIPHER,
    assetService: null,
    repoStore: null,
    maxTarballBytes: 10_000_000,
  });
}

async function listed(app: ReturnType<typeof appFor>) {
  const res = await app.request(SIDECARS);
  expect(res.status).toBe(200);
  return Listed.assert(await res.json()).data;
}

async function register(
  app: ReturnType<typeof appFor>,
  custodian: string,
  {
    labels = ["laptop"],
    headers = {},
  }: { labels?: unknown; headers?: Record<string, string> } = {},
) {
  return app.request(SIDECARS, {
    method: "POST",
    headers: { "content-type": "application/json", ...headers },
    body: JSON.stringify({ custodian, labels }),
  });
}

async function unregister(app: ReturnType<typeof appFor>, sidecarId: string) {
  return (await app.request(`${SIDECARS}/${sidecarId}`, { method: "DELETE" }))
    .status;
}

describe.skipIf(!harnessDbEnvAvailable())("sidecar registration routes", () => {
  test("a principal registers, lists and unregisters only their own sidecars", async () => {
    const owner = appFor(OWNER);
    const other = appFor(OTHER);

    const res = await register(owner, "principal");
    expect(res.status).toBe(201);
    const registered = Registered.assert(await res.json());
    expect(registered.token).toStartWith("intx_sc_");
    expect(registered.hubWebSocketUrl).toBe(
      "wss://hub.example/api/sidecars/ws",
    );

    expect(await listed(owner)).toEqual([
      expect.objectContaining({
        sidecarId: registered.sidecarId,
        custodian: "principal",
        labels: ["laptop"],
      }),
    ]);
    expect(await listed(other)).toEqual([]);
    expect(await unregister(other, registered.sidecarId)).toBe(404);
    expect(await unregister(owner, registered.sidecarId)).toBe(204);
    expect(await listed(owner)).toEqual([]);
  });

  test("a tenant's sidecar needs the manage grant to register, list or unregister", async () => {
    const member = appFor(OWNER);
    const admin = appFor(ADMIN, [sidecarGrant(ADMIN.principalId, "manage")]);

    expect((await register(member, "tenant")).status).toBe(403);
    const res = await register(admin, "tenant");
    expect(res.status).toBe(201);
    const { sidecarId } = Registered.assert(await res.json());

    expect(await listed(member)).toEqual([]);
    expect((await listed(admin)).map((entry) => entry.custodian)).toEqual([
      "tenant",
    ]);
    expect(await unregister(member, sidecarId)).toBe(404);
    expect(await unregister(admin, sidecarId)).toBe(204);
  });

  test("an administrator sees and unregisters another principal's own sidecar", async () => {
    const res = await register(appFor(OWNER), "principal");
    const { sidecarId } = Registered.assert(await res.json());
    const admin = appFor(ADMIN, [sidecarGrant(ADMIN.principalId, "manage")]);

    expect(await listed(admin)).toEqual([
      expect.objectContaining({
        sidecarId,
        custodian: "principal",
        principalId: OWNER.principalId,
      }),
    ]);
    expect(await unregister(admin, sidecarId)).toBe(204);
  });

  test("an administrator neither sees nor unregisters another tenant's sidecar", async () => {
    const elsewhere = await registrationService().register({
      custodian: { kind: "tenant", tenantId: OTHER_TENANT_ID },
      registeredByPrincipalId: OUTSIDER.principalId,
      labels: [],
    });
    const admin = appFor(ADMIN, [sidecarGrant(ADMIN.principalId, "manage")]);

    expect(await listed(admin)).toEqual([]);
    expect(await unregister(admin, elsewhere.sidecarId)).toBe(404);
  });

  test("registering a personal sidecar needs the create grant", async () => {
    expect((await register(appFor(OWNER, []), "principal")).status).toBe(403);
  });

  test("listing or unregistering needs the create or manage grant", async () => {
    const res = await register(appFor(OWNER), "principal");
    const { sidecarId } = Registered.assert(await res.json());
    const ungranted = appFor(OWNER, []);

    expect((await ungranted.request(SIDECARS)).status).toBe(403);
    expect(await unregister(ungranted, sidecarId)).toBe(403);
    expect(await listed(appFor(OWNER))).toEqual([
      expect.objectContaining({ sidecarId }),
    ]);
  });

  test("an owner sees which sidecars load the Hub's current adapter manifest, and reads it", async () => {
    const owner = appFor(OWNER, undefined, MANIFEST);
    const res = await register(owner, "principal");
    const { sidecarId } = Registered.assert(await res.json());

    expect(await listed(owner)).toEqual([
      expect.objectContaining({ sidecarId, adapterManifestCurrent: true }),
    ]);
    const manifest = await owner.request(`${SIDECARS}/adapter-manifest`);
    expect(manifest.status).toBe(200);
    expect(await manifest.json()).toEqual({ adapterManifest: MANIFEST });

    // The sidecar's hello reported loading another manifest.
    await h.db
      .update(sidecar)
      .set({ adapterManifestDigest: "another" })
      .where(eq(sidecar.id, sidecarId));
    expect(await listed(owner)).toEqual([
      expect.objectContaining({ sidecarId, adapterManifestCurrent: false }),
    ]);

    const withoutManifest = await appFor(OWNER).request(
      `${SIDECARS}/adapter-manifest`,
    );
    expect(await withoutManifest.json()).toEqual({});
    expect(
      (
        await appFor(OWNER, [], MANIFEST).request(
          `${SIDECARS}/adapter-manifest`,
        )
      ).status,
    ).toBe(403);
  });

  test("refuses an unknown custodian and invalid labels", async () => {
    const owner = appFor(OWNER);

    expect((await register(owner, "operator")).status).toBe(400);
    expect(
      (await register(owner, "principal", { labels: ["Not A Label"] })).status,
    ).toBe(400);
    expect(
      (
        await register(owner, "principal", {
          labels: Array.from({ length: 17 }, (_, index) => `label-${index}`),
        })
      ).status,
    ).toBe(400);
    expect(await listed(owner)).toEqual([]);
  });

  test("a workflow run cannot register a sidecar", async () => {
    const run = { principalId: "prn_run", userId: "run_registering" };
    await seedPrincipal(h.db, {
      id: run.principalId,
      tenantId: TENANT_ID,
      kind: "workflow",
      refId: run.userId,
    });
    const tokens = createRunTokenStore({ db: h.db, cipher: CIPHER });
    await tokens.mintIfAbsent(
      { principalId: run.principalId, consumers: ["action:caller"] },
      h.db,
    );
    const [delivered] = await tokens.loadDelivery(
      run.principalId,
      h.db,
      async () => true,
    );
    if (delivered === undefined) throw new Error("expected a run token");
    const app = appFor(run, [sidecarGrant(run.principalId, "manage")]);

    const res = await register(app, "tenant", {
      headers: { authorization: `Bearer ${delivered.token}` },
    });
    expect(res.status).toBe(403);
    expect(await res.json()).toEqual({
      error: {
        code: "forbidden",
        message: "A workflow run cannot register a sidecar",
      },
    });
    const personal = await register(app, "principal", {
      headers: { authorization: `Bearer ${delivered.token}` },
    });
    expect(personal.status).toBe(403);
    expect(await personal.json()).toEqual({
      error: {
        code: "forbidden",
        message: "Only a user principal can register a personal sidecar",
      },
    });
  });
});
