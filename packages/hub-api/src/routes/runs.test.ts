import { afterAll, describe, test, expect } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";

import { createInMemoryGrantStore } from "@intx/authz";
import { generateKeyPair } from "@intx/crypto";
import type { GrantRule } from "@intx/types/authz";
import type { SessionStatus } from "@intx/types";
import type { ConnectorThreadState } from "@intx/types/context-store";

import { createApp } from "../app";
import { agentSession, grant, workflowRun } from "@intx/db/schema";
import {
  createAgentRepoStore,
  createSidecarEmitter,
  serializeStepStateEntry,
  stepStateEntryPath,
  WORKFLOW_RUN_REF,
  workflowRunStepStatePrefix,
  type AssetService,
  type EventCollectorRegistry,
  type RepoStore,
  type SessionService,
  type SidecarRouter,
  type WorkflowLifecycleService,
} from "@intx/hub-sessions";
import type { GetSession } from "../session";
import { workflowRunRepoId } from "../workflow-run-lifecycle";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";

// ---------------------------------------------------------------------------
// Test data constants
// ---------------------------------------------------------------------------

const TENANT_ID = "tnt_test";
const PRINCIPAL_ID = "prn_test";
const USER_ID = "usr_test";
const RUN_ID = "run_test";
const ADDRESS = "run_test@test.example.com";

const testTenant = {
  id: TENANT_ID,
  name: "Test",
  slug: "test",
  domain: "test.example.com",
  parentId: null,
  config: null,
  createdAt: new Date("2025-01-01"),
  updatedAt: new Date("2025-01-01"),
};

const testPrincipal = {
  id: PRINCIPAL_ID,
  tenantId: TENANT_ID,
  kind: "user" as const,
  refId: USER_ID,
  status: "active" as const,
  createdAt: new Date("2025-01-01"),
  updatedAt: new Date("2025-01-01"),
};

// The definition the read routes key offerings and names on.
const testDefinition = {
  id: "wfd_test",
  name: "Test Agent",
  tenantId: TENANT_ID,
};

// A top-level `workflow_run` (self-anchored: `anchorRunId === id`, with a
// routing address) as `findRoutableById`'s run query projects it. Its status is
// the run enum, which the read routes map onto the run-view vocabulary.
function makeTestRun(overrides: Record<string, unknown> = {}) {
  return {
    id: RUN_ID,
    anchorRunId: RUN_ID,
    tenantId: TENANT_ID,
    address: ADDRESS,
    publicKey: null,
    status: "running",
    createdAt: new Date("2025-01-01"),
    endedAt: null,
    principalId: null,
    kernelId: null,
    sidecarId: null,
    definitionId: "wfd_test",
    ...overrides,
  };
}

function makeGrant(overrides: Partial<GrantRule> = {}): GrantRule {
  return {
    id: "grant-test",
    resource: "workflow-run:*",
    action: "read",
    effect: "allow",
    origin: "system",
    conditions: null,
    expiresAt: null,
    roleId: null,
    principalId: PRINCIPAL_ID,
    ...overrides,
  };
}

// ---------------------------------------------------------------------------
// Mock factories
//
// Each test sets up exactly the canned data it expects. The mock DB does NOT
// evaluate drizzle where-clauses — it returns the canned data as-is. This
// is intentional: we're testing route behavior, not drizzle's query builder.
// If a test wants a 404, it omits the relevant data from the mock.
// ---------------------------------------------------------------------------

type MockDBOpts = {
  tenant?: typeof testTenant | undefined;
  principal?: typeof testPrincipal | undefined;
  definition?: typeof testDefinition | undefined;
  /** A top-level workflow_run row `findRoutableById`'s run query returns. */
  run?: Record<string, unknown> | undefined;
  /** The session id `resolveRunSessionId` finds for a run's principal (used by
   * the mail routes). */
  runSessionId?: string | undefined;
  offerings?: Record<string, unknown>[] | undefined;
  /** Rows returned for the priorMail query used by POST /mail.
   * Defaults to `[]` (no prior session mail). */
  sessionMail?: { id: string }[];
  /** Captured rows passed to db.insert(sessionMail).values(...). */
  inserts?: Record<string, unknown>[];
  /** The run's committed grants the authorization view reads: the run principal
   * linked to the run row (a joined `workflowRun` select) then its grant rows (a
   * `grant` select). Omitted, the link select returns empty and
   * loadCommittedRunGrants yields null. */
  committedRunGrants?: { runPrincipalId: string; grantRows: unknown[] };
  /** Rows the approvals-list route's `approvalStore.listByRunId` returns
   * (query.approval.findMany). Defaults to `[]`. */
  approvals?: Record<string, unknown>[];
  /** The run's launch spec row (`query.workflowRunLaunchSpec.findFirst`). */
  launchSpec?: Record<string, unknown>;
  /** The row the blob route's `query.sessionMail.findFirst` returns. */
  mail?: {
    id: string;
    runId: string | null;
    sessionId: string;
    raw: Uint8Array;
  };
};

function notImplemented(path: string) {
  return () => {
    throw new Error(`mock: ${path} not implemented`);
  };
}

function createMockDB(opts: MockDBOpts) {
  const sessionMailRows = opts.sessionMail ?? [];

  // Builder chain, distinguished by the target table `t`:
  //   - workflowRun: `findRoutableById`'s run query (.where().limit() -> the
  //     seeded run, or empty when none is seeded), and the committed-grants
  //     link lookup (.innerJoin().where().limit()).
  //   - anything else (sessionMail): the priorMail query used by POST mail
  //     (.where().orderBy().limit()).
  function selectChain() {
    const runRows = opts.run ? [opts.run] : [];

    return {
      from: (t: unknown) => {
        if (t === workflowRun) {
          // loadCommittedRunGrants: the run principal linked to the run row,
          // `.innerJoin(principal).where().limit(1)`.
          const principalRows = opts.committedRunGrants
            ? [{ id: opts.committedRunGrants.runPrincipalId }]
            : [];
          return {
            where: () => ({ limit: () => Promise.resolve(runRows) }),
            innerJoin: () => ({
              where: () => ({ limit: () => Promise.resolve(principalRows) }),
            }),
          };
        }
        if (t === grant) {
          // loadCommittedRunGrants: the principal's grant rows,
          // `.where().orderBy(asc(id))`.
          const grantRows = opts.committedRunGrants?.grantRows ?? [];
          return {
            where: () => ({ orderBy: () => Promise.resolve(grantRows) }),
          };
        }
        if (t === agentSession) {
          // resolveRunSessionId: .where().orderBy().limit()
          const sessionRows = opts.runSessionId
            ? [{ id: opts.runSessionId }]
            : [];
          return {
            where: () => ({
              orderBy: (..._args: unknown[]) => ({
                limit: () => Promise.resolve(sessionRows),
              }),
            }),
          };
        }
        return {
          // priorMail (sessionMail): .where().orderBy().limit().
          where: () => ({
            orderBy: (..._args: unknown[]) => ({
              limit: () => Promise.resolve(sessionMailRows),
            }),
            limit: () => Promise.resolve(sessionMailRows),
          }),
        };
      },
    };
  }

  const insertCapture = opts.inserts;

  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- drizzle PgDatabase type cannot be structurally satisfied in tests
  return {
    query: {
      tenant: {
        findFirst: async () => opts.tenant,
        findMany: notImplemented("db.query.tenant.findMany"),
      },
      principal: {
        findFirst: async () => opts.principal,
        findMany: notImplemented("db.query.principal.findMany"),
      },
      workflowDefinition: {
        findFirst: async () => opts.definition,
        findMany: notImplemented("db.query.workflowDefinition.findMany"),
      },
      offering: {
        findFirst: notImplemented("db.query.offering.findFirst"),
        findMany: async () => opts.offerings ?? [],
      },
      approval: {
        findFirst: notImplemented("db.query.approval.findFirst"),
        findMany: async () => opts.approvals ?? [],
      },
      sessionMail: {
        findFirst: async () => opts.mail,
        findMany: notImplemented("db.query.sessionMail.findMany"),
      },
      workflowRunLaunchSpec: {
        findFirst: async () => opts.launchSpec,
        findMany: notImplemented("db.query.workflowRunLaunchSpec.findMany"),
      },
    },
    select: selectChain,
    insert: () => ({
      values: (row: Record<string, unknown>) => {
        if (insertCapture !== undefined) {
          insertCapture.push(row);
        }
        return Promise.resolve();
      },
    }),
  } as unknown as Parameters<typeof createApp>[0]["db"];
}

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

function createMockSidecarRouter(
  routableAddresses: string[] = [],
  connectorStates = new Map<string, ConnectorThreadState | null>(),
): SidecarRouter {
  function notImpl(name: string): never {
    throw new Error(`mock: sidecarRouter.${name} not implemented`);
  }
  return {
    handleOpen(_ws) {
      notImpl("handleOpen");
    },
    handleMessage(_ws, _data) {
      notImpl("handleMessage");
    },
    handleClose(_ws) {
      notImpl("handleClose");
    },
    routeMail(_addr, _msg) {
      return notImpl("routeMail");
    },
    noteSenderDeployStarted(_addr) {
      return notImpl("noteSenderDeployStarted");
    },
    noteSenderDeploySettled(_addr, _outcome) {
      return notImpl("noteSenderDeploySettled");
    },
    sendAgentUndeploy(_addr, _reason) {
      return notImpl("sendAgentUndeploy");
    },
    sendCredentialsUpdate(_addr, _delivery) {
      return notImpl("sendCredentialsUpdate");
    },
    sendRunGrants(_addr) {
      return notImpl("sendRunGrants");
    },
    sendSignalDeliver(_opts) {
      notImpl("sendSignalDeliver");
    },
    sendDrain(_opts) {
      notImpl("sendDrain");
    },
    subscribeAgent(_addr, _callback) {
      return notImpl("subscribeAgent");
    },
    dispatchAgentEvent(_addr, _event) {
      // No-op default: many routes dispatch events but the tests don't
      // assert on them. Override at the test boundary if assertion is
      // needed.
    },
    getConnectedSidecars: () => [],
    disconnectSidecar: () => undefined,
    getRoutableAddresses: () => routableAddresses,
    getConnectorState: (addr) => connectorStates.get(addr) ?? null,
    events: createSidecarEmitter(),
  };
}

function createMockSessionService(): SessionService {
  function notImpl(name: string): never {
    throw new Error(`mock: sessionService.${name} not implemented`);
  }
  return {
    endSession(_addr, _reason) {
      return notImpl("endSession");
    },
  };
}

function createMockEventCollectors(
  statuses = new Map<string, SessionStatus>(),
): EventCollectorRegistry {
  return {
    create: notImplemented("eventCollectors.create"),
    dispatch: notImplemented("eventCollectors.dispatch"),
    abandon: notImplemented("eventCollectors.abandon"),
    has: (address) => statuses.has(address),
    getStatus: (address) => statuses.get(address),
    getAccumulatedText: () => undefined,
    getCurrentTurnId: () => undefined,
    getLastTurnId: () => undefined,
  };
}

// ---------------------------------------------------------------------------
// Run-event log fixtures
//
// The turns/events routes read the durable, git-backed run-event log through
// the workflow-run reader, which consults only `RepoStore.getRepoDir`,
// `RepoStore.directoryReads` and a durable `RepoStore.resolveRef` of the tip.
// These helpers seed a temp git repo with a run's committed events and a
// RepoStore stub that points the reader at it; every other RepoStore method
// throws so a read path that drifts onto an unwired method fails loudly.
// ---------------------------------------------------------------------------

async function seedRunEventsRepo(
  runId: string,
  events: { seq: number; type: string; body?: Record<string, unknown> }[],
): Promise<string> {
  const dir = await fs.promises.mkdtemp(path.join(os.tmpdir(), "runs-route-"));
  // The reader resolves refs/heads/main, so the seed must commit on main;
  // isomorphic-git otherwise initializes on master and the reader reads nothing.
  await git.init({ fs, dir, defaultBranch: "main" });
  for (const e of events) {
    const rel = `runs/${runId}/events/${e.seq}.json`;
    const full = path.join(dir, rel);
    await fs.promises.mkdir(path.dirname(full), { recursive: true });
    await fs.promises.writeFile(
      full,
      JSON.stringify({ seq: e.seq, type: e.type, ...(e.body ?? {}) }),
    );
    await git.add({ fs, dir, filepath: rel });
  }
  await git.commit({
    fs,
    dir,
    message: "seed run events",
    author: { name: "test", email: "test@example.com" },
  });
  return dir;
}

function createReaderRepoStore(dir: string): RepoStore {
  const unused = () =>
    Promise.reject(new Error("runs route test: RepoStore method not wired"));
  return {
    initRepo: unused,
    writeTree: unused,
    writeTreePreservingPrefix: unused,
    writeTreeDelta: unused,
    receivePack: unused,
    createPack: unused,
    commitPackedTip: () => {
      throw new Error("runs route test: RepoStore method not wired");
    },
    forgetPackedTip: () => {
      throw new Error("runs route test: RepoStore method not wired");
    },
    packedTip: () => {
      throw new Error("runs route test: RepoStore method not wired");
    },
    resolveRef: async (_principal, _repoId, ref, opts) => {
      if (opts?.durable !== true) {
        throw new Error("runs route test: the reader must read tips durably");
      }
      return git.resolveRef({ fs, dir, ref });
    },
    listRefs: unused,
    resolveHead: unused,
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir: () => dir,
    openCommittedReads: unused,
    openCommittedReadsAtCommit: unused,
    subscribe: () => {
      throw new Error("runs route test: RepoStore.subscribe not wired");
    },
  };
}

// The turns/events routes never call the asset service; it exists only to
// satisfy the app.ts XOR that keeps assetService and repoStore a unit.
function createThrowingAssetService(): AssetService {
  const notWired = (name: string) => (): never => {
    throw new Error(`runs route test: AssetService.${name} not wired`);
  };
  return {
    createAsset: notWired("createAsset"),
    populateAsset: notWired("populateAsset"),
    readAssetBlob: notWired("readAssetBlob"),
    listAssetBlobs: notWired("listAssetBlobs"),
  };
}

type TestAppOpts = {
  lifecycleService?: WorkflowLifecycleService;
  db?: MockDBOpts;
  grants?: GrantRule[];
  routableAddresses?: string[];
  connectorStates?: Map<string, ConnectorThreadState | null>;
  sessionService?: SessionService;
  collectorStatuses?: Map<string, SessionStatus>;
  /** When set, the run routes read the durable run-event log through this
   * store; app.ts also gets a throwing asset service to satisfy its XOR. */
  repoStore?: RepoStore;
};

function createTestApp(opts: TestAppOpts = {}) {
  const db = createMockDB(
    opts.db ?? {
      tenant: testTenant,
      principal: testPrincipal,
      run: makeTestRun({ principalId: "prn_agent" }),
      runSessionId: "ses_test",
      definition: testDefinition,
    },
  );

  const repoStore = opts.repoStore ?? null;
  // The app.ts XOR keeps assetService and repoStore moving as a unit, so a
  // seeded run-event store comes with a throwing asset service.
  const assetService = repoStore !== null ? createThrowingAssetService() : null;

  return createApp({
    getSession: createMockGetSession(USER_ID),
    authHandler: () => new Response("", { status: 404 }),
    db,
    grantStore: createInMemoryGrantStore(opts.grants ?? [makeGrant()]),
    sidecarRouter: createMockSidecarRouter(
      opts.routableAddresses,
      opts.connectorStates,
    ),
    sessionService: opts.sessionService ?? createMockSessionService(),
    ...(opts.lifecycleService !== undefined
      ? { workflowLifecycleService: opts.lifecycleService }
      : {}),
    eventCollectors: createMockEventCollectors(opts.collectorStatuses),
    assetService,
    repoStore,
    maxTarballBytes: 10_000_000,
  });
}

function runURL(tenantId = TENANT_ID, runId = RUN_ID): string {
  return `/api/tenants/${tenantId}/workflows/runs/${runId}`;
}

// ---------------------------------------------------------------------------
// Smoke test — verifies the mock infrastructure satisfies the middleware chain
// ---------------------------------------------------------------------------

describe("run route test infrastructure", () => {
  test("authenticated request reaches the route handler", async () => {
    const app = createTestApp();
    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(200);
  });

  test("missing grant returns 403", async () => {
    const app = createTestApp({ grants: [] });
    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(403);
  });
});

// ---------------------------------------------------------------------------
// Authorization endpoint tests
// ---------------------------------------------------------------------------

describe("GET /workflows/runs/:runId/authorization", () => {
  test("404 when the run is not found", async () => {
    const app = createTestApp({
      db: { tenant: testTenant, principal: testPrincipal }, // no run seeded
    });
    const res = await app.request(`${runURL()}/authorization`);
    expect(res.status).toBe(404);
  });

  test("empty floor when the run has no committed grants", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
      },
    });
    const res = await app.request(`${runURL()}/authorization`);
    expect(res.status).toBe(200);
    const body = await res.json();
    expect(body).toEqual({ runId: RUN_ID, grants: [] });
  });

  test("reflects the run's committed grants verbatim", async () => {
    // The view is a direct read of the run's committed floor. A standing
    // approval never overlays here: an approve-always mutates the committed
    // grant in place at resolve time, so a standing-approved tool is already
    // stored as `allow` (mail_send below); a tool still gated reads `ask`
    // (charge_card); a plain grant reads its effect (read_file).
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
        committedRunGrants: {
          runPrincipalId: "prn_run_authz",
          grantRows: [
            {
              id: "grant_allow_send",
              resource: "tool:mail_send",
              action: "invoke",
              effect: "allow",
              origin: "creator",
              conditions: null,
              expiresAt: null,
              roleId: null,
              principalId: "prn_run_authz",
            },
            {
              id: "grant_ask_charge",
              resource: "tool:charge_card",
              action: "invoke",
              effect: "ask",
              origin: "creator",
              conditions: null,
              expiresAt: null,
              roleId: null,
              principalId: "prn_run_authz",
            },
            {
              id: "grant_allow_read",
              resource: "tool:read_file",
              action: "invoke",
              effect: "allow",
              origin: "creator",
              conditions: null,
              expiresAt: null,
              roleId: null,
              principalId: "prn_run_authz",
            },
          ],
        },
      },
    });
    const res = await app.request(`${runURL()}/authorization`);
    expect(res.status).toBe(200);
    const body = await res.json();
    expect(body).toEqual({
      runId: RUN_ID,
      grants: [
        { resource: "tool:mail_send", action: "invoke", effect: "allow" },
        { resource: "tool:charge_card", action: "invoke", effect: "ask" },
        { resource: "tool:read_file", action: "invoke", effect: "allow" },
      ],
    });
  });
});

describe("GET /workflows/runs/:runId/authorization row expiry", () => {
  test("leaves out a row whose expiry has passed", async () => {
    const row = (id: string, resource: string, expiresAt: Date | null) => ({
      id,
      resource,
      action: "invoke",
      effect: "allow",
      origin: "creator",
      conditions: null,
      expiresAt,
      roleId: null,
      principalId: "prn_run_authz",
    });
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
        committedRunGrants: {
          runPrincipalId: "prn_run_authz",
          grantRows: [
            row("grant_expired", "tool:expired", new Date(Date.now() - 60_000)),
            row("grant_live", "tool:live", new Date(Date.now() + 3_600_000)),
            row("grant_open", "tool:open", null),
          ],
        },
      },
    });
    const res = await app.request(`${runURL()}/authorization`);
    expect(res.status).toBe(200);
    const body = await res.json();
    expect(body).toEqual({
      runId: RUN_ID,
      grants: [
        { resource: "tool:live", action: "invoke", effect: "allow" },
        { resource: "tool:open", action: "invoke", effect: "allow" },
      ],
    });
  });
});

// ---------------------------------------------------------------------------
// Approvals endpoint tests
// ---------------------------------------------------------------------------

// A full approval row as `approvalStore.listByRunId` (via query.approval
// .findMany -> parseApprovalRow) returns it; the route formats each with
// formatApproval, so every field it reads must be present.
function makeApprovalRow(overrides: Record<string, unknown> = {}) {
  return {
    id: "apr_run_test_1",
    tenantId: TENANT_ID,
    anchorRunId: RUN_ID,
    runId: RUN_ID,
    agentAddress: ADDRESS,
    correlationId: "corr_run_test_1",
    toolDefinition: { name: "mail_send", description: "send", inputSchema: {} },
    toolArguments: { to: "x", body: "y" },
    scope: "always",
    status: "approved",
    timeoutAt: null,
    resolvedAt: new Date("2025-01-02"),
    createdAt: new Date("2025-01-02"),
    updatedAt: new Date("2025-01-02"),
    ...overrides,
  };
}

describe("GET /workflows/runs/:runId/approvals", () => {
  test("404 when the run is not found", async () => {
    const app = createTestApp({
      db: { tenant: testTenant, principal: testPrincipal }, // no run seeded
    });
    const res = await app.request(`${runURL()}/approvals`);
    expect(res.status).toBe(404);
  });

  test("lists the run's approvals across statuses", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
        approvals: [
          makeApprovalRow(),
          makeApprovalRow({
            id: "apr_run_test_2",
            correlationId: "corr_run_test_2",
            scope: null,
            status: "pending",
            resolvedAt: null,
          }),
        ],
      },
    });
    const res = await app.request(`${runURL()}/approvals`);
    expect(res.status).toBe(200);
    const body = await res.json();
    expect(body).toMatchObject({
      runId: RUN_ID,
      approvals: [
        { id: "apr_run_test_1", scope: "always", status: "approved" },
        { id: "apr_run_test_2", scope: null, status: "pending" },
      ],
    });
  });
});

// ---------------------------------------------------------------------------
// Health endpoint tests
// ---------------------------------------------------------------------------

describe("GET /workflows/runs/:runId/health", () => {
  test("returns ok/ok when address is routable and collector exists", async () => {
    const app = createTestApp({
      routableAddresses: [ADDRESS],
      collectorStatuses: new Map([[ADDRESS, { status: "idle" }]]),
    });

    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(200);

    const body = await res.json();
    expect(body).toEqual({
      liveness: "ok",
      readiness: "ok",
      lastCheckedAt: null,
    });
  });

  test("returns unhealthy/not_ready when not routable and no collector", async () => {
    const app = createTestApp({
      routableAddresses: [],
      collectorStatuses: new Map(),
    });

    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(200);

    const body = await res.json();
    expect(body).toEqual({
      liveness: "unhealthy",
      readiness: "not_ready",
      lastCheckedAt: null,
    });
  });

  test("returns ok/not_ready when routable but no collector", async () => {
    const app = createTestApp({
      routableAddresses: [ADDRESS],
      collectorStatuses: new Map(),
    });

    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(200);

    const body = await res.json();
    expect(body).toEqual({
      liveness: "ok",
      readiness: "not_ready",
      lastCheckedAt: null,
    });
  });

  test("returns unhealthy/ok when not routable but collector exists", async () => {
    const app = createTestApp({
      routableAddresses: [],
      collectorStatuses: new Map([[ADDRESS, { status: "busy" }]]),
    });

    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(200);

    const body = await res.json();
    expect(body).toEqual({
      liveness: "unhealthy",
      readiness: "ok",
      lastCheckedAt: null,
    });
  });

  test("returns 404 when the run does not exist", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
      },
    });

    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(404);

    const body: unknown = await res.json();
    expect(body).toMatchObject({ error: { code: "not_found" } });
  });
});

// ---------------------------------------------------------------------------
// Offerings endpoint tests
// ---------------------------------------------------------------------------

describe("GET /workflows/runs/:runId/offerings", () => {
  test("returns offerings for the run's workflow definition", async () => {
    const offerings = [
      {
        id: "off_1",
        definitionId: "wfd_test",
        tenantId: TENANT_ID,
        name: "Translation",
        description: "Translate text",
        pricing: { base: { amount: "10", currency: "USD" } },
        schema: null,
        createdAt: new Date("2025-01-01"),
        updatedAt: new Date("2025-01-01"),
      },
      {
        id: "off_2",
        definitionId: "wfd_test",
        tenantId: TENANT_ID,
        name: "Summarization",
        description: null,
        pricing: null,
        schema: null,
        createdAt: new Date("2025-01-02"),
        updatedAt: new Date("2025-01-02"),
      },
    ];

    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
        definition: testDefinition,
        offerings,
      },
    });

    const res = await app.request(`${runURL()}/offerings`);
    expect(res.status).toBe(200);

    const body: unknown = await res.json();
    expect(body).toHaveLength(2);
    expect(body).toMatchObject([
      { id: "off_1", agentName: "Test Agent", name: "Translation" },
      { id: "off_2", name: "Summarization" },
    ]);
  });

  test("returns empty array when no offerings exist", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
        definition: testDefinition,
        offerings: [],
      },
    });

    const res = await app.request(`${runURL()}/offerings`);
    expect(res.status).toBe(200);

    const body = await res.json();
    expect(body).toEqual([]);
  });

  test("returns 404 when the run does not exist", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
      },
    });

    const res = await app.request(`${runURL()}/offerings`);
    expect(res.status).toBe(404);

    const body: unknown = await res.json();
    expect(body).toMatchObject({ error: { code: "not_found" } });
  });

  test("returns offerings for a stopped run", async () => {
    const offerings = [
      {
        id: "off_1",
        definitionId: "wfd_test",
        tenantId: TENANT_ID,
        name: "Translation",
        description: "Translate text",
        pricing: null,
        schema: null,
        createdAt: new Date("2025-01-01"),
        updatedAt: new Date("2025-01-01"),
      },
    ];

    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun({
          status: "completed",
          endedAt: new Date("2025-06-01"),
        }),
        definition: testDefinition,
        offerings,
      },
    });

    const res = await app.request(`${runURL()}/offerings`);
    expect(res.status).toBe(200);

    const body: unknown = await res.json();
    expect(body).toHaveLength(1);
    expect(body).toMatchObject([{ id: "off_1", agentName: "Test Agent" }]);
  });
});

// ---------------------------------------------------------------------------
// Read routes serve a top-level workflow run
// ---------------------------------------------------------------------------

describe("read routes serve a workflow run", () => {
  function runApp(run: Record<string, unknown>) {
    return createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run,
      },
    });
  }

  test("detail shapes a running run as a running run view", async () => {
    const res = await runApp(makeTestRun()).request(runURL());
    expect(res.status).toBe(200);
    const body: unknown = await res.json();
    expect(body).toMatchObject({
      id: RUN_ID,
      definitionId: "wfd_test",
      definitionName: "Test Agent",
      address: ADDRESS,
      status: "running",
    });
  });

  test("detail maps a terminal run's status onto the run-view vocabulary", async () => {
    const res = await runApp(makeTestRun({ status: "completed" })).request(
      runURL(),
    );
    expect(res.status).toBe(200);
    const body: unknown = await res.json();
    expect(body).toMatchObject({ status: "stopped" });
  });

  test("health 410s a terminal run, as it would a stopped run", async () => {
    const res = await runApp(makeTestRun({ status: "cancelled" })).request(
      `${runURL()}/health`,
    );
    expect(res.status).toBe(410);
    const body: unknown = await res.json();
    expect(body).toMatchObject({ error: { code: "gone" } });
  });

  test("health serves a live run", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        run: makeTestRun(),
      },
      routableAddresses: [ADDRESS],
    });
    const res = await app.request(`${runURL()}/health`);
    expect(res.status).toBe(200);
    const body: unknown = await res.json();
    expect(body).toMatchObject({ liveness: "ok" });
  });

  test("offerings resolve through the run's workflow definition", async () => {
    const app = createTestApp({
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run: makeTestRun(),
        offerings: [
          {
            id: "off_1",
            definitionId: "wfd_test",
            tenantId: TENANT_ID,
            name: "Translation",
            description: "Translate text",
            pricing: null,
            schema: null,
            createdAt: new Date("2025-01-01"),
            updatedAt: new Date("2025-01-01"),
          },
        ],
      },
    });
    const res = await app.request(`${runURL()}/offerings`);
    expect(res.status).toBe(200);
    const body: unknown = await res.json();
    expect(body).toMatchObject([
      { id: "off_1", agentName: "Test Agent", name: "Translation" },
    ]);
  });
});

// ---------------------------------------------------------------------------
// Run interact routes — mail send routes through the Trigger path; stop and
// mail history stay gated (INTR-454)
// ---------------------------------------------------------------------------

describe("mail send delegates to the trigger; stop and mail history stay gated", () => {
  function manageGrant(): GrantRule {
    return makeGrant({ resource: "workflow-run:*", action: "manage" });
  }
  function readGrant(): GrantRule {
    return makeGrant({ resource: "workflow-run:*", action: "read" });
  }

  // Mail send is wired: it resolves the run (a tenant-scoped 404 for an unknown
  // id) and fires it through the run's workflow-native Trigger path. When the
  // hub runs without the workflow substrate (the default test app has no
  // repoStore/assetService), the trigger is unavailable and the route answers
  // 503 -- honestly unavailable, never the old 501 stub and never a silent
  // no-op.
  test("POST mail 404s for an unknown run", async () => {
    const app = createTestApp({
      grants: [manageGrant()],
      db: { tenant: testTenant, principal: testPrincipal },
    });
    const res = await app.request(`${runURL()}/mail`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ content: "hello run" }),
    });
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({ error: { code: "not_found" } });
  });

  test("POST mail resolves the run and delegates to the trigger", async () => {
    const app = createTestApp({ grants: [manageGrant()] });
    const res = await app.request(`${runURL()}/mail`, {
      method: "POST",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ content: "hello run" }),
    });
    // No longer 501: the run resolves, and the trigger is consulted. Without the
    // workflow substrate the default app cannot fire, so it answers 503.
    expect(res.status).toBe(503);
    expect(await res.json()).toMatchObject({ error: { code: "unavailable" } });
  });

  test("GET mail answers 501 not_implemented", async () => {
    const app = createTestApp({ grants: [readGrant()] });
    const res = await app.request(`${runURL()}/mail`);
    expect(res.status).toBe(501);
    expect(await res.json()).toMatchObject({
      error: { code: "not_implemented" },
    });
  });

  test("DELETE stop requires lifecycle storage", async () => {
    const app = createTestApp({
      grants: [manageGrant()],
    });
    const res = await app.request(runURL(), { method: "DELETE" });
    expect(res.status).toBe(503);
    expect(await res.json()).toMatchObject({
      error: { code: "unavailable" },
    });
  });
});

// ---------------------------------------------------------------------------
// Turns + events serve the run's durable event log
// ---------------------------------------------------------------------------

describe("turns and events serve the run's committed event log", () => {
  function readGrant(): GrantRule {
    return makeGrant({ resource: "workflow-run:*", action: "read" });
  }

  const seededEvents = [
    { seq: 0, type: "RunStarted", body: { consumedMessageId: "m1" } },
    { seq: 1, type: "StepStarted", body: { stepId: "step1" } },
    { seq: 2, type: "RunCompleted" as const, body: {} },
  ];

  async function seededApp() {
    const dir = await seedRunEventsRepo(RUN_ID, seededEvents);
    return createTestApp({
      grants: [readGrant()],
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run: makeTestRun(),
      },
      repoStore: createReaderRepoStore(dir),
    });
  }

  test("GET events returns the seq-ordered run event log", async () => {
    const app = await seededApp();
    const res = await app.request(`${runURL()}/events`);
    expect(res.status).toBe(200);
    const body: unknown = await res.json();
    expect(body).toMatchObject({
      runId: RUN_ID,
      events: [
        { seq: 0, type: "RunStarted", body: { consumedMessageId: "m1" } },
        { seq: 1, type: "StepStarted", body: { stepId: "step1" } },
        { seq: 2, type: "RunCompleted" },
      ],
    });
  });

  test("GET turns returns the same committed event log", async () => {
    const app = await seededApp();
    const res = await app.request(`${runURL()}/turns`);
    expect(res.status).toBe(200);
    const body: unknown = await res.json();
    expect(body).toMatchObject({
      runId: RUN_ID,
      events: [
        { seq: 0, type: "RunStarted" },
        { seq: 1, type: "StepStarted" },
        { seq: 2, type: "RunCompleted" },
      ],
    });
  });

  test("GET events returns an empty log for a not-yet-triggered run", async () => {
    // The run exists but has committed no events, so the reader finds no
    // runs/<runId>/ tree -- an honestly empty timeline, not a 404 or 503.
    const dir = await seedRunEventsRepo("run_other", seededEvents);
    const app = createTestApp({
      grants: [readGrant()],
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run: makeTestRun(),
      },
      repoStore: createReaderRepoStore(dir),
    });
    const res = await app.request(`${runURL()}/events`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({ runId: RUN_ID, events: [] });
  });

  test("GET events 404s an unknown run", async () => {
    const dir = await seedRunEventsRepo(RUN_ID, seededEvents);
    const app = createTestApp({
      grants: [readGrant()],
      db: { tenant: testTenant, principal: testPrincipal },
      repoStore: createReaderRepoStore(dir),
    });
    const res = await app.request(`${runURL()}/events`);
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({ error: { code: "not_found" } });
  });

  test("GET events 503s when the run-event substrate is absent", async () => {
    // createTestApp defaults repoStore to null (no deploy surface), so the
    // reader is unavailable and the route errors clearly rather than serving an
    // empty log as if it were real state.
    const app = createTestApp({ grants: [readGrant()] });
    const res = await app.request(`${runURL()}/events`);
    expect(res.status).toBe(503);
    expect(await res.json()).toMatchObject({ error: { code: "unavailable" } });
  });

  test("GET turns 503s when the run-event substrate is absent", async () => {
    const app = createTestApp({ grants: [readGrant()] });
    const res = await app.request(`${runURL()}/turns`);
    expect(res.status).toBe(503);
    expect(await res.json()).toMatchObject({ error: { code: "unavailable" } });
  });
});

describe("GET /workflows/runs/:runId/steps/:stepId/state", () => {
  const dataDirs: string[] = [];
  afterAll(async () => {
    for (const dir of dataDirs.splice(0)) {
      await fs.promises.rm(dir, { recursive: true, force: true });
    }
  });

  const tokenUsage = {
    input: 3,
    output: 4,
    cacheRead: 0,
    cacheWrite: 0,
    thinking: 0,
  };
  const turns = [
    {
      role: "user" as const,
      content: [{ type: "text" as const, text: "Hello" }],
      timestamp: 1,
    },
    {
      role: "assistant" as const,
      content: [{ type: "text" as const, text: "Hi" }],
      model: "model-a",
      timestamp: 2,
    },
  ];

  const AGENT = { modelSources: [] };
  // The run's deployment: a top-level agent step, a loop, an onTrigger
  // section with an inline body, and an onTrigger section whose body is a
  // `{ ref }`.
  const launchSpec = {
    anchorRunId: RUN_ID,
    schemaVersion: 1,
    sessionId: "ses_test",
    deploymentDomain: testTenant.domain,
    sourceAuthorityPrincipalId: PRINCIPAL_ID,
    frozenApprovalBundle: {
      source: {
        kind: "asset",
        assetId: "ast_test",
        package: { format: "source", commitSha: "c0ffee".padEnd(40, "0") },
      },
      entry: "./workflow.mjs",
      projection: {
        id: "wf-export",
        triggers: [],
        stepOrder: ["specialist", "rounds", "section", "linked"],
        steps: {
          specialist: { kind: "step", agent: AGENT },
          rounds: {
            kind: "loop",
            body: {
              id: "rounds-body",
              triggers: [],
              stepOrder: ["drafter"],
              steps: { drafter: { kind: "step", agent: AGENT } },
            },
          },
          section: {
            kind: "onTrigger",
            body: {
              inline: {
                id: "section-body",
                triggers: [],
                stepOrder: ["reply", "notify", "fan"],
                steps: {
                  reply: { kind: "step", agent: AGENT },
                  notify: { kind: "action", after: ["reply"] },
                  fan: { kind: "map", step: { agent: AGENT } },
                },
              },
            },
          },
          linked: { kind: "onTrigger", body: { ref: "wf-linked" } },
        },
      },
      closure: { schemaVersion: "1", topLevel: [], entries: [] },
      approvedWireHash: "a".repeat(64),
      approvedGrants: [],
    },
    definitionArtifactId: null,
    grantSnapshot: null,
    sourceOfferingIds: ["offering-primary"],
    defaultSourceOfferingId: "offering-primary",
    createdAt: new Date("2025-01-01"),
  };

  /** An app over a Hub repo holding `stepId`'s committed state for the test run. */
  async function appWithState(
    stepId: string,
    {
      grants = [makeGrant({ resource: "workflow-run:*", action: "read" })],
      run = makeTestRun(),
      spec = launchSpec,
    }: {
      grants?: GrantRule[];
      run?: Record<string, unknown>;
      /** The run's launch spec row; null when the run has none. */
      spec?: Record<string, unknown> | null;
    } = {},
  ) {
    const dataDir = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "runs-step-state-"),
    );
    dataDirs.push(dataDir);
    const { repoStore } = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey: await generateKeyPair(),
    });
    await repoStore.writeTree(
      { kind: "hub" },
      workflowRunRepoId(RUN_ID, testTenant.domain),
      WORKFLOW_RUN_REF,
      {
        files: {
          [stepStateEntryPath(workflowRunStepStatePrefix(RUN_ID, stepId), 0)]:
            serializeStepStateEntry(turns, {
              pendingOperations: [],
              tokenUsage,
              connectorState: null,
              parkedReplyTargets: {},
              invocation: { runId: RUN_ID, stepId, attempt: 0 },
            }),
        },
        message: "seed step state",
      },
    );
    return createTestApp({
      grants,
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run,
        ...(spec !== null ? { launchSpec: spec } : {}),
      },
      repoStore,
    });
  }

  test("returns the step's committed state as a snapshot", async () => {
    const app = await appWithState("specialist");
    const res = await app.request(`${runURL()}/steps/specialist/state`);
    expect(res.status).toBe(200);
    expect(await res.json()).toEqual({
      version: 1,
      turns,
      tokenUsage,
      connectorState: null,
    });
  });

  test("answers a structured error when the committed state cannot be read", async () => {
    const dataDir = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "runs-step-state-"),
    );
    dataDirs.push(dataDir);
    const { repoStore } = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey: await generateKeyPair(),
    });
    const app = createTestApp({
      grants: [makeGrant({ resource: "workflow-run:*", action: "read" })],
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run: makeTestRun(),
        launchSpec,
      },
      repoStore: {
        ...repoStore,
        openCommittedReads: () =>
          Promise.reject(new Error("the run history is unreadable")),
      },
    });
    const res = await app.request(`${runURL()}/steps/specialist/state`);
    expect(res.status).toBe(500);
    expect(await res.json()).toMatchObject({
      error: { code: "step_state_unreadable" },
    });
  });

  test("refuses a caller who cannot read the run", async () => {
    for (const grants of [
      [],
      [makeGrant({ resource: "workflow-run:run_other", action: "read" })],
      [makeGrant({ resource: "workflow-run:*", action: "create" })],
    ]) {
      const app = await appWithState("specialist", { grants });
      const res = await app.request(`${runURL()}/steps/specialist/state`);
      expect(res.status).toBe(403);
      expect(await res.json()).toMatchObject({ error: { code: "forbidden" } });
    }
  });

  test("serves an onTrigger body step's state at its key in either form", async () => {
    const app = await appWithState("section.reply");
    for (const segment of ["section.reply", "section%2Ereply"]) {
      const res = await app.request(`${runURL()}/steps/${segment}/state`);
      expect(res.status).toBe(200);
      expect(await res.json()).toEqual({
        version: 1,
        turns,
        tokenUsage,
        connectorState: null,
      });
    }
  });

  // A nested step's state lives under the run at its key, so each case
  // holds committed state at the key it asks for.
  const keyForm = `a key names a top-level agent step, or an agent step in the body of a top-level onTrigger section as "<section>.<step>"`;
  test.each([
    [
      "a loop body step",
      "rounds.drafter",
      `names a top-level step of kind "loop", not an onTrigger section; ${keyForm}`,
    ],
    [
      "a step more than one level down",
      "section.reply.inner",
      `names a step more than one level below the top-level run; ${keyForm}`,
    ],
    [
      "a map item in a section's body",
      "section.fan[0]",
      `names a map item; ${keyForm}`,
    ],
    [
      "a step in a section's body that is not an agent step",
      "section.notify",
      "names no agent step in the body of its onTrigger section",
    ],
    [
      "a section that is not an onTrigger step",
      "specialist.reply",
      `names a top-level step of kind "step", not an onTrigger section; ${keyForm}`,
    ],
    [
      "a section whose body is a { ref }",
      "linked.reply",
      "names an onTrigger section whose body is a { ref } to a separately deployed workflow, whose steps the Hub cannot check",
    ],
  ])("404s the key of %s", async (_, key, problem) => {
    const app = await appWithState(key);
    const res = await app.request(
      `${runURL()}/steps/${encodeURIComponent(key)}/state`,
    );
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({
      error: {
        code: "not_found",
        message: `Step state key ${JSON.stringify(key)} ${problem}`,
      },
    });
  });

  test("404s a key of a run with no launch specification", async () => {
    for (const key of ["specialist", "section.reply"]) {
      const app = await appWithState(key, { spec: null });
      const res = await app.request(`${runURL()}/steps/${key}/state`);
      expect(res.status).toBe(404);
      expect(await res.json()).toMatchObject({
        error: {
          code: "not_found",
          message:
            "The run is not a deployment's top-level run, so its steps have no state to export",
        },
      });
    }
  });

  // An import refuses a top-level map item's key, so the export refuses it
  // too, though the item's state lives under the run at that key.
  test("404s a top-level map item's key in either form", async () => {
    const app = await appWithState("m[2]");
    for (const segment of ["m%5B2%5D", "m[2]"]) {
      const res = await app.request(`${runURL()}/steps/${segment}/state`);
      expect(res.status).toBe(404);
      expect(await res.json()).toMatchObject({
        error: {
          code: "not_found",
          message: `Step state key "m[2]" names no top-level agent step of the workflow; ${keyForm}`,
        },
      });
    }
  });

  test("404s a top-level key that names no agent step", async () => {
    const app = await appWithState("rounds");
    const res = await app.request(`${runURL()}/steps/rounds/state`);
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({
      error: {
        code: "not_found",
        message: `Step state key "rounds" names no top-level agent step of the workflow; ${keyForm}`,
      },
    });
  });

  test("404s an agent step with no committed state", async () => {
    const app = await appWithState("section.reply");
    const res = await app.request(`${runURL()}/steps/specialist/state`);
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({
      error: { code: "not_found", message: "The step has no committed state" },
    });
  });

  test("404s an unknown run", async () => {
    const app = await appWithState("specialist");
    const res = await app.request(
      `${runURL(TENANT_ID, "run_missing")}/steps/specialist/state`,
    );
    expect(res.status).toBe(404);
  });

  test("404s a run that another run spawned", async () => {
    const app = await appWithState("specialist", {
      run: makeTestRun({ anchorRunId: "run_parent", address: null }),
    });
    const res = await app.request(`${runURL()}/steps/specialist/state`);
    expect(res.status).toBe(404);
    expect(await res.json()).toMatchObject({ error: { code: "not_found" } });
  });

  test("503s when the run history is absent", async () => {
    const app = createTestApp({
      grants: [makeGrant({ resource: "workflow-run:*", action: "read" })],
      db: {
        tenant: testTenant,
        principal: testPrincipal,
        definition: testDefinition,
        run: makeTestRun(),
        launchSpec,
      },
    });
    const res = await app.request(`${runURL()}/steps/specialist/state`);
    expect(res.status).toBe(503);
  });
});

// ---------------------------------------------------------------------------
// Blob endpoint routing test
// ---------------------------------------------------------------------------

describe("GET /workflows/runs/blobs/:blobId", () => {
  test("blob route is reachable and not shadowed by /:runId", async () => {
    const app = createTestApp();
    const url = `/api/tenants/${TENANT_ID}/workflows/runs/blobs/bad-format`;
    const res = await app.request(url);

    // The blob handler rejects malformed IDs with 400.
    // If /:runId shadowed this route, we'd get 404 (no run "blobs").
    expect(res.status).toBe(400);
    const body: unknown = await res.json();
    expect(body).toMatchObject({ error: { code: "bad_request" } });
  });

  const MAIL_ID = "mail_blob";
  const blobURL = `/api/tenants/${TENANT_ID}/workflows/runs/blobs/blob_${MAIL_ID}_1`;
  const mail = {
    id: MAIL_ID,
    runId: RUN_ID,
    sessionId: "ses_test",
    raw: new TextEncoder().encode(
      'Content-Type: multipart/mixed; boundary="b"\r\n\r\n' +
        "--b\r\nContent-Type: text/plain\r\n\r\nhello\r\n--b--\r\n",
    ),
  };
  const db = { tenant: testTenant, principal: testPrincipal, mail };

  test("returns a part of a run's mail to a principal who can read the run", async () => {
    const app = createTestApp({
      db,
      grants: [makeGrant({ resource: `workflow-run:${RUN_ID}` })],
    });
    const res = await app.request(blobURL);
    expect(res.status).toBe(200);
    expect(await res.text()).toContain("hello");
  });

  test("refuses a part of a run's mail to a principal who can read only another run", async () => {
    const app = createTestApp({
      db,
      grants: [makeGrant({ resource: "workflow-run:run_other" })],
    });
    const res = await app.request(blobURL);
    expect(res.status).toBe(403);
    expect(await res.json()).toEqual({
      error: {
        code: "forbidden",
        message: "You do not have permission to perform this action",
      },
    });
  });
});

function lifecycleService(
  overrides: Partial<WorkflowLifecycleService> = {},
): WorkflowLifecycleService {
  return {
    getStatus: async () => ({
      runId: RUN_ID,
      status: "completed",
      policy: {},
      expiresAt: null,
      cancellationRequestedAt: null,
      cancellationDeadline: null,
      cancellationReason: null,
      capacityReleaseAt: null,
      standby: null,
      allocation: null,
    }),
    releaseCapacity: async () => "pending",
    releaseStoppedCleanup: async () => "released",
    requestCancellation: async () => "pending",
    requestStandby: async () => "pending",
    requestWake: async () => "pending",
    requestPause: async () => "pending",
    noteDeploymentInStandby: async () => undefined,
    reconcileNext: async () => false,
    ...overrides,
  };
}

describe("workflow lifecycle endpoints", () => {
  test("creating workflows does not grant permission to release their capacity", async () => {
    let called = false;
    const app = createTestApp({
      grants: [makeGrant({ resource: "workflow:*", action: "create" })],
      lifecycleService: lifecycleService({
        releaseCapacity: async () => {
          called = true;
          return "pending";
        },
      }),
    });
    expect(
      (await app.request(`${runURL()}/capacity/release`, { method: "POST" }))
        .status,
    ).toBe(403);
    expect(called).toBe(false);
  });

  test("release is scoped to the managed run and advertises its status endpoint", async () => {
    const calls: string[][] = [];
    const app = createTestApp({
      grants: [
        makeGrant({ resource: `workflow-run:${RUN_ID}`, action: "manage" }),
      ],
      lifecycleService: lifecycleService({
        releaseCapacity: async (tenantId, runId) => {
          calls.push([tenantId, runId]);
          return "pending";
        },
      }),
    });
    const response = await app.request(`${runURL()}/capacity/release`, {
      method: "POST",
    });
    expect(response.status).toBe(202);
    expect(response.headers.get("Location")).toBe(`${runURL()}/lifecycle`);
    expect(calls).toEqual([[TENANT_ID, RUN_ID]]);
  });

  test.each(["standby", "pause", "wake"] as const)(
    "reading a run does not grant %s",
    async (wanted) => {
      let called = false;
      const request = async () => {
        called = true;
        return "pending" as const;
      };
      const app = createTestApp({
        grants: [makeGrant({ action: "read" })],
        lifecycleService: lifecycleService({
          requestStandby: request,
          requestPause: request,
          requestWake: request,
        }),
      });
      expect(
        (await app.request(`${runURL()}/${wanted}`, { method: "POST" })).status,
      ).toBe(403);
      expect(called).toBe(false);
    },
  );

  test.each([
    ["standby", "pending", 202],
    ["standby", "settled", 204],
    ["standby", "terminal", 409],
    ["standby", "cancelling", 409],
    ["standby", "unallocated", 409],
    ["standby", "paused", 409],
    ["standby", "resuming", 409],
    ["standby", "not_found", 404],
    ["pause", "pending", 202],
    ["pause", "settled", 204],
    ["pause", "terminal", 409],
    ["pause", "cancelling", 409],
    ["pause", "unallocated", 409],
    ["pause", "resuming", 409],
    ["pause", "not_found", 404],
    ["wake", "pending", 202],
    ["wake", "settled", 204],
    ["wake", "terminal", 409],
    ["wake", "cancelling", 409],
    ["wake", "unallocated", 409],
    ["wake", "not_found", 404],
  ] as const)("%s reports %s as %d", async (wanted, result, status) => {
    const calls: string[] = [];
    const app = createTestApp({
      grants: [
        makeGrant({ resource: `workflow-run:${RUN_ID}`, action: "manage" }),
      ],
      lifecycleService: lifecycleService({
        requestStandby: async (tenantId, runId) => {
          calls.push(`standby ${tenantId} ${runId}`);
          return result;
        },
        requestPause: async (tenantId, runId) => {
          calls.push(`pause ${tenantId} ${runId}`);
          return result;
        },
        requestWake: async (tenantId, runId) => {
          calls.push(`wake ${tenantId} ${runId}`);
          return result;
        },
      }),
    });
    const response = await app.request(`${runURL()}/${wanted}`, {
      method: "POST",
    });
    expect(response.status).toBe(status);
    expect(response.headers.get("Location")).toBe(
      status === 202 ? `${runURL()}/lifecycle` : null,
    );
    expect(calls).toEqual([`${wanted} ${TENANT_ID} ${RUN_ID}`]);
  });

  test.each([
    ["no body", undefined, false],
    ["no release", { releaseCapacity: false }, false],
    ["a release", { releaseCapacity: true }, true],
  ] as const)(
    "a pause with %s passes it on",
    async (_case, body, releaseCapacity) => {
      const calls: { runId: string; releaseCapacity: boolean }[] = [];
      const app = createTestApp({
        grants: [
          makeGrant({ resource: `workflow-run:${RUN_ID}`, action: "manage" }),
        ],
        lifecycleService: lifecycleService({
          requestPause: async (_tenantId, runId, options) => {
            calls.push({ runId, releaseCapacity: options.releaseCapacity });
            return "pending";
          },
        }),
      });
      const response = await app.request(`${runURL()}/pause`, {
        method: "POST",
        ...(body === undefined
          ? {}
          : {
              headers: { "Content-Type": "application/json" },
              body: JSON.stringify(body),
            }),
      });
      expect(response.status).toBe(202);
      expect(calls).toEqual([{ runId: RUN_ID, releaseCapacity }]);
    },
  );

  test("a pause refuses a field it does not know", async () => {
    let called = false;
    const app = createTestApp({
      grants: [
        makeGrant({ resource: `workflow-run:${RUN_ID}`, action: "manage" }),
      ],
      lifecycleService: lifecycleService({
        requestPause: async () => {
          called = true;
          return "pending";
        },
      }),
    });
    const response = await app.request(`${runURL()}/pause`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ release_capacity: true }),
    });
    expect(response.status).toBe(400);
    expect(called).toBe(false);
  });

  test("a pause refuses a release that is not a boolean", async () => {
    let called = false;
    const app = createTestApp({
      grants: [
        makeGrant({ resource: `workflow-run:${RUN_ID}`, action: "manage" }),
      ],
      lifecycleService: lifecycleService({
        requestPause: async () => {
          called = true;
          return "pending";
        },
      }),
    });
    const response = await app.request(`${runURL()}/pause`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ releaseCapacity: "yes" }),
    });
    expect(response.status).toBe(400);
    expect(called).toBe(false);
  });

  test("exhausted cleanup reports the required intervention", async () => {
    const app = createTestApp({
      grants: [makeGrant({ action: "manage" })],
      lifecycleService: lifecycleService({
        releaseCapacity: async () => "cleanup_exhausted",
      }),
    });
    const response = await app.request(`${runURL()}/capacity/release`, {
      method: "POST",
    });
    expect(response.status).toBe(409);
    const body = await response.text();
    expect(body).toContain("Automatic cleanup retries are exhausted");
    expect(body).toContain("operator intervention is required");
  });

  test("permanent cleanup failure is visible rather than accepted as a retry", async () => {
    const app = createTestApp({
      grants: [makeGrant({ action: "manage" })],
      lifecycleService: lifecycleService({
        releaseCapacity: async () => "cleanup_failed",
      }),
    });
    expect(
      (await app.request(`${runURL()}/capacity/release`, { method: "POST" }))
        .status,
    ).toBe(409);
  });

  test("a cleanup disconnect timeout explains reconnect and operator recovery", async () => {
    const app = createTestApp({
      grants: [makeGrant({ action: "manage" })],
      lifecycleService: lifecycleService({
        releaseCapacity: async () => "cleanup_disconnected",
      }),
    });
    const response = await app.request(`${runURL()}/capacity/release`, {
      method: "POST",
    });
    expect(response.status).toBe(409);
    const body = await response.text();
    expect(body).toContain("resumes only if the sidecar reconnects");
    expect(body).toContain(
      "If the sidecar has been destroyed, operator recovery is required",
    );
  });

  test("managing a run does not grant recovery of its stopped cleanup", async () => {
    let called = false;
    const app = createTestApp({
      grants: [makeGrant({ action: "manage" })],
      lifecycleService: lifecycleService({
        releaseStoppedCleanup: async () => {
          called = true;
          return "released";
        },
      }),
    });
    const response = await app.request(`${runURL()}/capacity/recover`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ generation: 1 }),
    });
    expect(response.status).toBe(403);
    expect(called).toBe(false);
  });

  test("recovery releases the inspected generation on the caller's word", async () => {
    const calls: unknown[][] = [];
    const app = createTestApp({
      grants: [
        makeGrant({ resource: `workflow-run:${RUN_ID}`, action: "recover" }),
      ],
      lifecycleService: lifecycleService({
        releaseStoppedCleanup: async (...args) => {
          calls.push(args);
          return "released";
        },
      }),
    });
    const response = await app.request(`${runURL()}/capacity/recover`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ generation: 3 }),
    });
    expect(response.status).toBe(204);
    expect(calls).toEqual([[TENANT_ID, RUN_ID, 3, PRINCIPAL_ID]]);
  });

  test.each([
    ["not_stopped", 409],
    ["generation_mismatch", 409],
    ["not_found", 404],
  ] as const)("recovery reports %s as %d", async (result, status) => {
    const app = createTestApp({
      grants: [makeGrant({ action: "recover" })],
      lifecycleService: lifecycleService({
        releaseStoppedCleanup: async () => result,
      }),
    });
    const response = await app.request(`${runURL()}/capacity/recover`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({ generation: 1 }),
    });
    expect(response.status).toBe(status);
  });

  test("recovery requires the inspected generation", async () => {
    let called = false;
    const app = createTestApp({
      grants: [makeGrant({ action: "recover" })],
      lifecycleService: lifecycleService({
        releaseStoppedCleanup: async () => {
          called = true;
          return "released";
        },
      }),
    });
    const response = await app.request(`${runURL()}/capacity/recover`, {
      method: "POST",
      headers: { "Content-Type": "application/json" },
      body: JSON.stringify({}),
    });
    expect(response.status).toBe(400);
    expect(called).toBe(false);
  });

  test("read access can observe policy and deadlines without management access", async () => {
    const app = createTestApp({
      grants: [makeGrant({ action: "read" })],
      lifecycleService: lifecycleService(),
    });
    const response = await app.request(`${runURL()}/lifecycle`);
    expect(response.status).toBe(200);
    expect(await response.json()).toMatchObject({
      runId: RUN_ID,
      status: "completed",
      expiresAt: null,
    });
  });

  test("tenant membership alone cannot change lifecycle limits", async () => {
    const app = createTestApp({ grants: [makeGrant({ action: "read" })] });
    const response = await app.request(`/api/tenants/${TENANT_ID}`, {
      method: "PATCH",
      headers: { "content-type": "application/json" },
      body: JSON.stringify({ config: { lifecycle: { maxLifetime: "1h" } } }),
    });
    expect(response.status).toBe(403);
  });
});
