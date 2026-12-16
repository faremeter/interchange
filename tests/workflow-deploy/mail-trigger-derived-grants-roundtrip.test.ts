// Trigger-route grant derivation + commit, under real constraints.
//
// INTR-339's headline: when a workflow run is triggered, the run's
// authorization grants are DERIVED from the deployment's definition and
// committed to Postgres before the run dispatches. This test drives that
// derivation through the PRODUCTION `POST /workflows/:runId/mail`
// route against a real migrated schema and a real sidecar subprocess:
//
//   - The workflow's single ACTION step declares `effect:{requires:
//     ["fs:write"]}`. The deploy-time capability walk lifts that into a
//     `effect:fs:write` runtime grant, frozen onto the definition version at
//     approval; the trigger route materializes it onto a fresh run principal
//     and commits the principal + run + grant rows in one transaction
//     (`commitRunGrants`). The route declares NO `grants` inline -- the
//     `effect:fs:write` row exists only because the WALK derived it, which is
//     the property under test.
//   - The workflow is deployed BY SOURCE-REF (bundle a source entry module
//     into a hub asset, probe it, approve+freeze it against a real DB, deploy
//     the source-ref frame). The freeze writes the deployment's
//     `workflow_definition` + frozen version (with the grant-walk snapshot) and
//     the anchor `workflow_run` row, so the trigger route reads a genuinely
//     approved deployment rather than a hand-seeded one.
//   - `createApp` is wired with the real `h.db`, a real `assetService` +
//     `repoStore` (so the `/workflows` routes mount), a real DB-backed grant
//     store, and the fixture's real `env.hub.router`. The route's
//     `routeMail`, which carries the run's grants, therefore reaches the
//     SAME deployed sidecar the fixture stood up, so a 202 means the run was
//     genuinely accepted for dispatch.
//   - The committed rows insert under real foreign keys: `workflow_run`'s
//     `anchorRunId` references its anchor run's `workflow_run.id`, and the run
//     principal is a real `principal` row. A broken derivation or a wrong
//     deployment id fails at the DB, not at a mock.
//
// SCOPE. This proves the route's grant DERIVATION + DB COMMIT under real
// constraints. It does NOT exercise the runtime CONSUME side: the sidecar
// workflow host does not execute action primitives, so the dispatched run
// fails its action step and never runs the effect. That downstream failure is
// expected and irrelevant here -- the derivation and commit both complete
// before the run dispatches, and those are what this test asserts.

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";
import { and, eq } from "drizzle-orm";
import { type } from "arktype";

import { createGrantStore } from "@intx/db";
import {
  grant as grantTable,
  principal as principalTable,
  tenant as tenantTable,
  workflowRun as workflowRunTable,
} from "@intx/db/schema";
import { createSSHSignature, generateKeyPair } from "@intx/crypto";
import { createApp, type GetSession } from "@intx/hub-api";
import {
  createAssetService,
  createRepoStore,
  workflowAuthorize,
  workflowKindHandler,
  workflowRunAuthorize,
  workflowRunKindHandler,
  type AuthorizeFn,
  type EventCollectorRegistry,
  type RepoStore,
  type SessionService,
} from "@intx/hub-sessions";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import type { KeyPair } from "@intx/types/key-pair";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedGrant,
  seedPrincipal,
  seedPrincipalKey,
  tenantSlugFromId,
} from "@intx/test-harness/seed";
import { createApprovalSet, type ApprovalSet } from "@intx/workflow-deploy";
import { formatRunAddress } from "@intx/types/agent-address";

import {
  deployWorkflowSourceForTest,
  startDeployFlowEnv,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { actionStepEntry } from "./fixtures/action-step";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

// The tenant domain must equal the fixture's deploy domain so the route's
// derived address (`<anchorRunId>@<tenant.domain>`) matches the
// address the fixture deployed the sidecar workflow under; otherwise
// `routeMail` routes to an unknown address and the route
// returns 409 instead of 202.
const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_mail-trigger-derived-grants-1";
const TENANT_ID = "tnt_mail_trigger_derived";
const CALLER_USER_ID = "usr_mail_trigger_caller";
const CALLER_PRINCIPAL_ID = "prn_mail_trigger_caller";
const DEFINITION_ASSET_ID = "ast_mail_trigger_wf";
const STEP_ID = "act";

const deploymentMailAddress = formatRunAddress(
  DEPLOYMENT_ID,
  DEPLOYMENT_DOMAIN,
);

// The trigger route's 202 body shape. Validated rather than cast so a
// route response drift surfaces at the boundary.
const TriggerResponse = type({
  runId: "string",
  address: "string",
  messageId: "string",
});

let env: DeployFlowEnv;
let h: TestDb;
let signingKey: KeyPair;
const tempDirs: string[] = [];

function createMockGetSession(userId: string): GetSession {
  const now = new Date("2025-01-01");
  return async () => ({
    user: {
      id: userId,
      email: "caller@example.com",
      emailVerified: true,
      name: "Caller",
      createdAt: now,
      updatedAt: now,
    },
    session: {
      id: "session_mail_trigger",
      userId,
      token: "tok_mail_trigger",
      expiresAt: new Date("2999-01-01"),
      createdAt: now,
      updatedAt: now,
    },
  });
}

function notImpl(name: string): never {
  throw new Error(`mail-trigger derived-grants mock: ${name} not implemented`);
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

// A real RepoStore carrying both kinds the `/workflows` routes mount over: the
// workflow asset and the deployment's workflow-run lifecycle.
async function createWorkflowRepoStore(): Promise<RepoStore> {
  const dataDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "mail-trigger-derived-"),
  );
  tempDirs.push(dataDir);
  const signer = async (payload: string) =>
    createSSHSignature(payload, signingKey.privateKey, signingKey.publicKey);
  const authorize: AuthorizeFn = (principal, repoId, ref, act) => {
    if (repoId.kind === "workflow") {
      return workflowAuthorize(principal, repoId, ref, act);
    }
    if (repoId.kind === "workflow-run") {
      return workflowRunAuthorize(principal, repoId, ref, act);
    }
    return { allowed: false, reason: `no authorize for ${repoId.kind}` };
  };
  return createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey,
    handlers: {
      workflow: workflowKindHandler,
      "workflow-run": workflowRunKindHandler,
    },
    authorize,
    signingCallback: () => signer,
  });
}

describe.skipIf(!harnessDbEnvAvailable())(
  "mail trigger derives and commits run grants under real constraints",
  () => {
    let hasRun = false;

    beforeAll(async () => {
      signingKey = await generateKeyPair();
      h = await createTestDb();
      env = await startDeployFlowEnv({ db: h.db });
    });

    afterAll(async () => {
      await env.teardown();
      await h.close();
      for (const d of tempDirs.splice(0)) {
        await fs.promises.rm(d, { recursive: true, force: true });
      }
    });

    beforeEach(async () => {
      await h.reset();
    });

    afterEach(async () => {
      await h.reset();
    });

    test("commits the run principal, run row, and derived effect grant", async () => {
      // Single shared sidecar subprocess: guard against a second test
      // reusing the warm deploy state under a different DB reset.
      if (hasRun) {
        throw new Error(
          "this suite assumes a single test per shared subprocess env; " +
            "add a new scenario in its own file with its own env instead",
        );
      }
      hasRun = true;

      // Seed the tenancy the route resolves against. The tenant carries
      // the deploy domain so the derived address matches the sidecar
      // deployment; the caller is an active user-principal (for
      // resolveTenant) holding the `workflow-run:<id>/manage` grant the
      // `/mail` route's middleware requires.
      await h.db.insert(tenantTable).values({
        id: TENANT_ID,
        name: TENANT_ID,
        slug: tenantSlugFromId(TENANT_ID),
        domain: DEPLOYMENT_DOMAIN,
        parentId: null,
      });
      await seedPrincipal(h.db, {
        id: CALLER_PRINCIPAL_ID,
        tenantId: TENANT_ID,
        kind: "user",
        refId: CALLER_USER_ID,
        status: "active",
      });
      // The caller signs the trigger mail with its durable hub principal key,
      // which production mints at principal creation; the direct row insert
      // above bypasses that, so mint it here or the trigger's sign() throws.
      await seedPrincipalKey(h.db, CALLER_PRINCIPAL_ID);
      // The `workflow`-kind asset the frozen definition projects over. The
      // deploy freeze writes a `workflow_definition` over this asset, and the
      // trigger route reads this asset row to hydrate.
      await seedAsset(h.db, {
        id: DEFINITION_ASSET_ID,
        tenantId: TENANT_ID,
        kind: "workflow",
        name: "mail-trigger-derived-wf",
        creatorPrincipalId: CALLER_PRINCIPAL_ID,
      });
      await seedGrant(h.db, {
        id: "grant-caller-manage",
        tenantId: TENANT_ID,
        resource: `workflow-run:${DEPLOYMENT_ID}`,
        action: "manage",
        effect: "allow",
        origin: "system",
        principalId: CALLER_PRINCIPAL_ID,
      });
      // The mail that starts the run also needs a send grant, as the
      // caller of a tenant made through the route holds by its role.
      await seedGrant(h.db, {
        id: "grant-caller-manage-send",
        tenantId: TENANT_ID,
        resource: `mail.send:tenant:${TENANT_ID}`,
        action: "send",
        effect: "allow",
        origin: "system",
        principalId: CALLER_PRINCIPAL_ID,
      });

      // Deploy the action-step workflow BY SOURCE-REF to the real sidecar. The
      // freeze writes the deployment's definition + frozen grant snapshot (the
      // effect:fs:write derivation) and the anchor workflow_run row the trigger
      // route reads; the deploy frame makes the address routable so the route's
      // routeMail reaches this deployment.
      const inferenceSource: InferenceSource = {
        id: "anthropic:mock-model",
        provider: "anthropic",
        baseURL: `http://localhost:${String(env.inference.server.port)}`,
        credentialId: "sk-mock",
        model: "mock-model",
      };
      const config: HarnessConfig = {
        sessionId: env.identity.sessionId,
        agentAddress: deploymentMailAddress,
        sources: [inferenceSource],
        defaultSource: "anthropic:mock-model",
      };
      // The action step declares `effect:{requires:["fs:write"]}`; the walk
      // lifts `effect:fs:write`, which the operator must approve so the gate
      // freezes it into the snapshot the route derives from.
      const operatorApprovals: ApprovalSet = createApprovalSet([
        "effect:fs:write",
        `mail.address:${deploymentMailAddress}`,
      ]);
      const handle = await deployWorkflowSourceForTest(env, {
        entryModule: actionStepEntry({
          address: deploymentMailAddress,
          stepId: STEP_ID,
          handler: "writer",
          requires: ["fs:write"],
        }),
        // The entry exports the `writer` handler; point interchange.actions at
        // it so the child host resolves the action at establish.
        actions: "./workflow.mjs",
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        sourceAuthorityPrincipalId: CALLER_PRINCIPAL_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: deploymentMailAddress,
        approvals: operatorApprovals,
        config,
        sources: { [STEP_ID]: [inferenceSource] },
      });
      if (!handle.publicKey) {
        throw new Error(
          `deployWorkflowSourceForTest returned no publicKey\n${env.sidecarDiagnostics()}`,
        );
      }

      const repoStore = await createWorkflowRepoStore();
      const assetService = createAssetService({ db: h.db, repoStore });
      const grantStore = createGrantStore(h.db);
      const triggerApp = createApp({
        getSession: createMockGetSession(CALLER_USER_ID),
        authHandler: () => new Response("", { status: 404 }),
        db: h.db,
        grantStore,
        sidecarRouter: env.hub.router,
        workflowDispatch: env.workflowDispatch,
        sessionService: createMockSessionService(),
        eventCollectors: createMockEventCollectors(),
        assetService,
        repoStore,
        maxTarballBytes: 10_000_000,
      });

      const res = await triggerApp.request(
        `/api/tenants/${TENANT_ID}/workflows/${DEPLOYMENT_ID}/mail`,
        {
          method: "POST",
          headers: { "content-type": "application/json" },
          body: JSON.stringify({ content: "kick off" }),
        },
      );
      if (res.status !== 202) {
        const body: unknown = await res.json();
        throw new Error(
          `expected 202 from /mail, got ${String(res.status)}: ${JSON.stringify(body)}\n${env.sidecarDiagnostics()}`,
        );
      }
      const rawJson: unknown = await res.json();
      const json = TriggerResponse.assert(rawJson);
      expect(json.runId).toBe(DEPLOYMENT_ID);
      expect(json.address).toBe(deploymentMailAddress);
      // The route keys the run on the deployment's local part (the stable
      // runId), not this message's Message-ID.
      const runId = DEPLOYMENT_ID;

      // ---- The run principal committed (kind workflow, refId = runId) ----
      const principals = await h.db
        .select()
        .from(principalTable)
        .where(
          and(
            eq(principalTable.tenantId, TENANT_ID),
            eq(principalTable.kind, "workflow"),
            eq(principalTable.refId, runId),
          ),
        );
      expect(principals).toHaveLength(1);
      const runPrincipal = principals[0];
      if (runPrincipal === undefined) throw new Error("unreachable");

      // ---- The run row committed, FK'd to the real deployment ----
      const runs = await h.db
        .select()
        .from(workflowRunTable)
        .where(eq(workflowRunTable.id, runId));
      expect(runs).toHaveLength(1);
      const runRow = runs[0];
      if (runRow === undefined) throw new Error("unreachable");
      expect(runRow.anchorRunId).toBe(DEPLOYMENT_ID);
      expect(runRow.tenantId).toBe(TENANT_ID);
      expect(runRow.principalId).toBe(runPrincipal.id);

      // ---- The DERIVED effect grant committed on the run principal ----
      const grants = await h.db
        .select()
        .from(grantTable)
        .where(eq(grantTable.principalId, runPrincipal.id));
      const effectGrant = grants.find((g) => g.resource === "effect:fs:write");
      if (effectGrant === undefined) {
        throw new Error(
          `no effect:fs:write grant committed on the run principal; got ${JSON.stringify(
            grants.map((g) => g.resource),
          )}`,
        );
      }
      expect(effectGrant.action).toBe("invoke");
      expect(effectGrant.effect).toBe("allow");
      expect(effectGrant.origin).toBe("creator");
    });
  },
);
