// The deploy route refuses a workflow whose agent step's state key is too long.
//
// A step keeps its state in a directory named for its URL-encoded place key,
// its path of step ids joined with ".", and a directory name is limited to 255
// bytes. The probe gate refuses a deployment with a longer key, so the step
// does not fail later when it runs. This drives that refusal through the
// PRODUCTION `POST /workflows/deployments` route, against a REAL session
// service backed by real Postgres and a live sidecar that probes the source.
// The workflow has an onTrigger section whose body agent step makes the key
// `<section>.<step>` 261 bytes long, though each id alone fits.
//
// A control deploys the same shape with a key of exactly 255 bytes, so the
// refusal comes from the key length and not from the shape.
//
// Harness justification: SPAWN-REAL. Real hub route, real session service,
// real sidecar subprocess for the probe, and mock inference.

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";

import { createNoopCredentialCipher } from "@intx/crypto";
import { tenant as tenantTable } from "@intx/db/schema";
import { createApp, type GetSession } from "@intx/hub-api";
import {
  createAssetService,
  createSessionService,
  DEFAULT_ASSET_REF,
  type EventCollectorRegistry,
  type PreparedWorkflowDeployer,
  type RepoId,
  type SessionService,
} from "@intx/hub-sessions";
import type { InferenceSource } from "@intx/types/inference-config";
import type { WorkflowDefinitionAssetSource } from "@intx/types/workflow-sources";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedGrant,
  seedPrincipal,
  tenantSlugFromId,
} from "@intx/test-harness/seed";

import {
  startDeployFlowEnv,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { bundleWorkflowEntry } from "../hub-agent/lib/bundle-workflow-entry";
import { createProvisionedDeploymentStandIn } from "./provisioned-deployment-stand-in";
import { onTriggerBodyEntry } from "./fixtures/on-trigger-body";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const TENANT_ID = "tnt_step_place_route";
const CALLER_USER_ID = "usr_step_place_route_caller";
const CALLER_PRINCIPAL_ID = "prn_step_place_route_caller";
const WORKFLOW_ENTRY = "./workflow.mjs";

// The route mints the deployment address, so the source names a placeholder
// address in the tenant domain. No run is fired.
const PLACEHOLDER_ADDRESS = `placeholder@${DEPLOYMENT_DOMAIN}`;

const SECTION_ID = "s".repeat(20);

const ErrorBody = type({ error: { code: "string", message: "string" } });

let env: DeployFlowEnv;
let h: TestDb;
let sessionService: SessionService & PreparedWorkflowDeployer;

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
      id: "session_step_place_route",
      userId,
      token: "tok_step_place_route",
      expiresAt: new Date("2999-01-01"),
      createdAt: now,
      updatedAt: now,
    },
  });
}

function notImpl(name: string): never {
  throw new Error(`step-place-route mock: ${name} not implemented`);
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

// Seed a `workflow`-kind git source asset whose onTrigger body has the agent
// step `bodyStepId`, and return the source the route deploys.
async function seedSource(
  assetId: string,
  bodyStepId: string,
): Promise<WorkflowDefinitionAssetSource> {
  const entryModule = onTriggerBodyEntry({
    address: PLACEHOLDER_ADDRESS,
    sectionId: SECTION_ID,
    body: {
      variant: "agent",
      stepId: bodyStepId,
      systemPrompt: "You are the step place key probe agent.",
    },
  });
  const scratchDir = await fs.mkdtemp(
    path.join(os.tmpdir(), "step-place-route-fixture-"),
  );
  let workflowJs: string;
  try {
    workflowJs = await bundleWorkflowEntry(scratchDir, entryModule);
  } finally {
    await fs.rm(scratchDir, { recursive: true, force: true });
  }

  const repoId: RepoId = { kind: "workflow", id: assetId };
  await env.hub.agentRepoStore.repoStore.initRepo(repoId);
  const { commitSha } = await env.hub.agentRepoStore.repoStore.writeTree(
    { kind: "hub" },
    repoId,
    DEFAULT_ASSET_REF,
    {
      files: {
        "package.json": JSON.stringify({
          name: "@wf/step-place-route-fixture",
          version: "1.0.0",
          interchange: { workflow: WORKFLOW_ENTRY },
        }),
        "workflow.mjs": workflowJs,
      },
      message: `seed step-place-route source for ${assetId}`,
    },
  );
  return {
    kind: "asset",
    assetId,
    package: { format: "source", commitSha },
  };
}

async function deployThroughRoute(
  assetId: string,
  bodyStepId: string,
): Promise<Response> {
  await seedAsset(h.db, {
    id: assetId,
    tenantId: TENANT_ID,
    kind: "workflow",
    name: assetId,
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });
  const source = await seedSource(assetId, bodyStepId);

  const inferenceSource: InferenceSource = {
    id: "anthropic:mock-model",
    provider: "anthropic",
    baseURL: `http://localhost:${String(env.inference.server.port)}`,
    credentialId: "sk-mock",
    model: "mock-model",
  };
  const workflowAllocationService = createProvisionedDeploymentStandIn({
    db: h.db,
    env,
    sessionService,
    inferenceSource,
    sourceRepoKind: "workflow",
    credentialCipher: createNoopCredentialCipher(),
    seedInferenceCredentials: true,
  });

  const app = createApp({
    getSession: createMockGetSession(CALLER_USER_ID),
    authHandler: () => new Response("", { status: 404 }),
    db: h.db,
    sidecarRouter: env.hub.router,
    workflowDispatch: env.workflowDispatch,
    sessionService,
    workflowAllocationService,
    eventCollectors: createMockEventCollectors(),
    assetService: createAssetService({
      db: h.db,
      repoStore: env.hub.agentRepoStore.repoStore,
    }),
    repoStore: env.hub.agentRepoStore.repoStore,
    maxTarballBytes: 10_000_000,
  });

  return app.request(`/api/tenants/${TENANT_ID}/workflows/deployments`, {
    method: "POST",
    headers: { "content-type": "application/json" },
    body: JSON.stringify({
      source,
      entry: WORKFLOW_ENTRY,
      sourceOfferingIds: [inferenceSource.id],
      defaultSourceOfferingId: inferenceSource.id,
    }),
  });
}

describe.skipIf(!harnessDbEnvAvailable())(
  "the deploy route refuses a step whose state key is too long",
  () => {
    beforeAll(async () => {
      h = await createTestDb();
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
      // The deploy route gates on `workflow:*` / `create` for the caller
      // and `asset:<id>` / `read` for the named source.
      await seedGrant(h.db, {
        id: "grant-step-place-route-create",
        tenantId: TENANT_ID,
        resource: "workflow:*",
        action: "create",
        effect: "allow",
        origin: "system",
        principalId: CALLER_PRINCIPAL_ID,
      });
      await seedGrant(h.db, {
        id: "grant-step-place-route-asset-read",
        tenantId: TENANT_ID,
        resource: "asset:*",
        action: "read",
        effect: "allow",
        origin: "system",
        principalId: CALLER_PRINCIPAL_ID,
      });

      env = await startDeployFlowEnv({ db: h.db });

      // The route reads the session service's construction-time db, so it
      // must be bound to real Postgres. Reuse the harness's real
      // sidecar-connected router and repo store.
      sessionService = createSessionService({
        loadRunCredentials: async () => null,
        sidecarRouter: env.hub.router,
        sidecarAllocationRouter: env.hub.router,
        agentRepoStore: env.hub.agentRepoStore,
        db: h.db,
        toolPackageRegistries: {
          httpRegistries: new Map([
            ["npmjs", { url: "https://registry.test" }],
          ]),
          defaultRegistry: "npmjs",
        },
      });
    });

    afterAll(async () => {
      if (env !== undefined) await env.teardown();
      if (h !== undefined) await h.close();
    });

    test("answers 409 invalid_workflow and names the step chain", async () => {
      // 20 + 1 + 240 = 261 bytes encoded.
      const bodyStepId = "b".repeat(240);
      const res = await deployThroughRoute(
        "ast_step_place_route_long",
        bodyStepId,
      );

      const body = ErrorBody(await res.json());
      if (body instanceof type.errors) {
        throw new Error(`unexpected error body: ${body.summary}`);
      }
      expect(res.status).toBe(409);
      expect(body.error.code).toBe("invalid_workflow");
      expect(body.error.message).toContain("step_place_keys_too_long");
      expect(body.error.message).toContain(`${SECTION_ID} > ${bodyStepId}`);
      expect(body.error.message).toContain("261 bytes encoded");
    });

    test("deploys the same shape with a key of exactly 255 bytes", async () => {
      // 20 + 1 + 234 = 255 bytes encoded.
      const res = await deployThroughRoute(
        "ast_step_place_route_fits",
        "b".repeat(234),
      );
      if (res.status !== 201) {
        const body: unknown = await res.json();
        throw new Error(
          `expected 201 from the deploy route, got ${String(res.status)}: ${JSON.stringify(body)}\n${env.sidecarDiagnostics()}`,
        );
      }
      expect(res.status).toBe(201);
    });
  },
);
