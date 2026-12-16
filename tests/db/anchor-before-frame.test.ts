// The prepared source-ref deploy against a real DB.
//
// A prepared deploy's anchor `workflow_run` row exists from prepare time, before
// the deploy frame goes out. The frame spawns the child, whose first events pack
// can race the ack back to the hub, so `receiveWorkflowRunPack` must accept a
// pack against a live "deployed" anchor whose run principal has no key yet. A
// refused deploy must record its refusal and fence the allocation even when the
// sidecar connection drops first.

import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";
import { eq } from "drizzle-orm";

import { defineAgent } from "@intx/agent";
import { DeploymentRejectedError } from "@intx/types/sidecar";
import { createNoopCredentialCipher, generateKeyPair } from "@intx/crypto";
import {
  createSidecarAllocationStore,
  runPrincipalActiveKeySql,
} from "@intx/db";
import {
  sidecarAllocation,
  workflowDefinition,
  workflowRun,
} from "@intx/db/schema";
import {
  createWorkflowHistoryReceiveTracker,
  createAgentRepoStore,
  createHubSessionLookups,
  createSessionService,
  createSidecarRouter,
  type AgentRepoStore,
} from "@intx/hub-sessions";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import { seedTenants, seedWorkflowRun } from "@intx/test-harness/seed";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import type { KeyPair } from "@intx/types/key-pair";
import { WorkflowProjectionDefinition } from "@intx/types/sidecar";
import type { ToolPackageManifest } from "@intx/types/tool-packages";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import { defineWorkflow, projectLiveToInert, step } from "@intx/workflow";
import { createApprovalSet, type ApprovalSet } from "@intx/workflow-deploy";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import { formatRunAddress } from "@intx/types/agent-address";

import { seedInferenceCredentials } from "../hub-agent/lib/deploy-flow-env";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const TENANT_ID = "tnt_anchor_before_frame";
const DEFINITION_ID = "def_anchor_before_frame";
const DEPLOYMENT_DOMAIN = "workflow.interchange";
const ANCHOR_RUN_ID = "run_abcdef0123456789abcdef0123456789";
const DEPLOY_ADDRESS = formatRunAddress(ANCHOR_RUN_ID, DEPLOYMENT_DOMAIN);
const WORKFLOW_RUN_REPO_ID = workflowRunRepoIdForAddress(DEPLOY_ADDRESS).id;
const WORKFLOW_RUN_REF = "refs/heads/events";
const ALLOC_ID = "alloc-anchor-test";
const ALLOC_GENERATION = 1;

const INFERENCE_SOURCE: InferenceSource = {
  id: "src-only",
  provider: "anthropic",
  baseURL: "https://api.example/anthropic",
  credentialId: "secret-only",
  model: "mock-model",
};
const SOURCES = { only: [INFERENCE_SOURCE] };
const MANIFEST_DIGEST = "1".repeat(64);
const CONFIG: HarnessConfig = {
  sessionId: "ses-anchor-before-frame",
  agentAddress: DEPLOY_ADDRESS,
  sources: Object.values(SOURCES).flat(),
  defaultSource: "src-only",
};

// Reproduce the approve output a prepared deploy consumes, by hand: the gate's
// ok-arm is a plain object, so a real gate/freeze run is unnecessary here. Project a trivial single-step
// definition to inert wire form, hash it, and pair it with an empty closure.
async function makeApproveBundle(): Promise<{
  approval: {
    ok: true;
    definitionId: string;
    approvedWireHash: string;
    approvedSurface: ApprovalSet;
    projection: WorkflowProjectionDefinition;
  };
  projection: WorkflowProjectionDefinition;
  closure: ToolPackageManifest;
}> {
  const stubAgent = defineAgent({
    id: "stub",
    systemPrompt: "you stub",
    tools: [],
    capabilities: [],
    inference: { sources: [{ provider: "anthropic", model: "mock-model" }] },
  });
  const definition = defineWorkflow({
    id: "wf_anchor_before_frame",
    trigger: { type: "manual" },
    steps: { only: step({ agent: stubAgent, after: [] }) },
  });
  const roundTripped: unknown = JSON.parse(
    JSON.stringify(projectLiveToInert(definition)),
  );
  const projection = WorkflowProjectionDefinition(roundTripped);
  if (projection instanceof type.errors) {
    throw new Error(
      `inert projection failed WorkflowProjectionDefinition validation: ${projection.summary}`,
    );
  }
  const approvedWireHash = await computeWireDefinitionHash(projection);
  return {
    approval: {
      ok: true,
      definitionId: DEFINITION_ID,
      approvedWireHash,
      approvedSurface: createApprovalSet([]),
      projection,
    },
    projection,
    closure: { schemaVersion: "1", topLevel: [], entries: [] },
  };
}

describe.skipIf(!harnessDbEnvAvailable())(
  "prepared source-ref deploy (real DB)",
  () => {
    let h: TestDb;
    let signingKey: KeyPair;
    const tempDirs: string[] = [];

    beforeAll(async () => {
      h = await createTestDb();
      signingKey = await generateKeyPair();
    });

    afterAll(async () => {
      await h.close();
    });

    beforeEach(async () => {
      await h.reset();
      await seedTenants(h.db, [{ id: TENANT_ID }]);
      // The persisted-definition guard and the anchor row's FK both need this.
      await h.db.insert(workflowDefinition).values({
        id: DEFINITION_ID,
        tenantId: TENANT_ID,
        name: "anchor-before-frame",
      });
    });

    afterEach(async () => {
      for (const dir of tempDirs.splice(0)) {
        await fs.promises
          .rm(dir, { recursive: true, force: true })
          .catch(() => {
            // Best-effort test cleanup.
          });
      }
    });

    // A real hub-session lookups over the real DB, with only the inner repo
    // write stubbed: the anchor gate (status + self-anchor + address) runs for
    // real; the pack bytes are never actually applied.
    async function makeLookups() {
      const dataDir = await fs.promises.mkdtemp(
        path.join(os.tmpdir(), "anchor-before-frame-"),
      );
      tempDirs.push(dataDir);
      const agentRepoStore: AgentRepoStore = {
        ...createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir,
          signingKey,
        }),
        prepareWorkflowRunPack: async () => ({
          dispatchEvidence: { consumed: [], accepted: [] },
          commit: async () => ({
            kind: "applied",
            findingsPartial: false,
            newlyTerminalRuns: [],
            approvalWaitChanges: [],
          }),
          discard: () => Promise.resolve(),
        }),
      };
      return createHubSessionLookups({
        db: h.db,
        agentRepoStore,
        historyReceives: createWorkflowHistoryReceiveTracker(),
      });
    }

    async function probePack(
      lookups: ReturnType<typeof createHubSessionLookups>,
    ) {
      return lookups.receiveWorkflowRunPack(
        { kind: "workflow-run", id: WORKFLOW_RUN_REPO_ID },
        new Uint8Array(),
        WORKFLOW_RUN_REF,
        "pack-tip",
        null,
        {
          kind: "allocated",
          agentAddress: DEPLOY_ADDRESS,
          allocationId: ALLOC_ID,
          anchorRunId: ANCHOR_RUN_ID,
          generation: ALLOC_GENERATION,
        },
      );
    }

    async function seedAllocation(): Promise<void> {
      await h.db.insert(sidecarAllocation).values({
        id: ALLOC_ID,
        anchorRunId: ANCHOR_RUN_ID,
        tenantId: TENANT_ID,
        provisionerId: "provisioner-anchor-test",
        provisionerApiVersion: 2,
        provisionerBindingFingerprint: "fp-anchor-test",
        adapterManifestDigest: MANIFEST_DIGEST,
        maxDisconnectedMs: 900_000,
        status: "allocated",
        generation: ALLOC_GENERATION,
        ensureAcceptedGeneration: ALLOC_GENERATION,
      });
    }

    async function readAnchor(): Promise<
      { status: string; publicKey: string | null } | undefined
    > {
      const [row] = await h.db
        .select({
          status: workflowRun.status,
          publicKey: runPrincipalActiveKeySql(
            workflowRun.tenantId,
            workflowRun.id,
          ),
        })
        .from(workflowRun)
        .where(eq(workflowRun.id, ANCHOR_RUN_ID))
        .limit(1);
      return row;
    }

    test("a prepared deploy records and fences a refusal even when the connection drops before recovery", async () => {
      await seedWorkflowRun(h.db, {
        id: ANCHOR_RUN_ID,
        anchorRunId: ANCHOR_RUN_ID,
        tenantId: TENANT_ID,
        definitionId: DEFINITION_ID,
        address: DEPLOY_ADDRESS,
        status: "deployed",
      });
      await seedAllocation();
      const allocations = createSidecarAllocationStore(h.db);
      await allocations.wakeReconciliation(ALLOC_ID, ALLOC_GENERATION);
      const leaseId = "prepared-attempt";
      expect(
        await allocations.claimNextReconcilable({
          leaseId,
          leaseDurationMs: 60_000,
        }),
      ).not.toBeNull();
      const controller = new AbortController();
      const rejection = new DeploymentRejectedError(
        "capacity_full",
        "No active slot",
      );
      const router = createSidecarRouter({
        withExecutableWorkflowRun: async (_target, send) => send(),
        authenticateSidecar: async () => null,
        validateSidecarIdentity: async () => false,
        resolveSidecarBindings: async () => [],
      });
      router.sendAgentDeployToAllocation = async (
        _target,
        _address,
        _config,
        _workflow,
        _signal,
        beforeSend,
      ) => {
        expect(beforeSend).toBeDefined();
        await beforeSend?.();
        expect(
          (await allocations.findById(ALLOC_ID))?.initializationLeaseId,
        ).toBe(leaseId);
        await allocations.markConnectionLost({
          allocationId: ALLOC_ID,
          generation: ALLOC_GENERATION,
          now: new Date(0),
          firstConnectDeadline: new Date(120_000),
        });
        controller.abort(new Error("Sidecar disconnected after refusing"));
        throw rejection;
      };
      const fences: number[] = [];
      const fence = router.fenceAllocation;
      router.fenceAllocation = (id, generation, options) => {
        fences.push(generation);
        fence(id, generation, options);
      };
      const dataDir = await fs.promises.mkdtemp(
        path.join(os.tmpdir(), "prepared-refusal-"),
      );
      tempDirs.push(dataDir);
      const service = createSessionService({
        loadRunCredentials: async () => null,
        db: h.db,
        sidecarRouter: router,
        sidecarAllocationRouter: router,
        agentRepoStore: createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir,
          signingKey,
        }),
      });
      const approved = await makeApproveBundle();
      approved.approval.approvedSurface = createApprovalSet([
        "inference.source:anthropic:mock-model",
      ]);
      await seedInferenceCredentials(h.db, TENANT_ID, SOURCES, CONFIG);
      await expect(
        service.deployPreparedCodeSourcedWorkflow({
          tenantId: TENANT_ID,
          anchorRunId: ANCHOR_RUN_ID,
          deploymentDomain: DEPLOYMENT_DOMAIN,
          agentAddress: DEPLOY_ADDRESS,
          source: { kind: "registry", registry: "npm" },
          approved,
          config: CONFIG,
          allocationTarget: {
            allocationId: ALLOC_ID,
            generation: ALLOC_GENERATION,
          },
          reconciliation: { leaseId, signal: controller.signal },
          credentialCipher: createNoopCredentialCipher(),
        }),
      ).rejects.toBe(rejection);
      expect(await allocations.findById(ALLOC_ID)).toMatchObject({
        status: "releasing",
        generation: ALLOC_GENERATION + 1,
        failureCode: "sidecar_deployment_rejected",
      });
      expect(
        (await allocations.findById(ALLOC_ID))?.initializationLeaseId,
      ).toBeUndefined();
      expect((await readAnchor())?.status).toBe("failed");
      expect(fences).toEqual([ALLOC_GENERATION + 1]);
    });

    test("receiveWorkflowRunPack accepts a deployed anchor that has no key yet", async () => {
      // Pins the gate's key-agnosticism: between prepare and the deploy ack the
      // anchor is a live "deployed" row whose run principal has no key yet, and
      // the gate must accept a pack against it. A future "require a key" change turns
      // this red rather than silently re-breaking deploy bootstrap.
      await seedWorkflowRun(h.db, {
        id: ANCHOR_RUN_ID,
        anchorRunId: ANCHOR_RUN_ID,
        tenantId: TENANT_ID,
        address: DEPLOY_ADDRESS,
        status: "deployed",
      });
      await seedAllocation();
      const lookups = await makeLookups();

      const result = await probePack(lookups);
      expect(result.accepted).toBe(true);
    });
  },
);
