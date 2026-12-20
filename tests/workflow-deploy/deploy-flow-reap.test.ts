// The fixture reaps a deployment whose run ended once a test deploys another.
//
// A deployment whose anchor run ended has its history closed before the copy
// is undeployed, so the Hub holds the copy's last history and a later history
// close skips it. An onTrigger deployment's anchor stays live between
// triggers, so its reap undeploys the copy without waiting for the anchor and
// leaves no harness wait behind.
//
// Harness justification: SPAWN-REAL. A real hub server, a real sidecar
// subprocess, and real workflow-process children for each deployment.

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { sectionBodyRunId } from "@intx/workflow";

import type { HarnessConfig } from "@intx/types/inference-config";
import { createApprovalSet } from "@intx/workflow-deploy";
import { sidecarAllocation, tenant as tenantTable } from "@intx/db/schema";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedPrincipal,
  tenantSlugFromId,
} from "@intx/test-harness/seed";
import { formatRunAddress } from "@intx/types/agent-address";
import { eq } from "drizzle-orm";

import {
  currentWaitMark,
  deployWorkflowSourceForTest,
  fireMailTrigger,
  listRunIds,
  readWorkflowRunEvents,
  renderOutstandingWaitReport,
  startDeployFlowEnv,
  waitFor,
  waitForFirstRunId,
  waitForWorkflowRunComplete,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { allActionWorkflowEntry } from "./fixtures/all-action-workflow";
import { onTriggerActionBodyEntry } from "./fixtures/on-trigger-action-body";
import { deriveWireRunGrants } from "./nested-tool-invoke-helpers";

const DOMAIN = "integration.interchange";
const TENANT_ID = "tnt_deploy_flow_reap";
const CALLER_PRINCIPAL_ID = "prn_deploy_flow_reap";
const FIRST_ID = "run_deploy-flow-reap-first";
const SECOND_ID = "run_deploy-flow-reap-second";
const ON_TRIGGER_ID = "run_deploy-flow-reap-on-trigger";
const LAST_ID = "run_deploy-flow-reap-last";
const SECTION_ID = "section";

let env: DeployFlowEnv;
let h: TestDb;

beforeAll(async () => {
  if (!harnessDbEnvAvailable()) return;
  h = await createTestDb();
  await h.db.insert(tenantTable).values({
    id: TENANT_ID,
    name: TENANT_ID,
    slug: tenantSlugFromId(TENANT_ID),
    domain: DOMAIN,
    parentId: null,
  });
  await seedPrincipal(h.db, {
    id: CALLER_PRINCIPAL_ID,
    tenantId: TENANT_ID,
    kind: "user",
  });
  for (const id of [FIRST_ID, SECOND_ID, ON_TRIGGER_ID, LAST_ID]) {
    await seedAsset(h.db, {
      id: assetId(id),
      tenantId: TENANT_ID,
      kind: "workflow",
      name: assetId(id),
      creatorPrincipalId: CALLER_PRINCIPAL_ID,
    });
  }
  env = await startDeployFlowEnv({ db: h.db });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

function assetId(deploymentId: string): string {
  return `ast_${deploymentId.slice("run_".length).replaceAll("-", "_")}`;
}

function harnessConfig(address: string): HarnessConfig {
  return {
    sessionId: env.identity.sessionId,
    agentAddress: address,
    sources: [
      {
        id: "anthropic:mock-model",
        provider: "anthropic",
        baseURL: `http://localhost:${String(env.inference.server.port)}`,
        credentialId: "sk-mock",
        model: "mock-model",
      },
    ],
    defaultSource: "anthropic:mock-model",
  };
}

const isRoutable = (address: string): boolean =>
  env.hub.router.getRoutableAddresses().includes(address);

// Deploy an all-action workflow and run it to its end. Its mail-triggered run
// is its anchor, so the deployment's anchor ends with it.
async function deployAndComplete(deploymentId: string): Promise<string> {
  const address = formatRunAddress(deploymentId, DOMAIN);
  const handle = await deployWorkflowSourceForTest(env, {
    entryModule: allActionWorkflowEntry({ address }),
    actions: "./workflow.mjs",
    tenantId: TENANT_ID,
    definitionAssetId: assetId(deploymentId),
    anchorRunId: deploymentId,
    deploymentDomain: DOMAIN,
    agentAddress: address,
    approvals: "approve-probed",
    config: harnessConfig(address),
  });
  await waitFor(() => isRoutable(address), {
    diagnostics: env.sidecarDiagnostics,
  });
  await fireMailTrigger(env, address, {
    messageId: `<${deploymentId}@${DOMAIN}>`,
    content: "go",
  });
  const runId = await waitForFirstRunId(env, handle.workflowRunRepoId, {
    diagnostics: env.sidecarDiagnostics,
  });
  const terminal = await waitForWorkflowRunComplete(env, deploymentId, runId, {
    diagnostics: env.sidecarDiagnostics,
  });
  expect(terminal.type).toBe("RunCompleted");
  return address;
}

async function historyClosed(deploymentId: string): Promise<boolean> {
  const [allocation] = await h.db
    .select({
      generation: sidecarAllocation.generation,
      historyClosedGeneration: sidecarAllocation.historyClosedGeneration,
    })
    .from(sidecarAllocation)
    .where(eq(sidecarAllocation.anchorRunId, deploymentId));
  if (allocation === undefined) {
    throw new Error(`no allocation for ${deploymentId}`);
  }
  return allocation.historyClosedGeneration === allocation.generation;
}

describe.skipIf(!harnessDbEnvAvailable())(
  "the fixture reaps a deployment whose run ended",
  () => {
    test("a deployment whose anchor ended has its history closed before its copy goes", async () => {
      const first = await deployAndComplete(FIRST_ID);
      await deployAndComplete(SECOND_ID);

      await waitFor(() => !isRoutable(first), {
        diagnostics: env.sidecarDiagnostics,
      });
      expect(await historyClosed(FIRST_ID)).toBe(true);

      // The reaped copy is gone, so the close skips it, and the second
      // deployment's close takes one terminal stop.
      await env.assertHistoryReceived();
      expect(await historyClosed(SECOND_ID)).toBe(true);
    }, 240_000);

    test("an onTrigger deployment is reaped without waiting for its live anchor", async () => {
      const address = formatRunAddress(ON_TRIGGER_ID, DOMAIN);
      const handle = await deployWorkflowSourceForTest(env, {
        entryModule: onTriggerActionBodyEntry({
          address,
          workflowId: `wf_${ON_TRIGGER_ID}`,
        }),
        actions: "./workflow.mjs",
        tenantId: TENANT_ID,
        definitionAssetId: assetId(ON_TRIGGER_ID),
        anchorRunId: ON_TRIGGER_ID,
        deploymentDomain: DOMAIN,
        agentAddress: address,
        approvals: createApprovalSet([
          "inference.source:anthropic:mock-model",
          "director:@intx/agent/default",
          `mail.address:${address}`,
          "effect:ship",
        ]),
        config: harnessConfig(address),
      });
      await waitFor(() => isRoutable(address), {
        diagnostics: env.sidecarDiagnostics,
      });
      await fireMailTrigger(env, address, {
        messageId: `<${ON_TRIGGER_ID}@${DOMAIN}>`,
        content: "trigger the action body",
        grants: deriveWireRunGrants(handle.approved.grantSnapshot),
      });

      let containerRunId: string | undefined;
      await waitFor(
        async () => {
          const ids = await listRunIds(env, handle.workflowRunRepoId);
          containerRunId = ids.find((id) => !id.startsWith(`${SECTION_ID}__`));
          return containerRunId !== undefined;
        },
        { diagnostics: env.sidecarDiagnostics },
      );
      if (containerRunId === undefined) throw new Error("no container run");
      const bodyRunId = sectionBodyRunId(containerRunId, SECTION_ID, 0);
      // Reading the ended body run marks the deployment terminal, while its
      // anchor stays live for the next trigger.
      await waitFor(
        async () => {
          const events = await readWorkflowRunEvents(
            env,
            ON_TRIGGER_ID,
            bodyRunId,
          );
          const last = events.at(-1);
          return last !== undefined && last.type === "RunCompleted";
        },
        { diagnostics: env.sidecarDiagnostics },
      );

      const mark = currentWaitMark();
      await deployAndComplete(LAST_ID);
      await waitFor(() => !isRoutable(address), {
        diagnostics: env.sidecarDiagnostics,
      });
      expect(await historyClosed(ON_TRIGGER_ID)).toBe(false);
      expect(renderOutstandingWaitReport(mark)).toBeNull();
    }, 240_000);
  },
);
