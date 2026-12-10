// A run on the sidecar must finish when the Hub rejects the pushes of its
// history: the sidecar holds the history and the Hub copy catches up later.
// A pack the Hub refuses waits for the next `welcome`, and one the Hub could
// not receive is sent again on a timer.

import fs from "node:fs";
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
import git from "isomorphic-git";

import { deriveWorkflowRunId } from "@intx/types";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
import { createApprovalSet, type ApprovalSet } from "@intx/workflow-deploy";
import { tenant as tenantTable } from "@intx/db/schema";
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
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import {
  deployWorkflowSourceForTest,
  dropHubLink,
  fireMailTrigger,
  startDeployFlowEnv,
  waitFor,
  waitForWorkflowRunComplete,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { singleStepAgentEntry } from "./fixtures/single-step-agent";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const STEP_ID = "step1";
const REFUSED_ANCHOR = "run_hrj1a1a1a1a1a1a1a1a1a1a1a1a1a1a1a";
const UNAVAILABLE_ANCHOR = "run_hrj2b2b2b2b2b2b2b2b2b2b2b2b2b2b2b";
const TENANT_ID = "tnt_hub_rejects_run_pushes";
const CALLER_PRINCIPAL_ID = "prn_hub_rejects_run_pushes";
const DEFINITION_ASSET_IDS: Record<string, string> = {
  [REFUSED_ANCHOR]: "ast_hub_rejects_refused_wf",
  [UNAVAILABLE_ANCHOR]: "ast_hub_rejects_unavailable_wf",
};
const RUN_EVENTS_REF = "refs/heads/main";

let env: DeployFlowEnv;
let h: TestDb;

beforeAll(async () => {
  if (!harnessDbEnvAvailable()) return;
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
  });
  for (const [anchorRunId, definitionAssetId] of Object.entries(
    DEFINITION_ASSET_IDS,
  )) {
    await seedAsset(h.db, {
      id: definitionAssetId,
      tenantId: TENANT_ID,
      kind: "workflow",
      name: `hub-rejects-${anchorRunId}`,
      creatorPrincipalId: CALLER_PRINCIPAL_ID,
    });
  }
});

afterAll(async () => {
  if (h !== undefined) await h.close();
});

beforeEach(async () => {
  if (!harnessDbEnvAvailable()) return;
  env = await startDeployFlowEnv({});
});

afterEach(async () => {
  if (env !== undefined) await env.teardown();
});

async function deploy(anchorRunId: string): Promise<string> {
  const address = formatRunAddress(anchorRunId, DEPLOYMENT_DOMAIN);
  const definitionAssetId = DEFINITION_ASSET_IDS[anchorRunId];
  if (definitionAssetId === undefined) {
    throw new Error(`no definition asset for ${anchorRunId}`);
  }
  const inferenceSource: InferenceSource = {
    id: "anthropic:mock-model",
    provider: "anthropic",
    baseURL: `http://localhost:${String(env.inference.server.port)}`,
    credentialId: "sk-mock",
    model: "mock-model",
  };
  const config: HarnessConfig = {
    sessionId: env.identity.sessionId,
    agentAddress: address,
    sources: [inferenceSource],
    defaultSource: "anthropic:mock-model",
  };
  const approvals: ApprovalSet = createApprovalSet([
    "inference.source:anthropic:mock-model",
    "director:@intx/agent/default",
    `mail.address:${address}`,
  ]);
  await deployWorkflowSourceForTest(env, {
    entryModule: singleStepAgentEntry({
      stepId: STEP_ID,
      systemPrompt: "You answer one mail.",
      address,
      agentId: `agent-${anchorRunId}`,
      workflowId: `wf_${anchorRunId}`,
    }),
    db: h.db,
    tenantId: TENANT_ID,
    definitionAssetId,
    anchorRunId,
    deploymentDomain: DEPLOYMENT_DOMAIN,
    agentAddress: address,
    approvals,
    config,
    sources: { [STEP_ID]: [inferenceSource] },
  });
  await waitFor(() => env.hub.deployAcks.has(address), {
    diagnostics: env.sidecarDiagnostics,
  });
  await waitFor(() => env.hub.router.getRoutableAddresses().includes(address), {
    diagnostics: env.sidecarDiagnostics,
  });
  return address;
}

// The run's history as the sidecar holds it, read with raw isomorphic-git so
// the read writes nothing into the live repository.
function sidecarRepoDir(address: string): string {
  return path.join(
    env.sidecar.dataDir,
    "workflow-runs",
    workflowRunRepoIdForAddress(address).id,
  );
}

async function sidecarRunEventsTip(address: string): Promise<string | null> {
  try {
    return await git.resolveRef({
      fs,
      dir: sidecarRepoDir(address),
      ref: RUN_EVENTS_REF,
    });
  } catch (cause) {
    if (cause instanceof git.Errors.NotFoundError) return null;
    throw cause;
  }
}

async function sidecarRunCompleted(address: string): Promise<boolean> {
  const tip = await sidecarRunEventsTip(address);
  if (tip === null) return false;
  const commits = await git.log({ fs, dir: sidecarRepoDir(address), ref: tip });
  return commits.some((commit) =>
    commit.commit.message.includes("RunCompleted"),
  );
}

describe.skipIf(!harnessDbEnvAvailable())(
  "a run while the Hub rejects its pushes",
  () => {
    test("finishes on the sidecar when the Hub refuses every push, and reaches the Hub after the next welcome", async () => {
      const address = await deploy(REFUSED_ANCHOR);
      env.hub.rejectPushes.reason = "corrupt";

      await fireMailTrigger(env, address, {
        messageId: "<hub-rejects-refused@integration.interchange>",
        content: "first",
      });
      // No signal reaches the test when a run ends on a sidecar the Hub
      // refuses, so the wait reads the sidecar's history.
      await waitFor(() => sidecarRunCompleted(address), {
        diagnostics: env.sidecarDiagnostics,
      });

      expect(env.hub.workflowRunPackReceipts.count).toBe(0);
      const rejectedRunEvents = env.hub.rejectPushes.rejected.filter(
        (push) => push.ref === RUN_EVENTS_REF,
      );
      expect(rejectedRunEvents.length).toBeGreaterThan(0);
      // The run's history grew past the first refused push, and the run
      // completed, so the refusal failed none of the run's writes.
      const tip = await sidecarRunEventsTip(address);
      const refused = rejectedRunEvents[0]?.commitSha;
      if (tip === null || refused === undefined) {
        throw new Error("the run's history has no tip or no refused push");
      }
      expect(tip).not.toBe(refused);
      expect(
        await git.isDescendent({
          fs,
          dir: sidecarRepoDir(address),
          oid: tip,
          ancestor: refused,
        }),
      ).toBe(true);

      // The held push waits for the next `welcome`, so only the reconnect
      // can bring the Hub its copy of the run.
      env.hub.rejectPushes.reason = null;
      dropHubLink(env);
      const terminal = await waitForWorkflowRunComplete(
        env,
        REFUSED_ANCHOR,
        deriveWorkflowRunId(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      expect(terminal.type).toBe("RunCompleted");
    });

    test("reaches the Hub on the retry timer, without a reconnect, after the Hub could not receive a push", async () => {
      const address = await deploy(UNAVAILABLE_ANCHOR);
      const links = [...env.hub.liveHandles];
      expect(links).toHaveLength(1);
      env.hub.rejectPushes.reason = "unavailable";

      await fireMailTrigger(env, address, {
        messageId: "<hub-rejects-unavailable@integration.interchange>",
        content: "first",
      });
      // The run finishes while the Hub rejects. Its push waits on the retry
      // timer, so a later write, such as the compaction after the run ends,
      // starts no push: only the timer can bring the Hub its copy.
      await waitFor(() => sidecarRunCompleted(address), {
        diagnostics: env.sidecarDiagnostics,
      });
      expect(
        env.hub.rejectPushes.rejected.some(
          (push) => push.ref === RUN_EVENTS_REF,
        ),
      ).toBe(true);
      env.hub.rejectPushes.reason = null;

      const terminal = await waitForWorkflowRunComplete(
        env,
        UNAVAILABLE_ANCHOR,
        deriveWorkflowRunId(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      expect(terminal.type).toBe("RunCompleted");
      // The same link carried the retry: no reconnect re-drove it.
      expect([...env.hub.liveHandles]).toEqual(links);
    });
  },
);
