// The sidecar must wake the child on its own and report the wake to the Hub.
// A Hub-requested wake skips that report.

// Harness justification: SPAWN-REAL: real hub, real sidecar subprocess, real
// workflow-process child, mock inference.

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { tenant as tenantTable } from "@intx/db/schema";
import type { SidecarEventMap } from "@intx/hub-sessions";
import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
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

import {
  deployWorkflowSourceForTest,
  fireMailTrigger,
  listWorkflowHostChildren,
  readWorkflowRunEvents,
  startDeployFlowEnv,
  waitFor,
  waitForFirstRunId,
  waitForWorkflowRunComplete,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { waitForTimerSet } from "./sleep-restart-helpers";
import { startStandbySweep } from "./standby-helpers";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_standby-sleep-wake";
const TENANT_ID = "tnt_standby_sleep_wake";
const CALLER_PRINCIPAL_ID = "prn_standby_sleep_wake";
const DEFINITION_ASSET_ID = "ast_standby_sleep_wake_wf";
// Allow the child to enter standby before the real sidecar timer fires.
const SLEEP_MS = 5_000;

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
  await seedAsset(h.db, {
    id: DEFINITION_ASSET_ID,
    tenantId: TENANT_ID,
    kind: "workflow",
    name: "standby-sleep-wake-wf",
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });
  env = await startDeployFlowEnv();
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

function sleepEntry(address: string): string {
  return `
import { defineWorkflow, sleep, step } from "@intx/workflow/definition";
import { defineAgent } from "@intx/agent";

const agent = defineAgent({
  id: "settle-agent",
  systemPrompt: "settle agent",
  tools: [],
  capabilities: [],
  inference: { sources: [{ provider: "anthropic", model: "mock-model" }] },
});

export const workflow = defineWorkflow({
  id: "wf_standby_sleep_wake",
  trigger: { type: "mail", to: ${JSON.stringify(address)} },
  steps: {
    hold: sleep({ duration: ${String(SLEEP_MS)} }),
    settle: step({ agent, after: ["hold"] }),
  },
});
`;
}

describe.skipIf(!harnessDbEnvAvailable())(
  "a deployment in standby on a sleep",
  () => {
    test("runs past the sleep once its due timer wakes the child", async () => {
      const address = formatRunAddress(DEPLOYMENT_ID, DEPLOYMENT_DOMAIN);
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
      const handle = await deployWorkflowSourceForTest(env, {
        entryModule: sleepEntry(address),
        db: h.db,
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: address,
        approvals: "approve-probed",
        config,
        sources: { hold: [inferenceSource], settle: [inferenceSource] },
      });
      await waitFor(
        () => env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      await fireMailTrigger(env, address, {
        messageId: "<standby-sleep-wake@integration.interchange>",
      });
      const runId = await waitForFirstRunId(env, handle.workflowRunRepoId, {
        diagnostics: env.sidecarDiagnostics,
      });
      await waitForTimerSet(env, DEPLOYMENT_ID, runId, "hold");

      const target = env.hub.prepareAllocationIdentity(
        DEPLOYMENT_ID,
        address,
        env.identity.primary.sidecarId,
      );
      const { lifecycle, untilInStandby } = await startStandbySweep(env, h.db, {
        tenantId: TENANT_ID,
        deploymentId: DEPLOYMENT_ID,
        target,
      });
      const reported =
        Promise.withResolvers<SidecarEventMap["deployment.standby"]>();
      const unsubscribe = env.hub.router.events.on(
        "deployment.standby",
        (report) => {
          if (!report.inStandby) reported.resolve(report);
        },
      );
      try {
        expect(await lifecycle.requestStandby(TENANT_ID, DEPLOYMENT_ID)).toBe(
          "pending",
        );
        await untilInStandby();
        expect(listWorkflowHostChildren(env)).toEqual([]);

        const terminal = await waitForWorkflowRunComplete(
          env,
          DEPLOYMENT_ID,
          runId,
          { diagnostics: env.sidecarDiagnostics },
        );
        expect(terminal.type).toBe("RunCompleted");
        expect(await reported.promise).toEqual({
          ...target,
          inStandby: false,
          reason: "Woken by timer",
        });
      } finally {
        unsubscribe();
      }

      const events = await readWorkflowRunEvents(env, DEPLOYMENT_ID, runId);
      expect(events.filter((e) => e.type === "TimerSet")).toHaveLength(1);
      expect(events.filter((e) => e.type === "TimerFired")).toHaveLength(1);
      expect(
        events.some(
          (e) => e.type === "StepCompleted" && e.body["stepId"] === "settle",
        ),
      ).toBe(true);
    }, 120_000);
  },
);
