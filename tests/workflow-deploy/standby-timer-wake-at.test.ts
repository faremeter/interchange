// A manual wake must not restart a sleep. The sidecar and the Hub must
// record the same original deadline each time the child enters standby.

// Harness justification: SPAWN-REAL: real hub, real sidecar subprocess, real
// workflow-process child, mock inference.

import fs from "node:fs";
import path from "node:path";

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { tenant as tenantTable } from "@intx/db/schema";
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
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { startStandbySweep } from "./standby-helpers";
import { singleStepMailToolEntry } from "./fixtures/single-step-mail-tool";
import { timerFireAt, waitForTimerSet } from "./sleep-restart-helpers";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_standby-timer-wake-at";
const TENANT_ID = "tnt_standby_timer_wake_at";
const CALLER_PRINCIPAL_ID = "prn_standby_timer_wake_at";
const DEFINITION_ASSET_ID = "ast_standby_timer_wake_at_wf";
const NAP_STEP_ID = "nap";
const AGENT_STEP_ID = "step1";
// Far past the test's budget, so the timer cannot fire while it runs.
const NAP_MS = 60 * 60 * 1000;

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
    name: "standby-timer-wake-at-wf",
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });
  env = await startDeployFlowEnv({ db: h.db });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

describe.skipIf(!harnessDbEnvAvailable())(
  "a deployment in standby with a queued timer",
  () => {
    test("keeps the original wake time on the sidecar and Hub across a manual wake", async () => {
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
        entryModule: singleStepMailToolEntry({
          variant: "fs",
          stepId: AGENT_STEP_ID,
          systemPrompt: "You are the standby timer agent.",
          address,
          workflowId: `wf_${DEPLOYMENT_ID}`,
          napMs: NAP_MS,
        }),
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: address,
        approvals: "approve-probed",
        config,
        // The deploy frame needs a source chain for every step, the sleep
        // included.
        sources: {
          [NAP_STEP_ID]: [inferenceSource],
          [AGENT_STEP_ID]: [inferenceSource],
        },
      });
      await waitFor(
        () => env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );

      await fireMailTrigger(env, address, {
        messageId: "<standby-timer-wake-at@integration.interchange>",
      });
      const runId = await waitForFirstRunId(env, handle.workflowRunRepoId, {
        diagnostics: env.sidecarDiagnostics,
      });
      await waitForTimerSet(env, DEPLOYMENT_ID, runId, NAP_STEP_ID);
      const wakeAt = new Date(
        await timerFireAt(env, DEPLOYMENT_ID, runId, NAP_STEP_ID),
      ).toISOString();

      const target = await env.hub.prepareAllocationIdentity(
        DEPLOYMENT_ID,
        address,
        env.identity.primary.sidecarId,
      );
      const { lifecycle, settled } = await startStandbySweep(env, h.db, {
        tenantId: TENANT_ID,
        deploymentId: DEPLOYMENT_ID,
        target,
      });
      const enterStandby = async () => {
        expect(await lifecycle.requestStandby(TENANT_ID, DEPLOYMENT_ID)).toBe(
          "pending",
        );
        expect(await settled()).toMatchObject({ state: "standby", wakeAt });
        expect(listWorkflowHostChildren(env)).toEqual([]);

        const record: unknown = JSON.parse(
          await fs.promises.readFile(
            path.join(
              env.sidecar.dataDir,
              "workflow-runs",
              handle.workflowRunRepoId.id,
              "deployment.json",
            ),
            "utf8",
          ),
        );
        expect(
          typeof record === "object" && record !== null && "standby" in record
            ? record.standby
            : undefined,
        ).toEqual({
          parked: [],
          wakeAt,
          deferMail: true,
          tip: expect.any(String),
          definition: expect.objectContaining({ id: `wf_${DEPLOYMENT_ID}` }),
        });
      };

      await enterStandby();
      expect(await lifecycle.requestWake(TENANT_ID, DEPLOYMENT_ID)).toBe(
        "pending",
      );
      expect(await settled()).toMatchObject({ state: "awake", wakeAt: null });
      expect(listWorkflowHostChildren(env)).toHaveLength(1);
      await enterStandby();

      const events = await readWorkflowRunEvents(env, DEPLOYMENT_ID, runId);
      expect(events.filter((e) => e.type === "TimerSet")).toHaveLength(1);
      expect(events.filter((e) => e.type === "TimerFired")).toEqual([]);
      expect(env.inference.requests).toHaveLength(0);
    });
  },
);
