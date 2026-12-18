// A loop that completes beside an onTrigger section parked on its mail input
// reaches the Hub without more mail. The loop's completion and the skip of
// its `escalate` dependent are buffered; nothing else commits for the run
// while the section waits, so the scheduler must flush them itself.
//
// The workflow process is then killed. The next mail must run no loop
// iteration again: recovery reads the completion from the durable log.
//
// Harness justification: SPAWN-REAL. Real hub, real sidecar subprocess, and a
// real workflow-process child, killed and respawned by the supervisor.

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { sectionBodyRunId } from "@intx/workflow";

import type { HarnessConfig } from "@intx/types/inference-config";
import { deriveWorkflowRunId } from "@intx/types";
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

import {
  deployWorkflowSourceForTest,
  fireMailTrigger,
  killWorkflowHostChild,
  listWorkflowHostChildren,
  readWorkflowRunEvents,
  settleWorkflowRunPacks,
  startDeployFlowEnv,
  waitFor,
  type DeployFlowEnv,
  type WorkflowRunEvent,
} from "../hub-agent/lib/deploy-flow-env";
import { loopBesideOnTriggerEntry } from "./fixtures/loop-beside-on-trigger";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_100bc0de100bc0de100bc0de100bc0df";
const TENANT_ID = "tnt_loop_beside_parked_section";
const CALLER_PRINCIPAL_ID = "prn_loop_beside_parked_section";
const DEFINITION_ASSET_ID = "ast_loop_beside_parked_section_wf";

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
    name: DEFINITION_ASSET_ID,
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });
  env = await startDeployFlowEnv({ db: h.db });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

const count = (events: WorkflowRunEvent[], type: string, stepId: string) =>
  events.filter((e) => e.type === type && e.body["stepId"] === stepId).length;

describe.skipIf(!harnessDbEnvAvailable())(
  "loop completion beside a parked onTrigger section",
  () => {
    test("reaches the Hub before the next mail and survives a kill", async () => {
      const address = formatRunAddress(DEPLOYMENT_ID, DEPLOYMENT_DOMAIN);
      const config: HarnessConfig = {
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
      await deployWorkflowSourceForTest(env, {
        entryModule: loopBesideOnTriggerEntry({ address }),
        loops: "./workflow.mjs",
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: address,
        approvals: "approve-probed",
        config,
      });
      await waitFor(
        () => env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      const runId = deriveWorkflowRunId(address);
      const readEvents = () => readWorkflowRunEvents(env, DEPLOYMENT_ID, runId);

      await fireMailTrigger(env, address, {
        messageId: "<loop-beside-section-m1@integration.interchange>",
        content: "one",
      });
      // No more mail arrives until the Hub holds the loop's completion and
      // the escalate skip beside the parked section.
      await waitFor(
        async () => {
          const events = await readEvents();
          return (
            count(events, "SignalAwaited", "section") >= 1 &&
            count(events, "StepCompleted", "rework") === 1 &&
            count(events, "StepCompleted", "escalate") === 1
          );
        },
        { diagnostics: env.sidecarDiagnostics },
      );

      // Kill with no pack push in flight, so the respawn reads a whole log.
      await settleWorkflowRunPacks(env);
      const killed = killWorkflowHostChild(env);
      await waitFor(
        () =>
          listWorkflowHostChildren(env).some((pid) => !killed.includes(pid)),
        { diagnostics: env.sidecarDiagnostics },
      );

      await fireMailTrigger(env, address, {
        messageId: "<loop-beside-section-m2@integration.interchange>",
        content: "two",
      });
      await waitFor(
        async () =>
          (await readEvents()).some(
            (e) =>
              e.type === "ChildCompleted" &&
              e.body["childRunId"] === sectionBodyRunId(runId, "section", 1),
          ),
        { diagnostics: env.sidecarDiagnostics },
      );
      const events = await readEvents();
      expect(count(events, "StepStarted", "rework[0]")).toBe(1);
      expect(count(events, "StepStarted", "rework[1]")).toBe(0);
      expect(count(events, "StepCompleted", "rework")).toBe(1);
      expect(count(events, "StepCompleted", "escalate")).toBe(1);
    }, 200_000);
  },
);
