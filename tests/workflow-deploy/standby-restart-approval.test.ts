// A deployment in standby on an approval re-sends that approval after a
// sidecar restart without starting its child, and the decision then starts the
// child, which completes the run. The Hub's correlation lookup records each
// registration instead of writing approval rows, and the decision is the signal
// the approve route sends after claiming the approval.
//
// Harness justification: SPAWN-REAL: real hub, real sidecar subprocess, real
// workflow-process child, mock inference.

import fs from "node:fs";
import path from "node:path";

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { tenant as tenantTable } from "@intx/db/schema";
import { type SidecarEventMap } from "@intx/hub-sessions";
import { signalName } from "@intx/types";
import type { WireGrantRule } from "@intx/types/grant-wire";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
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
import { createApprovalSet, type ApprovalSet } from "@intx/workflow-deploy";
import { formatRunAddress } from "@intx/types/agent-address";

import {
  deployWorkflowSourceForTest,
  fireMailTrigger,
  injectSignal,
  listWorkflowHostChildren,
  readWorkflowRunEvents,
  startDeployFlowEnv,
  terminateSidecarSubprocess,
  waitFor,
  waitForFirstRunId,
  waitForReconnect,
  waitForWorkflowRunComplete,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { waitForConsumedEntries } from "./fifo-mail-helpers";
import { putInStandby, sendMailAndWaitForReceipt } from "./standby-helpers";
import { MAIL_TOOL_NAME } from "./fixtures/mail-tool";
import { singleStepMailToolEntry } from "./fixtures/single-step-mail-tool";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_standby-restart-approval-1";
const TENANT_ID = "tnt_standby_restart_approval";
const CALLER_PRINCIPAL_ID = "prn_standby_restart_approval";
const DEFINITION_ASSET_ID = "ast_standby_restart_approval_wf";
const STEP_ID = "step1";
const CALL_INPUT = { to: "standby-restart", body: "standby-tool-ran.txt" };

const ASK_GRANT: WireGrantRule = {
  id: "grant-tool-ask",
  resource: `tool:${MAIL_TOOL_NAME}`,
  action: "invoke",
  effect: "ask",
  origin: "creator",
  conditions: null,
  expiresAt: null,
  roleId: null,
  principalId: null,
};

type Registration = {
  correlationId: string;
  runId: string;
  approvalSnapshot: ApprovalSnapshot;
};

let env: DeployFlowEnv;
let h: TestDb;
// Resolved by the next approval registration; the test re-arms it before the
// registration it awaits.
let nextRegistration = Promise.withResolvers<Registration>();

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
    name: "standby-restart-approval-wf",
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });

  env = await startDeployFlowEnv({
    db: h.db,
    // The model calls the ask-granted tool until its result is in history,
    // so the run parks on the approval and completes once it is approved.
    inferenceApprovalToolCall: {
      toolName: MAIL_TOOL_NAME,
      input: CALL_INPUT,
      resultPrefix: "done: ",
    },
    registerSignalCorrelation: async ({
      correlationId,
      runId,
      approvalSnapshot,
    }) => {
      nextRegistration.resolve({ correlationId, runId, approvalSnapshot });
    },
  });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

describe.skipIf(!harnessDbEnvAvailable())(
  "sidecar restart of a deployment in standby on an approval",
  () => {
    test("queued mail survives the restart without waking the child, and the approval decision resumes the run", async () => {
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
      const approvals: ApprovalSet = createApprovalSet([
        "inference.source:anthropic:mock-model",
        "director:@intx/agent/default",
        `mail.address:${address}`,
        `mail.send:${DEPLOYMENT_DOMAIN}`,
        `tool:${MAIL_TOOL_NAME}`,
      ]);
      const handle = await deployWorkflowSourceForTest(env, {
        entryModule: singleStepMailToolEntry({
          variant: "ask",
          stepId: STEP_ID,
          systemPrompt: "You are the single-step agent under approval control.",
          address,
          agentId: "agent-standby-restart-approval",
        }),
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: address,
        approvals,
        config,
        sources: { [STEP_ID]: [inferenceSource] },
      });
      await waitFor(
        () => env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );

      await fireMailTrigger(env, address, {
        messageId: "<standby-restart-approval-1@integration.interchange>",
        grants: [ASK_GRANT],
      });
      const runId = await waitForFirstRunId(env, handle.workflowRunRepoId, {
        diagnostics: env.sidecarDiagnostics,
      });
      // The deployment's one run is the only one that registers an approval.
      const parked = await nextRegistration.promise;
      expect(parked.runId).toBe(runId);
      const correlationId = parked.correlationId;
      await waitFor(
        async () =>
          (await readWorkflowRunEvents(env, DEPLOYMENT_ID, runId)).some(
            (e) =>
              e.type === "SignalAwaited" &&
              e.body["signalName"] === signalName(correlationId),
          ),
        { diagnostics: env.sidecarDiagnostics },
      );

      const target = await env.hub.prepareAllocationIdentity(
        DEPLOYMENT_ID,
        address,
        env.identity.primary.sidecarId,
      );
      await putInStandby(env, target);
      expect(listWorkflowHostChildren(env)).toEqual([]);
      const recordFile = path.join(
        env.sidecar.dataDir,
        "workflow-runs",
        handle.workflowRunRepoId.id,
        "deployment.json",
      );
      const standbyMark = async (): Promise<unknown> => {
        const record: unknown = JSON.parse(
          await fs.promises.readFile(recordFile, "utf8"),
        );
        return typeof record === "object" &&
          record !== null &&
          "standby" in record
          ? record.standby
          : undefined;
      };
      expect(await standbyMark()).toEqual({
        parked: [
          expect.objectContaining({
            runId,
            correlationId,
            parkKind: "approval",
          }),
        ],
        deferMail: true,
        tip: expect.any(String),
        definition: expect.objectContaining({ id: "wf_single_step_mail_tool" }),
      });

      const followUp = "<standby-restart-approval-2@integration.interchange>";
      await sendMailAndWaitForReceipt(env, address, {
        messageId: followUp,
        grants: [ASK_GRANT],
      });
      expect(listWorkflowHostChildren(env)).toEqual([]);

      const dataDir = env.sidecar.dataDir;
      await terminateSidecarSubprocess(env.sidecar);
      await waitFor(
        () => !env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      nextRegistration = Promise.withResolvers<Registration>();
      const reports: SidecarEventMap["deployment.standby"][] = [];
      // The restore reports first, so the second report is the wake's.
      const wakeReported = Promise.withResolvers<undefined>();
      const unsubscribe = env.hub.router.events.on(
        "deployment.standby",
        (report) => {
          reports.push(report);
          if (reports.length === 2) wakeReported.resolve(undefined);
        },
      );
      try {
        const restartedSidecar = await env.startSidecar({ dataDir });
        await waitForReconnect(env, address);

        // ---- the restored standby re-sends the approval it waits on ----
        const reRegistered = await nextRegistration.promise;
        const restarted = { ...env, sidecar: restartedSidecar };
        expect(listWorkflowHostChildren(restarted)).toEqual([]);
        expect(reRegistered).toEqual(parked);
        expect(reports).toEqual([{ ...target, inStandby: true }]);
        expect(await standbyMark()).toBeDefined();

        // ---- the approval's decision starts the child, which resumes the run ----
        await injectSignal(
          env,
          DEPLOYMENT_ID,
          runId,
          signalName(correlationId),
          {
            outcome: "approved",
          },
        );
        const terminal = await waitForWorkflowRunComplete(
          env,
          DEPLOYMENT_ID,
          runId,
          { diagnostics: env.sidecarDiagnostics },
        );
        expect(terminal.type).toBe("RunCompleted");
        await wakeReported.promise;
        expect(reports[1]).toEqual({
          ...target,
          inStandby: false,
          reason: "Woken by signal",
        });
        expect(await standbyMark()).toBeUndefined();
        const consumed = await waitForConsumedEntries(
          restarted,
          handle.workflowRunRepoId,
          address,
          [followUp],
          { diagnostics: env.sidecarDiagnostics },
        );
        expect(
          consumed.filter((entry) => entry.messageId === followUp),
        ).toMatchObject([{ rejection: { code: "workflow_run_terminal" } }]);
      } finally {
        unsubscribe();
      }

      const events = await readWorkflowRunEvents(env, DEPLOYMENT_ID, runId);
      const count = (match: (e: (typeof events)[number]) => boolean) =>
        events.filter(match).length;
      expect(count((e) => e.type === "RunStarted")).toBe(1);
      expect(
        count(
          (e) =>
            e.type === "SignalReceived" &&
            e.body["signalName"] === signalName(correlationId),
        ),
      ).toBe(1);
      expect(count((e) => e.type === "RunCompleted")).toBe(1);
    }, 180_000);
  },
);
