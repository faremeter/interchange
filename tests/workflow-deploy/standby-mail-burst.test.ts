// A standby request that races a burst of mail waits for the child to take
// the mail, and then puts the deployment in standby. Each mail is taken once,
// in the order sent.
//
// An onTrigger section whose body is one echo agent step. Each mail is one
// body run, and the mock inference echoes the mail, so the order of the
// inference requests is the order the section took the mail.
//
// Harness justification: SPAWN-REAL. Real hub, real sidecar subprocess, real
// workflow-process child, mock inference.

import { afterAll, beforeAll, describe, expect, test } from "bun:test";

import { tenant as tenantTable } from "@intx/db/schema";
import type { RepoId } from "@intx/hub-sessions";
import type { HarnessConfig } from "@intx/types/inference-config";
import { createApprovalSet } from "@intx/workflow-deploy";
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
  listRunIds,
  readWorkflowRunEvents,
  startDeployFlowEnv,
  waitFor,
  type DeployFlowEnv,
  type InferenceRequest,
} from "../hub-agent/lib/deploy-flow-env";
import { readConsumedEntries } from "./fifo-mail-helpers";
import { putInStandby, sendMailAndWaitForReceipt } from "./standby-helpers";
import { onTriggerBodyEntry } from "./fixtures/on-trigger-body";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_standby-mail-burst";
const TENANT_ID = "tnt_standby_mail_burst";
const CALLER_PRINCIPAL_ID = "prn_standby_mail_burst";
const DEFINITION_ASSET_ID = "ast_standby_mail_burst_wf";
const SECTION_ID = "section";
const BURST = 8;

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
  env = await startDeployFlowEnv({ db: h.db, inferenceEchoUserMessage: true });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

function lastUserText(req: InferenceRequest): string {
  const messages = req.messages ?? [];
  for (let i = messages.length - 1; i >= 0; i -= 1) {
    const message = messages[i];
    if (message === undefined || message.role !== "user") continue;
    const content = message.content;
    if (typeof content === "string") return content;
    if (Array.isArray(content)) {
      return content
        .filter((b) => b.type === "text" && b.text !== undefined)
        .map((b) => b.text ?? "")
        .join("");
    }
  }
  return "";
}

// The mail markers, in the order inference saw them as the newest turn.
function markersSeen(): string[] {
  return env.inference.requests.flatMap(
    (req) => lastUserText(req).match(/burst-m\d+/g) ?? [],
  );
}

function marker(n: number): string {
  return `burst-m${String(n)}`;
}

function messageId(n: number): string {
  return `<${marker(n)}@integration.interchange>`;
}

const range = (count: number): number[] =>
  Array.from({ length: count }, (_, n) => n);

describe.skipIf(!harnessDbEnvAvailable())(
  "a standby request that races a burst of mail",
  () => {
    test("waits for the mail, and each mail is taken once, in order", async () => {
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
      const handle = await deployWorkflowSourceForTest(env, {
        entryModule: onTriggerBodyEntry({
          address,
          sectionId: SECTION_ID,
          body: {
            variant: "agent",
            stepId: "work",
            systemPrompt: "Echo.",
            agentId: "agent-standby-mail-burst",
          },
          workflowId: "wf_standby_mail_burst",
        }),
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: address,
        approvals: createApprovalSet([
          "inference.source:anthropic:mock-model",
          "director:@intx/agent/default",
          `mail.address:${address}`,
          `mail.send:${DEPLOYMENT_DOMAIN}`,
        ]),
        config,
      });
      await waitFor(
        () => env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      const target = await env.hub.prepareAllocationIdentity(
        DEPLOYMENT_ID,
        address,
        env.identity.primary.sidecarId,
      );
      const repoId: RepoId = handle.workflowRunRepoId;
      const waitForBodies = (count: number) =>
        waitFor(
          async () => {
            const ids = await listRunIds(env, repoId);
            const id = ids.find(
              (runId) => !runId.startsWith(`${SECTION_ID}__`),
            );
            if (id === undefined) return false;
            const events = await readWorkflowRunEvents(env, DEPLOYMENT_ID, id);
            return (
              events.filter((e) => e.type === "ChildCompleted").length >= count
            );
          },
          { diagnostics: env.sidecarDiagnostics },
        );

      await sendMailAndWaitForReceipt(env, address, {
        messageId: messageId(0),
        content: `Mail ${marker(0)}.`,
      });
      await waitForBodies(1);

      const standby = putInStandby(env, target, { whileRestarting: true });
      const received = range(BURST).map(async (n) => {
        const id = messageId(n + 1);
        const got = Promise.withResolvers<undefined>();
        const off = env.hub.router.events.on(
          "mail.inbound.acknowledged",
          (ack) => {
            if (ack.agentAddress === address && ack.messageId === id) {
              off();
              got.resolve(undefined);
            }
          },
        );
        return got.promise;
      });
      for (const n of range(BURST)) {
        await fireMailTrigger(env, address, {
          messageId: messageId(n + 1),
          content: `Mail ${marker(n + 1)}.`,
          trackDelivery: true,
        });
      }
      await Promise.all(received);
      await standby;

      await waitForBodies(BURST + 1);
      const ids = range(BURST + 1).map(messageId);
      let consumed: Awaited<ReturnType<typeof readConsumedEntries>> = [];
      await waitFor(
        async () => {
          consumed = await readConsumedEntries(env, repoId, address);
          const seen = new Set(consumed.map((e) => e.messageId));
          return ids.every((id) => seen.has(id));
        },
        { diagnostics: env.sidecarDiagnostics },
      );
      const mine = consumed.filter((e) => ids.includes(e.messageId));
      expect(mine.map((e) => e.messageId).sort()).toEqual([...ids].sort());
      expect(mine.filter((e) => e.rejection !== undefined)).toEqual([]);
      expect(markersSeen()).toEqual(range(BURST + 1).map(marker));
    }, 120_000);
  },
);
