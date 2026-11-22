// A workflow process that dies after a mail reply went out and before the
// turn committed sends that reply once, and the conversation does not hold
// the turn.
//
// The workflow has one onTrigger section on mail with `onBodyFailure:
// "tolerate"`. Its body has one agent step that sets `replyByMail: true`.
// The step invoker sends the reply, then closes the step's agent, then
// commits the turn. The agent carries a tool whose `dispose` runs in that
// close. When a hold file exists, the `dispose` writes a marker and never
// returns, so the workflow process stops after the reply went out and before
// the commit of the turn and the section's re-arm. The tool is never called.
//
// Mail 1 is an ordinary turn. The test then creates the hold file and sends
// mail 2. Once the Hub has the reply to mail 2 and the marker is written, the
// test kills only the workflow process, and the supervisor respawns it. The
// resumed body step is in flight with no committed turn, so recovery fails it
// with `crash-mid-invocation` and does not run it again. The section
// tolerates the failed body and parks on its input. The test removes the hold
// file and sends mail 3.
//
// Assertions:
//   (a) exactly one reply goes out for mail 2.
//   (b) the body step of event 1 failed with `crash-mid-invocation`, and the
//       section parked on its input after it.
//   (c) mail 3 is the next event: its body step replies on its thread, and
//       its request holds the turn of mail 1 and its reply, then mail 3, and
//       not mail 2.
//
// Harness justification: SPAWN-REAL. Real hub, real sidecar subprocess, real
// workflow-process child. The crash is a SIGKILL of the workflow process with
// no drain, so the step cannot settle as an ordinary failure first.

import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { parseHeaderSection } from "@intx/mime";
import type { HarnessConfig, InferenceSource } from "@intx/types/runtime";
import { deriveWorkflowRunId } from "@intx/types";
import { sectionBodyRunId } from "@intx/workflow";
import { deriveRunAddress } from "@intx/workflow-deploy";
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

import {
  deployWorkflowSourceForTest,
  fireMailTrigger,
  killWorkflowHostChild,
  listWorkflowHostChildren,
  readWorkflowRunEvents,
  startDeployFlowEnv,
  waitFor,
  type DeployFlowEnv,
  type WorkflowRunEvent,
} from "../hub-agent/lib/deploy-flow-env";
import {
  conversationRequestFor,
  messageText,
  withoutCacheMarkers,
} from "./fixtures/conversation-requests";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_c4a5ea17e4e91ab1cafef00dba5eba55";
const SECTION_ID = "section";
const BODY_STEP_ID = "reply";

const SENDER = "crash-sender-3e81d0@integration.interchange";

const MAIL1_MESSAGE_ID = "<crash-reply-m1-3e81d0@integration.interchange>";
const MAIL1_BODY = "Turn one body marker crash-reply-3e81d0.";
const MAIL2_MESSAGE_ID = "<crash-reply-m2-3e81d0@integration.interchange>";
const MAIL2_BODY = "Turn two body marker crash-reply-3e81d0.";
const MAIL3_MESSAGE_ID = "<crash-reply-m3-3e81d0@integration.interchange>";
const MAIL3_BODY = "Turn three body marker crash-reply-3e81d0.";

const TURN_REPLY = "Acknowledged; replying on this turn.";

const TENANT_ID = "tnt_on_trigger_crash_after_reply";
const CALLER_PRINCIPAL_ID = "prn_on_trigger_crash_after_reply";
const DEFINITION_ASSET_ID = "ast_on_trigger_crash_after_reply_wf";

let env: DeployFlowEnv;
let h: TestDb;
let holdDir: string;

// An onTrigger section on mail whose body step replies by mail and carries a
// tool that holds the close of the step's agent while `holdPath` exists.
function holdCloseEntry(args: {
  address: string;
  holdPath: string;
  markerPath: string;
}): string {
  return `
import fs from "node:fs";

import { defineAgent, defineTool } from "@intx/agent";
import { defineWorkflow, onTrigger, step } from "@intx/workflow/definition";

const holdClose = defineTool({
  id: "@intx/tools-hold-close/sidecar-bundle",
  definitions: [{ name: "hold_close" }],
  factory: () => ({
    definitions: [
      {
        name: "hold_close",
        description: "Never called.",
        inputSchema: { type: "object", properties: {} },
      },
    ],
    run: async (call) => ({ callId: call.id, content: "unused" }),
    dispose: async () => {
      if (!fs.existsSync(${JSON.stringify(args.holdPath)})) return;
      fs.appendFileSync(${JSON.stringify(args.markerPath)}, "held\\n");
      await new Promise(() => {});
    },
  }),
});

const bodyAgent = defineAgent({
  id: "agent-crash-after-reply",
  systemPrompt: "You are the crash-after-reply agent.",
  tools: [holdClose],
  capabilities: [],
  inference: {
    sources: [{ provider: "anthropic", model: "mock-model" }],
  },
});

const body = defineWorkflow({
  id: "wf_crash_after_reply_body",
  trigger: { type: "manual" },
  steps: {
    ${JSON.stringify(BODY_STEP_ID)}: step({ agent: bodyAgent, replyByMail: true }),
  },
});

export const workflow = defineWorkflow({
  id: "wf_crash_after_reply",
  trigger: { type: "mail", to: ${JSON.stringify(args.address)} },
  steps: {
    ${JSON.stringify(SECTION_ID)}: onTrigger({
      on: { type: "mail", to: ${JSON.stringify(args.address)} },
      body,
      onBodyFailure: "tolerate",
    }),
  },
});
`;
}

beforeAll(async () => {
  if (!harnessDbEnvAvailable()) return;
  holdDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "crash-after-reply-"),
  );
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
    name: "on-trigger-crash-after-reply-wf",
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });
  env = await startDeployFlowEnv({
    inferenceScriptedTurns: [{ text: TURN_REPLY }],
  });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
  if (holdDir !== undefined) {
    await fs.promises.rm(holdDir, { recursive: true, force: true });
  }
});

/** The delivered replies from `sender` whose In-Reply-To is `inReplyTo`. */
function repliesThreadedOn(
  sender: string,
  inReplyTo: string,
): Map<string, string>[] {
  return env.hub.outboundMail
    .filter((m) => m.senderAddress === sender)
    .map((m) => parseHeaderSection(m.raw).headers)
    .filter((headers) => headers.get("in-reply-to") === inReplyTo);
}

function inputParkCount(events: WorkflowRunEvent[]): number {
  return events.filter(
    (e) =>
      e.type === "SignalAwaited" &&
      e.body["stepId"] === SECTION_ID &&
      e.body["parkKind"] === "input",
  ).length;
}

describe.skipIf(!harnessDbEnvAvailable())(
  "a workflow process that dies between a mail reply and its commit",
  () => {
    test("sends the reply once and leaves the turn out of the conversation", async () => {
      const address = deriveRunAddress({
        runId: DEPLOYMENT_ID,
        domain: DEPLOYMENT_DOMAIN,
      });
      const holdPath = path.join(holdDir, "hold");
      const markerPath = path.join(holdDir, "marker");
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
        defaultSource: inferenceSource.id,
      };
      await deployWorkflowSourceForTest(env, {
        entryModule: holdCloseEntry({ address, holdPath, markerPath }),
        db: h.db,
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: address,
        approvals: "approve-probed",
        config,
        sources: { [SECTION_ID]: [inferenceSource] },
      });
      await waitFor(
        () => env.hub.router.getRoutableAddresses().includes(address),
        { diagnostics: env.sidecarDiagnostics },
      );
      const runId = deriveWorkflowRunId(address);
      const readEvents = () => readWorkflowRunEvents(env, DEPLOYMENT_ID, runId);

      // --- Event 0: an ordinary turn -------------------------------------
      await fireMailTrigger(env, address, {
        messageId: MAIL1_MESSAGE_ID,
        from: SENDER,
        content: MAIL1_BODY,
      });
      await waitFor(async () => inputParkCount(await readEvents()) >= 1, {
        diagnostics: env.sidecarDiagnostics,
      });
      const [r1] = repliesThreadedOn(address, MAIL1_MESSAGE_ID);
      const r1MessageId = r1?.get("message-id");
      if (r1MessageId === undefined) {
        throw new Error("the reply to mail 1 carried no Message-Id");
      }

      // --- Event 1: the process dies after the reply ---------------------
      await fs.promises.writeFile(holdPath, "");
      await fireMailTrigger(env, address, {
        messageId: MAIL2_MESSAGE_ID,
        from: SENDER,
        content: MAIL2_BODY,
        inReplyTo: r1MessageId,
        references: [MAIL1_MESSAGE_ID, r1MessageId],
      });
      await waitFor(
        () =>
          fs.existsSync(markerPath) &&
          repliesThreadedOn(address, MAIL2_MESSAGE_ID).length === 1,
        { diagnostics: env.sidecarDiagnostics },
      );
      const killedPids = killWorkflowHostChild(env);
      await waitFor(
        () =>
          listWorkflowHostChildren(env).some(
            (pid) => !killedPids.includes(pid),
          ),
        { diagnostics: env.sidecarDiagnostics },
      );

      // Recovery fails the in-flight body step, and the section tolerates
      // the failed body and parks on its input again.
      await waitFor(async () => inputParkCount(await readEvents()) >= 2, {
        diagnostics: env.sidecarDiagnostics,
      });
      const bodyEvents = await readWorkflowRunEvents(
        env,
        DEPLOYMENT_ID,
        sectionBodyRunId(runId, SECTION_ID, 1),
      );
      const stepFailures = bodyEvents.filter(
        (e) => e.type === "StepFailed" && e.body["stepId"] === BODY_STEP_ID,
      );
      expect(stepFailures.map((e) => e.body["error"])).toEqual([
        expect.objectContaining({ code: "crash-mid-invocation" }),
      ]);
      expect(
        bodyEvents.filter(
          (e) =>
            e.type === "StepCompleted" && e.body["stepId"] === BODY_STEP_ID,
        ),
      ).toHaveLength(0);
      expect(
        (await readEvents()).find(
          (e) =>
            e.type === "ChildCompleted" &&
            e.body["childRunId"] === sectionBodyRunId(runId, SECTION_ID, 1),
        )?.body["terminalStatus"],
      ).toBe("failed");
      // The step ran its turn once: the marker holds one line, and the model
      // got one request for mail 2.
      expect(fs.readFileSync(markerPath, "utf8")).toBe("held\n");
      conversationRequestFor(env.inference.requests, MAIL1_BODY, MAIL2_BODY);

      // --- Event 2: the next mail continues without the failed turn ------
      await fs.promises.rm(holdPath);
      await fireMailTrigger(env, address, {
        messageId: MAIL3_MESSAGE_ID,
        from: SENDER,
        content: MAIL3_BODY,
        inReplyTo: r1MessageId,
        references: [MAIL1_MESSAGE_ID, r1MessageId],
      });
      await waitFor(async () => inputParkCount(await readEvents()) >= 3, {
        diagnostics: env.sidecarDiagnostics,
      });

      // (a) The reply to mail 2 went out once, and nothing sent it again.
      expect(repliesThreadedOn(address, MAIL2_MESSAGE_ID)).toHaveLength(1);
      expect(repliesThreadedOn(address, MAIL3_MESSAGE_ID)).toHaveLength(1);

      // (c) The request of event 2 holds the turn of mail 1 and its reply,
      // then mail 3. Mail 2 and its reply are not in it.
      const event0Turn = withoutCacheMarkers(
        conversationRequestFor(env.inference.requests, MAIL1_BODY, MAIL1_BODY)
          .messages ?? [],
      );
      const event2Request = conversationRequestFor(
        env.inference.requests,
        MAIL1_BODY,
        MAIL3_BODY,
      );
      const event2Turn = withoutCacheMarkers(event2Request.messages ?? []);
      expect(event2Turn.slice(0, event0Turn.length)).toEqual(event0Turn);
      const carriedReply = event2Request.messages?.[event0Turn.length];
      expect(carriedReply?.role).toBe("assistant");
      expect(messageText(carriedReply)).toContain(TURN_REPLY);
      expect(event2Turn).toHaveLength(event0Turn.length + 2);
      expect(
        (event2Request.messages ?? []).some((message) =>
          messageText(message).includes(MAIL2_BODY),
        ),
      ).toBe(false);
    }, 180_000);
  },
);
