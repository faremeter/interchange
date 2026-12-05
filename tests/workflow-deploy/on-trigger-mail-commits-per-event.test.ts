// The commits one mail adds to an onTrigger mail agent's workflow-run repo.
//
// Each commit to the workflow-run repo is a serial git write, and most of
// them are on the path from a mail to its reply, which the latency gate
// bench measures. This test pins the set of commits a steady-state mail
// makes on both of the repo's refs, so a change that adds or removes a
// commit shows here as a change to the set. It pins one order only: the fold
// of an ended body run lands after the section's re-arm. It does not pin the
// order of the other commits: some writes are detached, so their order can
// change from run to run. The deployment is the latency gate's: an
// `onTrigger({ on: mail })` section whose body is one agent step that sets
// `replyByMail: true`, so each mail gets a reply. The reply adds no commit
// of its own: its record on the thread commits with the turn's conversation
// WAL boundary.

import fs from "node:fs";
import path from "node:path";

import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import git from "isomorphic-git";

import type {
  HarnessConfig,
  InferenceSource,
} from "@intx/types/inference-config";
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
  startDeployFlowEnv,
  waitFor,
  type DeployFlowEnv,
} from "../hub-agent/lib/deploy-flow-env";
import { onTriggerBodyEntry } from "./fixtures/on-trigger-body";

const DEPLOYMENT_DOMAIN = "integration.interchange";
const DEPLOYMENT_ID = "run_on-trigger-mail-commits";
const SECTION_ID = "section";
const STEP_ID = "step1";

const TENANT_ID = "tnt_on_trigger_mail_commits";
const CALLER_PRINCIPAL_ID = "prn_on_trigger_mail_commits";
const DEFINITION_ASSET_ID = "ast_on_trigger_mail_commits_wf";

// The run log and step state commit to `main`; the inbox claim checks
// commit to `events`.
const WORKFLOW_RUN_REFS = ["refs/heads/main", "refs/heads/events"] as const;
type WorkflowRunRef = (typeof WORKFLOW_RUN_REFS)[number];
type Subjects = Record<WorkflowRunRef, string[]>;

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
    name: "on-trigger-mail-commits-wf",
    creatorPrincipalId: CALLER_PRINCIPAL_ID,
  });

  env = await startDeployFlowEnv({ inferenceEchoUserMessage: true });
});

afterAll(async () => {
  if (env !== undefined) await env.teardown();
  if (h !== undefined) await h.close();
});

// The subjects of the sidecar's workflow-run repo commits on each ref,
// oldest first. The sidecar roots each workflow-run repo at
// `<dataDir>/workflow-runs/<repoId>`; a ref with no commit yet has no
// subjects.
async function commitSubjects(): Promise<Subjects> {
  const subjects: Subjects = {
    "refs/heads/main": [],
    "refs/heads/events": [],
  };
  const runsDir = path.join(env.sidecar.dataDir, "workflow-runs");
  const repos = fs.existsSync(runsDir) ? fs.readdirSync(runsDir) : [];
  if (repos.length === 0) return subjects;
  if (repos.length !== 1) {
    throw new Error(
      `expected one workflow-run repo, found ${repos.join(", ")}`,
    );
  }
  const [repo] = repos;
  if (repo === undefined) throw new Error("workflow-run repo missing");
  for (const ref of WORKFLOW_RUN_REFS) {
    let commits: Awaited<ReturnType<typeof git.log>>;
    try {
      commits = await git.log({ fs, dir: path.join(runsDir, repo), ref });
    } catch (cause) {
      if (cause instanceof git.Errors.NotFoundError) continue;
      throw cause;
    }
    subjects[ref] = commits
      .map((commit) => commit.commit.message.split("\n")[0] ?? "")
      .reverse();
  }
  return subjects;
}

// True when `mails` mails are consumed and no write of those mails is still
// to come. The supervisor consumes a mail when the child reports the
// section's park, and the child reports it only once the park is durable,
// so the section's last commits are in. After the consume, the dispatch
// loop polls the inbox, and each run that completed has its events
// compacted by a detached write. A change to when compaction runs must
// change this condition too.
function settled(subjects: Subjects, mails: number): boolean {
  const events = subjects["refs/heads/events"];
  const consumes = events.flatMap((subject, index) =>
    subject.startsWith("consume ") ? [index] : [],
  );
  const lastConsume = consumes[mails - 1];
  if (lastConsume === undefined) return false;
  if (!events.slice(lastConsume + 1).some((s) => s.startsWith("dequeue "))) {
    return false;
  }
  const main = subjects["refs/heads/main"];
  return main.every((subject) => {
    const completed = /RunCompleted for run (\S+)$/.exec(subject);
    return (
      completed === null || main.includes(`compact run ${completed[1]} events`)
    );
  });
}

// Replace the ids and the counters that grow from one mail to the next, so
// the subjects of a steady-state mail compare equal to a fixed list. Every
// other count stays, so a change in a batch size or a turn count shows.
function normalize(subject: string): string {
  return subject
    .replace(new RegExp(`${DEPLOYMENT_ID}__${SECTION_ID}__\\d+`, "g"), "<body>")
    .replace(/mail-[0-9a-f]{64}/g, "<message>")
    .replace(/__signal__:\S+\)/g, "<correlation>)")
    .replace(/INBOX \(\d+ message/g, "INBOX (<n> message")
    .replace(/WAL boundary \d+/g, "WAL boundary <n>");
}

describe.skipIf(!harnessDbEnvAvailable())(
  "the commits of one onTrigger mail agent event",
  () => {
    test("sidecar registers with hub", () => {
      expect(env.hub.router.getConnectedSidecars()).toContain(
        env.identity.primary.sidecarId,
      );
    });

    test("the second mail makes the commits of a steady-state mail", async () => {
      const deploymentMailAddress = formatRunAddress(
        DEPLOYMENT_ID,
        DEPLOYMENT_DOMAIN,
      );
      const inferenceSource: InferenceSource = {
        id: "anthropic:mock-model",
        provider: "anthropic",
        baseURL: `http://localhost:${String(env.inference.server.port)}`,
        credentialId: "sk-mock",
        model: "mock-model",
      };
      const config: HarnessConfig = {
        sessionId: env.identity.sessionId,
        agentAddress: deploymentMailAddress,
        sources: [inferenceSource],
        defaultSource: "anthropic:mock-model",
      };
      await deployWorkflowSourceForTest(env, {
        entryModule: onTriggerBodyEntry({
          address: deploymentMailAddress,
          sectionId: SECTION_ID,
          body: {
            variant: "agent",
            stepId: STEP_ID,
            systemPrompt: "You are the commits-per-event agent.",
            agentId: `agent-${DEPLOYMENT_ID}-${STEP_ID}`,
            replyByMail: true,
          },
          workflowId: `wf_${DEPLOYMENT_ID}`,
          bodyWorkflowId: `wf_${DEPLOYMENT_ID}_body`,
        }),
        db: h.db,
        tenantId: TENANT_ID,
        definitionAssetId: DEFINITION_ASSET_ID,
        anchorRunId: DEPLOYMENT_ID,
        deploymentDomain: DEPLOYMENT_DOMAIN,
        agentAddress: deploymentMailAddress,
        approvals: "approve-probed",
        config,
        sources: { [SECTION_ID]: [inferenceSource] },
      });

      // The first mail starts the section, so it is not a steady-state
      // event. The second mail reaches the parked section as a signal, as
      // every later mail does, so the test pins the commits of the second
      // mail.
      const sendMail = async (n: number): Promise<Subjects> => {
        await fireMailTrigger(env, deploymentMailAddress, {
          messageId: `<commits-${String(n)}@integration.interchange>`,
          content: `commits-per-event mail ${String(n)}`,
        });
        let current = await commitSubjects();
        await waitFor(
          async () => {
            current = await commitSubjects();
            return settled(current, n);
          },
          { timeoutMs: 60_000, diagnostics: () => env.sidecarDiagnostics() },
        );
        return current;
      };
      const afterFirst = await sendMail(1);
      const afterSecond = await sendMail(2);
      // The body step of each mail sends its reply inside its turn.
      await waitFor(
        () =>
          env.hub.outboundMail.filter(
            (m) => m.senderAddress === deploymentMailAddress,
          ).length === 2,
        { diagnostics: () => env.sidecarDiagnostics() },
      );
      const steady: Subjects = {
        "refs/heads/main": afterSecond["refs/heads/main"].slice(
          afterFirst["refs/heads/main"].length,
        ),
        "refs/heads/events": afterSecond["refs/heads/events"].slice(
          afterFirst["refs/heads/events"].length,
        ),
      };
      expect(steady["refs/heads/main"].map(normalize).sort()).toEqual(
        [
          "persist mailbox INBOX (<n> message(s))",
          `commit 1 mail part(s) for message <message> of run ${DEPLOYMENT_ID}`,
          "persist mailbox INBOX (<n> message(s))",
          `SignalReceived <message> (<correlation>) for run ${DEPLOYMENT_ID}`,
          `append workflow event ChildSpawned for run ${DEPLOYMENT_ID}`,
          "append 2 workflow events RunStarted..StepStarted for run <body>",
          `append conversation WAL boundary <n> (2 turn(s)) for ${SECTION_ID}.${STEP_ID}`,
          "append workflow event StepCompleted for run <body>",
          "append workflow event RunCompleted for run <body>",
          "compact run <body> events",
          `append 2 workflow events ChildCompleted..SignalAwaited for run ${DEPLOYMENT_ID}`,
        ].sort(),
      );
      // The body run's fold waits for the dispatch to end, so it lands after
      // the section's re-arm and not on the path to it.
      const mainOrder = steady["refs/heads/main"].map(normalize);
      expect(mainOrder.indexOf("compact run <body> events")).toBeGreaterThan(
        mainOrder.indexOf(
          `append 2 workflow events ChildCompleted..SignalAwaited for run ${DEPLOYMENT_ID}`,
        ),
      );
      // The second dequeue is the dispatch loop's poll of the then empty
      // inbox.
      const address = deploymentMailAddress;
      expect(steady["refs/heads/events"].map(normalize).sort()).toEqual(
        [
          `enqueue inbox ${address} <message>`,
          `dequeue ${address}`,
          `consume ${address} <message>`,
          `dequeue ${address}`,
        ].sort(),
      );
    }, 180_000);
  },
);
