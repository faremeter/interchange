import { afterAll, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";

import { generateKeyPair } from "@intx/crypto";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import type { StepStateSnapshot } from "@intx/types";
import type { ConversationTurn } from "@intx/types/conversation";
import type { InferenceSource } from "@intx/types/inference-config";
import type {
  WorkflowProjectionDefinition,
  WorkflowProjectionWithSources,
} from "@intx/types/sidecar";
import { enumerateInertBodies } from "@intx/workflow-deploy";

import { createAgentRepoStore } from "./agent-repo";
import { buildStepStateSeeds, writeStepStateSeeds } from "./step-state-import";
import {
  WORKFLOW_RUN_MAILBOX_INBOX_DIR,
  WORKFLOW_RUN_REF,
  WORKFLOW_RUN_MAILBOX_INDEX_FILE,
  WORKFLOW_RUN_MAILBOX_PREFIX,
  workflowRunStepSeedPath,
} from "./workflow-run-layout";

const RUN_ID = "run_import";
const UID_VALIDITY = 1_700_000_000_000;
const AGENT = { modelSources: [] };

const loopBody = {
  id: "rounds-body",
  triggers: [],
  stepOrder: ["drafter"],
  steps: { drafter: { kind: "step", agent: AGENT } },
};

const projection: WorkflowProjectionDefinition = {
  id: "wf-import",
  triggers: [],
  stepOrder: [
    "intake",
    "review",
    "notify",
    "fanout",
    "rounds",
    "section",
    "linked",
  ],
  steps: {
    intake: { kind: "step", agent: AGENT },
    review: { kind: "step", agent: AGENT, after: ["intake"] },
    notify: { kind: "action", after: ["review"] },
    fanout: { kind: "map", step: { agent: AGENT } },
    rounds: { kind: "loop", body: loopBody },
    section: {
      kind: "onTrigger",
      body: {
        inline: {
          id: "section-body",
          triggers: [],
          stepOrder: ["reply", "notify", "fan", "rounds"],
          steps: {
            reply: { kind: "step", agent: AGENT },
            notify: { kind: "action", after: ["reply"] },
            fan: { kind: "map", step: { agent: AGENT } },
            rounds: { kind: "loop", body: loopBody },
          },
        },
      },
    },
    linked: { kind: "onTrigger", body: { ref: "wf-linked" } },
  },
};

function source(model: string): InferenceSource {
  return {
    id: `anthropic:${model}`,
    provider: "anthropic",
    baseURL: "https://inference.test",
    credentialId: "credential",
    model,
  };
}

const sources = {
  intake: [source("claude-a")],
  review: [source("claude-b")],
};

// The deploy pins each inline body's steps under the body's ref.
const referencedDefinitions: WorkflowProjectionWithSources[] =
  enumerateInertBodies(projection).map((body) => ({
    definition: body.definition,
    sources: Object.fromEntries(
      body.definition.stepOrder.map((stepId) => [
        stepId,
        [source(stepId === "reply" ? "claude-c" : "claude-placeholder")],
      ]),
    ),
  }));

function snapshot(turns: ConversationTurn[]): StepStateSnapshot {
  return {
    version: 1,
    turns,
    tokenUsage: {
      input: 5,
      output: 7,
      cacheRead: 0,
      cacheWrite: 0,
      thinking: 2,
    },
    connectorState: null,
  };
}

const question: ConversationTurn = {
  role: "user",
  content: [{ type: "text", text: "question" }],
  timestamp: 1,
};

function assistant(model: string, text: string): ConversationTurn {
  return {
    role: "assistant",
    content: [
      { type: "thinking", thinking: `${model} thinks`, signature: "sig" },
      { type: "text", text },
    ],
    model,
    timestamp: 2,
  };
}

function seeds(stepState: Record<string, StepStateSnapshot>) {
  const result = buildStepStateSeeds({
    projection,
    sources,
    referencedDefinitions,
    runId: RUN_ID,
    stepState,
    uidValidity: UID_VALIDITY,
  });
  if (!result.ok) {
    throw new Error(`unexpected refusal: ${result.reason}`);
  }
  return new Map(
    Object.entries(result.files).map(([file, body]): [string, unknown] => [
      file,
      JSON.parse(body),
    ]),
  );
}

describe("buildStepStateSeeds", () => {
  test("files a seed for each imported agent step under the deployment's run", () => {
    const intake = snapshot([question]);
    const review = snapshot([{ ...question, timestamp: 4 }]);

    expect(seeds({ intake, review })).toEqual(
      new Map<string, unknown>([
        [workflowRunStepSeedPath(RUN_ID, "intake"), intake],
        [workflowRunStepSeedPath(RUN_ID, "review"), review],
      ]),
    );
  });

  test("refuses a snapshot whose tool results do not follow their calls", () => {
    const orphanResult: ConversationTurn = {
      role: "user",
      content: [
        {
          type: "tool_result",
          callId: "call-trimmed",
          content: [{ type: "text", text: "found it" }],
        },
      ],
      timestamp: 2,
    };
    const result = buildStepStateSeeds({
      projection,
      sources,
      referencedDefinitions,
      runId: RUN_ID,
      uidValidity: UID_VALIDITY,
      stepState: { intake: snapshot([question, orphanResult]) },
    });

    if (result.ok) throw new Error("expected the import to be refused");
    expect(result.reason).toMatch(
      /^Step state for "intake" is not a conversation its step can continue: .*no preceding tool_call/,
    );
  });

  test("keeps the thinking of the model the step runs on", () => {
    const imported = snapshot([
      question,
      assistant("claude-a", "first answer"),
      { ...question, timestamp: 3 },
      assistant("claude-a", "second answer"),
    ]);

    expect(
      seeds({ intake: imported }).get(
        workflowRunStepSeedPath(RUN_ID, "intake"),
      ),
    ).toEqual(imported);
  });

  test("refuses a snapshot another model produced", () => {
    const result = buildStepStateSeeds({
      projection,
      sources,
      referencedDefinitions,
      runId: RUN_ID,
      uidValidity: UID_VALIDITY,
      stepState: {
        intake: snapshot([
          question,
          assistant("claude-a", "first answer"),
          { ...question, timestamp: 3 },
          assistant("gpt-c", "second answer"),
        ]),
      },
    });

    expect(result).toEqual({
      ok: false,
      reason: `Step state for "intake" was produced by "gpt-c", but the step runs on "claude-a"; the Hub does not convert a conversation between models, so import it into a step that runs on the same model`,
    });
  });

  test("refuses an assistant turn that records no model", () => {
    const { model: _model, ...unrecorded } = assistant("claude-a", "answer");

    const result = buildStepStateSeeds({
      projection,
      sources,
      referencedDefinitions,
      runId: RUN_ID,
      uidValidity: UID_VALIDITY,
      stepState: { intake: snapshot([question, unrecorded]) },
    });

    expect(result).toEqual({
      ok: false,
      reason: `Step state for "intake" has an assistant turn that records no model, but the step runs on "claude-a"; the Hub does not convert a conversation between models, so import it into a step that runs on the same model`,
    });
  });

  test("closes a tool call the snapshot left without a result", () => {
    const call: ConversationTurn = {
      role: "assistant",
      content: [
        {
          type: "tool_call",
          id: "call-1",
          name: "lookup",
          arguments: { query: "status" },
        },
      ],
      model: "claude-a",
      timestamp: 2,
    };

    const seed = seeds({ intake: snapshot([question, call]) }).get(
      workflowRunStepSeedPath(RUN_ID, "intake"),
    );

    expect(seed).toMatchObject({
      turns: [
        question,
        call,
        {
          role: "user",
          content: [{ type: "tool_result", callId: "call-1", isError: true }],
        },
      ],
    });
  });

  test("starts the deployment's mailbox past every imported mailbox UID", () => {
    const files = seeds({
      intake: { ...snapshot([question]), mailboxUidNext: 4 },
      review: { ...snapshot([question]), mailboxUidNext: 9 },
    });

    expect(
      files.get(
        `${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`,
      ),
    ).toEqual({
      version: 1,
      uidValidity: UID_VALIDITY,
      uidNext: 9,
      highestModSeq: 0,
      messages: [],
      expunged: [],
    });
  });

  test("names every step id that is not a top-level agent step", () => {
    const imported = snapshot([question]);

    expect(
      buildStepStateSeeds({
        projection,
        sources,
        referencedDefinitions,
        runId: RUN_ID,
        uidValidity: UID_VALIDITY,
        stepState: {
          intake: imported,
          notify: imported,
          fanout: imported,
          drafter: imported,
          missing: imported,
        },
      }),
    ).toEqual({
      ok: false,
      reason: `Step state names "notify", "fanout", "drafter", "missing", which the workflow has no top-level agent step for`,
    });
  });

  test("refuses a top-level map item's scoped id", () => {
    expect(
      buildStepStateSeeds({
        projection,
        sources,
        referencedDefinitions,
        runId: RUN_ID,
        uidValidity: UID_VALIDITY,
        stepState: { "fanout[0]": snapshot([question]) },
      }),
    ).toEqual({
      ok: false,
      reason: `Step state names "fanout[0]", which the workflow has no top-level agent step for`,
    });
  });

  // Each event of an onTrigger section runs its body at the same place, so
  // an agent step of the body continues one conversation across events.
  test("files an onTrigger body step's seed under the deployment's run at the step's place", () => {
    const reply = snapshot([question, assistant("claude-c", "answer")]);

    const files = seeds({ "section.reply": reply });

    expect(files).toEqual(
      new Map<string, unknown>([
        [workflowRunStepSeedPath(RUN_ID, "section.reply"), reply],
      ]),
    );
    expect([...files.keys()]).toEqual([
      `runs/${RUN_ID}/steps/section.reply/seed.json`,
    ]);
  });

  test("checks an onTrigger body step's snapshot against the model pinned to the body step", () => {
    const result = buildStepStateSeeds({
      projection,
      sources,
      referencedDefinitions,
      runId: RUN_ID,
      uidValidity: UID_VALIDITY,
      // The top-level steps run on claude-a and claude-b; the body step
      // runs on claude-c.
      stepState: {
        "section.reply": snapshot([question, assistant("claude-a", "answer")]),
      },
    });

    expect(result).toEqual({
      ok: false,
      reason: `Step state for "section.reply" was produced by "claude-a", but the step runs on "claude-c"; the Hub does not convert a conversation between models, so import it into a step that runs on the same model`,
    });
  });

  const keyForm = `a key names a top-level agent step, or an agent step in the body of a top-level onTrigger section as "<section>.<step>"`;
  const longKey = `section.${"\u00e9".repeat(100)}`;
  test.each([
    [
      "a loop body step",
      "rounds.drafter",
      `names a top-level step of kind "loop", not an onTrigger section; ${keyForm}`,
    ],
    [
      "a step of a loop in a section's body",
      "section.rounds.drafter",
      `names a step more than one level below the top-level run; ${keyForm}`,
    ],
    [
      "a map item in a section's body",
      "section.fan[0]",
      `names a map item; ${keyForm}`,
    ],
    [
      "a map step in a section's body",
      "section.fan",
      "names no agent step in the body of its onTrigger section",
    ],
    [
      "an action step in a section's body",
      "section.notify",
      "names no agent step in the body of its onTrigger section",
    ],
    [
      "a step a section's body does not have",
      "section.missing",
      "names no agent step in the body of its onTrigger section",
    ],
    [
      "a section that is an agent step",
      "intake.reply",
      `names a top-level step of kind "step", not an onTrigger section; ${keyForm}`,
    ],
    [
      "a section the workflow does not have",
      "missing.reply",
      "names no top-level step of the workflow",
    ],
    [
      "a section whose body is a { ref }",
      "linked.reply",
      "names an onTrigger section whose body is a { ref } to a separately deployed workflow, whose steps the Hub cannot check",
    ],
    [
      "a key whose encoded form is too long for a directory name",
      longKey,
      "encodes to 608 bytes; a step's state directory name is limited to 255 bytes",
    ],
  ])("refuses the key of %s", (_, key, problem) => {
    expect(
      buildStepStateSeeds({
        projection,
        sources,
        referencedDefinitions,
        runId: RUN_ID,
        uidValidity: UID_VALIDITY,
        stepState: { [key]: snapshot([question]) },
      }),
    ).toEqual({
      ok: false,
      reason: `Step state key ${JSON.stringify(key)} ${problem}`,
    });
  });

  test("bounds what a refusal quotes from the request", () => {
    const refuse = (stepState: Record<string, StepStateSnapshot>) => {
      const result = buildStepStateSeeds({
        projection,
        sources,
        referencedDefinitions,
        runId: RUN_ID,
        uidValidity: UID_VALIDITY,
        stepState,
      });
      if (result.ok) throw new Error("expected the import to be refused");
      return result.reason;
    };
    const long = "x".repeat(100_000);

    const unknown = Object.fromEntries(
      Array.from({ length: 12 }, (_, i) => [
        `missing-${String(i)}`,
        snapshot([question]),
      ]),
    );
    expect(refuse(unknown)).toEndWith(
      `"missing-9", and 2 more, which the workflow has no top-level agent step for`,
    );

    const otherModel = refuse({
      intake: snapshot([question, assistant(long, "answer")]),
    });
    expect(otherModel).toContain(`was produced by "${"x".repeat(200)}…"`);
    expect(otherModel.length).toBeLessThan(1000);

    const orphanResult = refuse({
      intake: snapshot([
        question,
        {
          role: "user",
          content: [
            {
              type: "tool_result",
              callId: long,
              content: [{ type: "text", text: "found it" }],
            },
          ],
          timestamp: 2,
        },
      ]),
    });
    expect(orphanResult).toEndWith("…");
    expect(orphanResult.length).toBeLessThan(1000);
  });
});

describe("writeStepStateSeeds", () => {
  const tempDirs: string[] = [];

  afterAll(async () => {
    await Promise.all(
      tempDirs
        .splice(0)
        .map((d) => fs.promises.rm(d, { recursive: true, force: true })),
    );
  });

  test("makes the seeds the root commit of an unborn repository", async () => {
    const dataDir = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "step-state-seeds-"),
    );
    tempDirs.push(dataDir);
    const store = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey: await generateKeyPair(),
    });
    const deploymentAddress = `${RUN_ID}@workflow.test`;
    const repoId = workflowRunRepoIdForAddress(deploymentAddress);
    await store.repoStore.initRepo(repoId);
    const result = buildStepStateSeeds({
      projection,
      sources,
      referencedDefinitions,
      runId: RUN_ID,
      stepState: { intake: snapshot([question]) },
      uidValidity: UID_VALIDITY,
    });
    if (!result.ok) throw new Error(`unexpected refusal: ${result.reason}`);

    await writeStepStateSeeds({
      repoStore: store.repoStore,
      deploymentAddress,
      files: result.files,
    });

    const dir = store.repoStore.getRepoDir(repoId);
    const tip = await git.resolveRef({ fs, dir, ref: WORKFLOW_RUN_REF });
    const { commit } = await git.readCommit({ fs, dir, oid: tip });
    expect(commit.parent).toEqual([]);
    const files = await git.listFiles({ fs, dir, ref: tip });
    expect(files.sort()).toEqual(Object.keys(result.files).sort());
  });
});
