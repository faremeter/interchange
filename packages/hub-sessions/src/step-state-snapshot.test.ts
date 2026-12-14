import { afterEach, describe, expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import type { StepStateSnapshot } from "@intx/types";
import type { ConnectorThreadState } from "@intx/types/context-store";
import type { ConversationTurn, TokenUsage } from "@intx/types/conversation";
import type { PendingOperation } from "@intx/types/reactor";

import { createAgentRepoStore } from "./agent-repo";
import type { RepoId, RepoStore } from "./repo-store/types";
import { serializeStepStateEntry, stepStateEntryPath } from "./step-state";
import {
  parseStepStateSeed,
  readStepStateSnapshot,
} from "./step-state-snapshot";
import {
  WORKFLOW_RUN_MAILBOX_INBOX_DIR,
  WORKFLOW_RUN_MAILBOX_INDEX_FILE,
  WORKFLOW_RUN_MAILBOX_PREFIX,
  workflowRunStepSeedPath,
  workflowRunStepStatePrefix,
} from "./workflow-run-layout";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const REF = "refs/heads/main";
const RUN_ID = "run_snapshot";
const STEP_ID = "specialist";
const REPO_ID: RepoId = { kind: "workflow-run", id: "snapshot-deployment" };
const USAGE: TokenUsage = {
  input: 3,
  output: 4,
  cacheRead: 0,
  cacheWrite: 0,
  thinking: 0,
};
const THREAD: ConnectorThreadState = {
  threadRoot: "<root@client.test>",
  lastMessageId: "<reply@workflow.test>",
  replyTo: "user@client.test",
  cc: [],
};
const PENDING: PendingOperation = {
  correlationId: "corr-1",
  kind: "approval",
  registeredAt: 0,
  gateId: "gate-1",
  turnId: "turn-1",
  gated: true,
};

const turn = (text: string): ConversationTurn => ({
  role: "user",
  content: [{ type: "text", text }],
  timestamp: 1,
});

const tempDirs: string[] = [];
afterEach(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function createStore(): Promise<RepoStore> {
  const dataDir = await fs.mkdtemp(path.join(os.tmpdir(), "step-snapshot-"));
  tempDirs.push(dataDir);
  return createAgentRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey: await generateKeyPair(),
  }).repoStore;
}

const INVOCATION = { runId: "run_body", stepId: STEP_ID, attempt: 1 };

/** An entry of two turns followed by an entry of one turn. */
function stateFiles(stateDir: string): Record<string, string> {
  return {
    [stepStateEntryPath(stateDir, 0)]: serializeStepStateEntry(
      [turn("first"), turn("second")],
      {
        pendingOperations: [],
        tokenUsage: USAGE,
        connectorState: null,
        parkedReplyTargets: {},
        invocation: INVOCATION,
      },
    ),
    [stepStateEntryPath(stateDir, 1)]: serializeStepStateEntry(
      [turn("third")],
      {
        pendingOperations: [PENDING],
        tokenUsage: USAGE,
        connectorState: THREAD,
        parkedReplyTargets: {},
        invocation: INVOCATION,
      },
    ),
  };
}

async function commit(store: RepoStore, files: Record<string, string>) {
  await store.writeTree({ kind: "hub" }, REPO_ID, REF, {
    files,
    message: "seed step state",
  });
}

function read(store: RepoStore, stepId = STEP_ID) {
  return readStepStateSnapshot({
    repoStore: store,
    repoId: REPO_ID,
    runId: RUN_ID,
    stepId,
  });
}

describe("readStepStateSnapshot", () => {
  test("exports the step's committed conversation without its pending operations", async () => {
    const store = await createStore();
    await commit(
      store,
      stateFiles(workflowRunStepStatePrefix(RUN_ID, STEP_ID)),
    );

    expect(await read(store)).toEqual({
      version: 1,
      turns: [turn("first"), turn("second"), turn("third")],
      tokenUsage: USAGE,
      connectorState: THREAD,
    });
  });

  test("returns null for a step or deployment without committed state", async () => {
    const store = await createStore();
    expect(await read(store)).toBeNull();

    await commit(
      store,
      stateFiles(workflowRunStepStatePrefix(RUN_ID, STEP_ID)),
    );
    expect(await read(store, "other-step")).toBeNull();
  });

  test("exports the seed of a step that has no state of its own yet", async () => {
    const store = await createStore();
    const seed: StepStateSnapshot = {
      version: 1,
      turns: [turn("imported")],
      tokenUsage: USAGE,
      connectorState: THREAD,
    };
    await commit(store, {
      [workflowRunStepSeedPath(RUN_ID, STEP_ID)]: JSON.stringify(seed),
    });

    expect(await read(store)).toEqual(seed);
  });

  test("prefers the step's own state over its seed", async () => {
    const store = await createStore();
    await commit(store, {
      [workflowRunStepSeedPath(RUN_ID, STEP_ID)]: JSON.stringify({
        version: 1,
        turns: [turn("imported")],
        tokenUsage: USAGE,
        connectorState: null,
      }),
      ...stateFiles(workflowRunStepStatePrefix(RUN_ID, STEP_ID)),
    });

    expect((await read(store))?.turns).toEqual([
      turn("first"),
      turn("second"),
      turn("third"),
    ]);
  });

  test("bounds the mailbox UIDs the turns can name by the mailbox's uidNext", async () => {
    const store = await createStore();
    await commit(store, {
      ...stateFiles(workflowRunStepStatePrefix(RUN_ID, STEP_ID)),
      [`${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`]:
        JSON.stringify({
          version: 1,
          uidValidity: 1,
          uidNext: 7,
          highestModSeq: 0,
          messages: [],
          expunged: [],
        }),
    });

    expect((await read(store))?.mailboxUidNext).toBe(7);
  });

  test("exports a mailbox uidNext past the one an import accepts", async () => {
    const store = await createStore();
    await commit(store, {
      ...stateFiles(workflowRunStepStatePrefix(RUN_ID, STEP_ID)),
      [`${WORKFLOW_RUN_MAILBOX_PREFIX}/${WORKFLOW_RUN_MAILBOX_INBOX_DIR}/${WORKFLOW_RUN_MAILBOX_INDEX_FILE}`]:
        JSON.stringify({
          version: 1,
          uidValidity: 1,
          uidNext: 2 ** 31 + 1,
          highestModSeq: 0,
          messages: [],
          expunged: [],
        }),
    });

    expect((await read(store))?.mailboxUidNext).toBe(2 ** 31 + 1);
  });

  test("reads committed state durably before exporting a snapshot", async () => {
    const store = await createStore();
    await commit(
      store,
      stateFiles(workflowRunStepStatePrefix(RUN_ID, STEP_ID)),
    );

    const seenOpts: ({ durable?: boolean } | undefined)[] = [];
    const tracked: Pick<RepoStore, "openCommittedReads"> = {
      openCommittedReads: (principal, repoId, ref, opts) => {
        seenOpts.push(opts);
        return store.openCommittedReads(principal, repoId, ref, opts);
      },
    };

    const snapshot = await readStepStateSnapshot({
      repoStore: tracked,
      repoId: REPO_ID,
      runId: RUN_ID,
      stepId: STEP_ID,
    });
    expect(snapshot).not.toBeNull();
    expect(seenOpts).toEqual([{ durable: true }]);
  });

  test("refuses a seed that is not a valid snapshot", () => {
    expect(() => parseStepStateSeed("not json", "seed.json")).toThrow(
      /seed\.json is not valid JSON/,
    );
    expect(() =>
      parseStepStateSeed(JSON.stringify({ version: 1 }), "seed.json"),
    ).toThrow(/seed\.json is not a valid snapshot/);
  });
});
