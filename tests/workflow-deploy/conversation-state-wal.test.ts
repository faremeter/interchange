// Unit tests for the durable conversation store's entry layout. These
// cover:
//
//   (a) one entry per settle: each entry holds only the turns its settle
//       adds, never the whole conversation, and a turnless settle still adds
//       an entry with its metadata;
//   (b) exact restore: reconstruct the EXACT turn list + metadata from the
//       entries, across a bucket boundary;
//   (c) replace: a settle over a rolled-back conversation deletes the
//       entries and adds one that holds every turn, while the repo's history
//       keeps the deleted entries.
//
// A store settles once, so a test that takes several turns of one
// invocation opens a store for each, as the step invoker does (`reopen`).
// The runtime commits a settle's change with the run event that records the
// turn; these tests commit it on its own (`settleAndCommit`).
//
// The tests drive a REAL `createRepoStore` workflow-run substrate and a
// REAL isogit local store (the production path), so the entry commits and
// the committed-tree reconstruction are all exercised end to end -- not
// mocked.

import { describe, test, expect, beforeEach, afterEach } from "bun:test";
import { emptyCycleRecord } from "@intx/types/cycle-record";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";

import { generateKeyPair } from "@intx/crypto";
import { createSSHSignature } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import type { ConversationTurn, TokenUsage } from "@intx/types/conversation";
import type { PendingOperation } from "@intx/types/reactor";
import type {
  RepoId,
  RepoStore,
  WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions";
import {
  createCommittedStepStateReader,
  createRepoStore,
  reconstructStepState,
  serializeStepStateEntry,
  stepStateEntryPath,
  workflowRunKindHandler,
  WORKFLOW_RUN_GITIGNORE_PATH,
  workflowRunStepSeedPath,
  workflowRunStepStatePrefix,
} from "@intx/hub-sessions";
import { userTurn } from "@intx/inference-testing";
import { createInboundMessage } from "@intx/mime";
import {
  createDurableConversationStore as createStore,
  readStepState,
  type DurableConversationLifetime,
  type DurableConversationStore,
  type DurableConversationStoreOpts,
} from "@intx/workflow-host";
import { commitStepStateDelta } from "@intx/workflow-host/testing";

import {
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";

// The options each store was created with: its change commits to the
// substrate and repo it reads, so a test that wraps the substrate commits
// through the wrapper, and the store of its next turn opens with them.
const storeOpts = new WeakMap<
  DurableConversationStore,
  DurableConversationStoreOpts
>();

async function createDurableConversationStore(
  opts: DurableConversationStoreOpts,
): Promise<DurableConversationStore> {
  const store = await createStore(opts);
  storeOpts.set(store, opts);
  return store;
}

function optsOf(store: DurableConversationStore): DurableConversationStoreOpts {
  const opts = storeOpts.get(store);
  if (opts === undefined) {
    throw new Error("the store was not created through this file's helper");
  }
  return opts;
}

/**
 * Settle the store and commit its change, as the runtime commits it with
 * the event that records the turn.
 */
async function settleAndCommit(store: DurableConversationStore): Promise<void> {
  const opts = optsOf(store);
  await commitStepStateDelta(
    {
      substrate: opts.substrate,
      workflowRunRepoId: opts.workflowRunRepoId,
      workflowRunRef: opts.workflowRunRef,
      principal: opts.principal,
    },
    await store.settle(),
  );
}

/**
 * The store of the next turn of `store`'s invocation, restored over the
 * same local store, as the step invoker opens one for each turn: a store
 * settles once.
 */
async function reopen(
  store: DurableConversationStore,
): Promise<DurableConversationStore> {
  const next = await createDurableConversationStore(optsOf(store));
  await next.restoreFromSubstrate();
  return next;
}

const WORKFLOW_RUN_REF = "refs/heads/main";
const RUN_ID = "run_durability";
const STEP_ID = "step-1";
const STATE_PREFIX = workflowRunStepStatePrefix(RUN_ID, STEP_ID);
const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: "durability-unit",
};

function tokenUsage(input: number): TokenUsage {
  return { input, output: 0, cacheRead: 0, cacheWrite: 0, thinking: 0 };
}

// Mirror of the on-disk entry shape (the entry's turns + metadata).
// Validating at the read boundary keeps the test honest about the layout
// without an unchecked `as`.
const EntryShape = type({
  turns: "unknown[]",
});

interface Harness {
  baseDir: string;
  signingKey: KeyPair;
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  signer: (payload: string) => Promise<string>;
  stateDir: string;
}

async function makeHarness(): Promise<Harness> {
  const baseDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "conversation-state-unit-"),
  );
  const signingKey: KeyPair = await generateKeyPair();
  const workflowRunRepoId: RepoId = {
    kind: "workflow-run",
    id: "durability-unit",
  };
  const substrate = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: baseDir,
    signingKey,
    handlers: { "workflow-run": workflowRunKindHandler },
    authorize: () => ({ allowed: true }),
  });
  await substrate.writeTree(
    { kind: "hub" },
    workflowRunRepoId,
    WORKFLOW_RUN_REF,
    {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    },
  );
  const signer = (payload: string): Promise<string> =>
    Promise.resolve(
      createSSHSignature(payload, signingKey.privateKey, signingKey.publicKey),
    );
  const stateDir = path.join(
    substrate.getRepoDir(workflowRunRepoId),
    STATE_PREFIX,
  );
  return {
    baseDir,
    signingKey,
    substrate,
    workflowRunRepoId,
    signer,
    stateDir,
  };
}

/** The step's committed state, read the way a restore reads it. */
function readCommitted(h: Harness) {
  return readStepState({
    substrate: h.substrate,
    workflowRunRepoId: h.workflowRunRepoId,
    workflowRunRef: WORKFLOW_RUN_REF,
    principal: PRINCIPAL,
    runId: RUN_ID,
    stepId: STEP_ID,
  });
}

/**
 * A second substrate over the harness repo that skips push validation, to
 * commit damage the validated substrate refuses, as a corrupted object store
 * would present it.
 */
function unvalidatedSubstrate(h: Harness): RepoStore {
  return createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: h.baseDir,
    signingKey: h.signingKey,
    handlers: {
      "workflow-run": {
        ...workflowRunKindHandler,
        validatePush: async () => ({ ok: true }),
      },
    },
    authorize: () => ({ allowed: true }),
  });
}

/** The lifetime of attempt `attempt` of step `STEP_ID` in run `runId`. */
function invocation(
  attempt: number,
  runId = RUN_ID,
): DurableConversationLifetime {
  return {
    invocation: { runId, stepId: STEP_ID, attempt },
  };
}

async function makeStore(
  h: Harness,
  localDir: string,
  lifetime: DurableConversationLifetime = invocation(1),
): Promise<DurableConversationStore> {
  return createDurableConversationStore({
    isogit: createIsogitStorage(createNodeStorageRuntime()),
    localStoreDir: localDir,
    signer: h.signer,
    substrate: h.substrate,
    workflowRunRepoId: h.workflowRunRepoId,
    workflowRunRef: WORKFLOW_RUN_REF,
    principal: PRINCIPAL,
    runId: RUN_ID,
    stepId: STEP_ID,
    lifetime,
    mailboxAddress: "agent@example.com",
  });
}

/**
 * Append turns to the store's local isogit store exactly as the step
 * agent's reactor would (writeTurns + writeMetadata + commit), then settle
 * the store and commit its change. Returns the full turn list so callers
 * can assert exact reconstruction.
 */
async function pushAndSettle(
  store: DurableConversationStore,
  priorTurns: ConversationTurn[],
  newTurns: ConversationTurn[],
  meta: { tokenUsageInput: number },
): Promise<ConversationTurn[]> {
  const all = [...priorTurns, ...newTurns];
  await store.storage.writeTurns(all);
  await store.storage.writeMetadata({
    pendingOperations: [],
    tokenUsage: tokenUsage(meta.tokenUsageInput),
  });
  await store.storage.commit({ message: "turn", cycle: emptyCycleRecord() });
  await settleAndCommit(store);
  return all;
}

function entryBucketDir(stateDir: string, bucket: number): string {
  return path.join(stateDir, "entries", String(bucket));
}

/** The numbers of every entry across every bucket, in order. */
function entryNumbers(stateDir: string): number[] {
  const entriesRoot = path.join(stateDir, "entries");
  if (!fs.existsSync(entriesRoot)) return [];
  return fs
    .readdirSync(entriesRoot)
    .flatMap((bucket) => fs.readdirSync(path.join(entriesRoot, bucket)))
    .map((file) => Number.parseInt(file, 10))
    .sort((a, b) => a - b);
}

/** Count every entry blob across every bucket. */
function countEntries(stateDir: string): number {
  const entriesRoot = path.join(stateDir, "entries");
  if (!fs.existsSync(entriesRoot)) return 0;
  let count = 0;
  for (const bucket of fs.readdirSync(entriesRoot)) {
    count += fs
      .readdirSync(path.join(entriesRoot, bucket))
      .filter((f) => f.endsWith(".json")).length;
  }
  return count;
}

/** Read and validate entry `n`, and return its turns. */
function readEntryTurns(stateDir: string, n: number): unknown[] {
  const raw: unknown = JSON.parse(
    fs.readFileSync(
      path.join(
        entryBucketDir(stateDir, Math.floor(n / 128)),
        `${String(n)}.json`,
      ),
      "utf8",
    ),
  );
  const entry = EntryShape(raw);
  if (entry instanceof type.errors) {
    throw new Error(`entry ${String(n)} failed validation: ${entry.summary}`);
  }
  return entry.turns;
}

describe("durable conversation store entries", () => {
  let h: Harness;
  let localDir: string;

  beforeEach(async () => {
    h = await makeHarness();
    localDir = path.join(h.baseDir, "local");
  });

  afterEach(async () => {
    await fs.promises.rm(h.baseDir, { recursive: true, force: true });
  });

  test("each settle's entry holds only its new turns, not the whole conversation", async () => {
    // The anti-regression test for the O(N^2) bug: a whole-blob mirror
    // re-serialized every prior turn on every message. Each settle's entry
    // carries only that settle's new turns (here exactly one), so its size
    // is independent of how many turns precede it.
    let store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();

    const built: ConversationTurn[] = [];
    for (let i = 0; i < 8; i += 1) {
      if (i > 0) store = await reopen(store);
      const turn = userTurn(`m${String(i)}`);
      built.push(turn);
      await store.storage.writeTurns([...built]);
      await store.storage.writeMetadata({
        pendingOperations: [],
        tokenUsage: tokenUsage(i),
      });
      await store.storage.commit({
        message: "turn",
        cycle: emptyCycleRecord(),
      });
      await settleAndCommit(store);

      // The entry just written for settle i carries exactly that settle's
      // one new turn and not any prior turn.
      expect(readEntryTurns(h.stateDir, i)).toEqual([turn]);
    }

    // The serialized size of the latest entry is within a small constant of
    // the first entry's size: it does not grow with the turn count.
    const first = fs.statSync(
      path.join(entryBucketDir(h.stateDir, 0), "0.json"),
    ).size;
    const last = fs.statSync(
      path.join(entryBucketDir(h.stateDir, 0), "7.json"),
    ).size;
    expect(Math.abs(last - first)).toBeLessThan(64);
  });

  test("a turnless settle still durably persists advanced metadata", async () => {
    // The regression the per-turn keying caused: a mirror with NO new turns
    // dropped its metadata, so a respawn restored STALE metadata. The store
    // adds one entry per settle, also for a settle that adds no turn, so
    // each settle records its metadata UNCONDITIONALLY. A step settles only
    // after a turn that settled, with a reply or on a park, and such a turn
    // writes new turns, so no step drives a turnless settle. The test calls
    // the store directly to hold that contract for any caller.
    let store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();

    // Mirror 0: one turn, baseline metadata (tokenUsage.input=10).
    const turns = [userTurn("only")];
    await store.storage.writeTurns(turns);
    await store.storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: tokenUsage(10),
    });
    await store.storage.commit({ message: "turn", cycle: emptyCycleRecord() });
    await settleAndCommit(store);
    store = await reopen(store);

    // Mirror 1: NO new turns, but metadata advances (tokenUsage.input
    // 10->99, pendingOperations 0->1). The turn list is unchanged.
    const pendingOp: PendingOperation = {
      correlationId: "corr-1",
      kind: "approval",
      registeredAt: 0,
      gateId: "gate-1",
      turnId: "turn-1",
      gated: true,
    };
    await store.storage.writeTurns(turns);
    await store.storage.writeMetadata({
      pendingOperations: [pendingOp],
      tokenUsage: tokenUsage(99),
    });
    await store.storage.commit({
      message: "metadata-only",
      cycle: emptyCycleRecord(),
    });
    await settleAndCommit(store);

    // Two entries exist: entry 0 (one turn) and entry 1 (zero turns,
    // advanced metadata).
    expect(countEntries(h.stateDir)).toBe(2);
    expect(readEntryTurns(h.stateDir, 1)).toEqual([]);

    // A fresh store (a respawn) reconstructs the LATEST metadata, not the
    // stale mirror-0 values. This is the assertion that would have caught
    // the dropped-metadata defect.
    const reconstructed = await readCommitted(h);
    if (reconstructed === null) throw new Error("expected a reconstruction");
    expect(reconstructed.turns).toEqual(turns);
    expect(reconstructed.tokenUsage).toEqual(tokenUsage(99));
    expect(reconstructed.pendingOperations).toEqual([pendingOp]);
    expect(entryNumbers(h.stateDir)).toEqual([0, 1]);
  });

  test("a settle after a failed local checkpoint commits nothing until a later checkpoint completes", async () => {
    const store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();
    const first = await pushAndSettle(store, [], [userTurn("one")], {
      tokenUsageInput: 1,
    });
    const pendingOp: PendingOperation = {
      correlationId: "corr-1",
      kind: "approval",
      registeredAt: 0,
      gateId: "gate-1",
      turnId: "turn-1",
      gated: true,
    };
    const metadata = {
      pendingOperations: [pendingOp],
      tokenUsage: tokenUsage(2),
    };
    const second = [...first, userTurn("two")];

    // A directory where the cycle record goes fails the commit, so the
    // checkpoint that carries the pending approval does not complete.
    async function failCheckpoint(
      into: DurableConversationStore,
      dir: string,
    ): Promise<void> {
      const cyclePath = path.join(dir, "cycle.json");
      await into.storage.writeTurns(second);
      await into.storage.writeMetadata(metadata);
      await fs.promises.rm(cyclePath);
      await fs.promises.mkdir(cyclePath);
      await expect(
        into.storage.commit({ message: "turn", cycle: emptyCycleRecord() }),
      ).rejects.toThrow();
      await fs.promises.rmdir(cyclePath);
    }

    // A connector-state save commits the stale metadata again but does not
    // complete the failed checkpoint.
    const failed = await reopen(store);
    await failCheckpoint(failed, localDir);
    await failed.storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: tokenUsage(1),
    });
    await failed.storage.commit({
      message: "connector state",
      cycle: emptyCycleRecord(),
    });
    await expect(settleAndCommit(failed)).rejects.toThrow(
      /failed its last checkpoint/,
    );
    const unchanged = await readCommitted(h);
    expect(unchanged?.turns).toEqual(first);
    expect(unchanged?.pendingOperations).toEqual([]);

    const retryDir = path.join(h.baseDir, "retry");
    const retried = await makeStore(h, retryDir);
    await retried.restoreFromSubstrate();
    await failCheckpoint(retried, retryDir);
    await retried.storage.writeTurns(second);
    await retried.storage.writeMetadata(metadata);
    await retried.storage.commit({
      message: "turn",
      cycle: emptyCycleRecord(),
    });
    await settleAndCommit(retried);
    const mirrored = await readCommitted(h);
    expect(mirrored?.turns).toEqual(second);
    expect(mirrored?.pendingOperations).toEqual([pendingOp]);
  });

  test("a settled store returns its change once and refuses every later operation but its local store", async () => {
    const store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();
    await store.storage.writeTurns([userTurn("only")]);
    await store.storage.commit({ message: "turn", cycle: emptyCycleRecord() });

    await settleAndCommit(store);
    expect((await readCommitted(h))?.turns).toEqual([userTurn("only")]);

    await expect(store.settle()).rejects.toThrow(/settled/);
    await expect(store.restoreFromSubstrate()).rejects.toThrow(/settled/);
    await expect(store.beginTurn({})).rejects.toThrow(/settled/);
    await expect(store.parkTurn("c1")).rejects.toThrow(/settled/);
    await expect(
      store.seedInbound(
        createInboundMessage({
          from: "alice@example.com",
          to: "agent@example.com",
          content: "after the settle",
          messageId: "<late@example.com>",
          interchangeType: "conversation.message",
        }),
      ),
    ).rejects.toThrow(/settled/);
    await expect(
      store.onReplySent(
        { messageId: "<r@example.com>", status: "delivered" },
        [],
      ),
    ).rejects.toThrow(/settled/);
    expect(() => store.turnAnswersMail()).toThrow(/settled/);
    expect(() => store.composeReply()).toThrow(/settled/);
    // The local store stays usable, and holds nothing the store commits.
    expect((await store.storage.load()).turns).toEqual([userTurn("only")]);
  });

  test("a settle before a restore throws", async () => {
    const store = await makeStore(h, localDir);
    await expect(store.settle()).rejects.toThrow(/before it restored/);
  });

  test("restore reconstructs the EXACT turn list and metadata across entry buckets", async () => {
    let store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();

    // One entry per settle, so the last entries land in bucket 1.
    const n = 128 + 2;
    const built: ConversationTurn[] = [];
    for (let i = 0; i < n; i += 1) {
      if (i > 0) store = await reopen(store);
      // Distinct content + model per turn so an off-by-one or reordering in
      // the reconstruction would change the reconstructed list. Assistant
      // turns carry a `model`; user turns omit the optional field entirely
      // (exactOptionalPropertyTypes forbids an explicit `undefined`).
      const turn: ConversationTurn =
        i % 2 === 0
          ? {
              role: "user",
              content: [{ type: "text", text: `turn-${String(i)}` }],
              timestamp: i,
            }
          : {
              role: "assistant",
              content: [{ type: "text", text: `turn-${String(i)}` }],
              model: "stub-model",
              timestamp: i,
            };
      built.push(turn);
      await store.storage.writeTurns([...built]);
      await store.storage.writeMetadata({
        pendingOperations: [],
        tokenUsage: tokenUsage(i),
      });
      await store.storage.commit({
        message: "turn",
        cycle: emptyCycleRecord(),
      });
      await settleAndCommit(store);
    }

    // Sanity: the conversation now spans two buckets, which the restore
    // must stitch in number order.
    expect(countEntries(h.stateDir)).toBe(n);
    expect(fs.readdirSync(entryBucketDir(h.stateDir, 1)).sort()).toEqual([
      "128.json",
      "129.json",
    ]);

    // Reconstruct via the production read path and assert byte-equivalent
    // turns + the latest metadata.
    const reconstructed = await readCommitted(h);
    if (reconstructed === null) throw new Error("expected a reconstruction");
    expect(reconstructed.turns).toEqual(built);
    expect(reconstructed.tokenUsage).toEqual(tokenUsage(n - 1));
    expect(reconstructed.connectorState).toBeNull();
    expect(reconstructed.pendingOperations).toEqual([]);

    // A fresh store (modelling a respawn with an empty local FS) restores
    // the same conversation into its previously-empty local store -- the
    // cross-respawn continuity guarantee, through the entries.
    const freshLocalDir = path.join(h.baseDir, "respawn-local");
    const fresh = await makeStore(h, freshLocalDir);
    const found = await fresh.restoreFromSubstrate();
    expect(found).toBe(true);
    const loaded = await fresh.storage.load();
    expect(loaded.turns).toEqual(built);
    expect(loaded.tokenUsage).toEqual(tokenUsage(n - 1));
  });

  test("a restore with no prior durable state returns false (genuine first run)", async () => {
    const store = await makeStore(h, localDir);
    expect(await store.restoreFromSubstrate()).toBe(false);
    const loaded = await store.storage.load();
    expect(loaded.turns).toEqual([]);
  });

  test("a corrupt entry throws on reconstruction (no silent fresh start)", async () => {
    const store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();
    await pushAndSettle(store, [], [userTurn("only")], { tokenUsageInput: 1 });

    await unvalidatedSubstrate(h).writeTree(
      PRINCIPAL,
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
      {
        files: { [stepStateEntryPath(STATE_PREFIX, 0)]: "{ not json" },
        message: "corrupt entry 0",
      },
    );
    await expect(readCommitted(h)).rejects.toThrow(/not valid JSON/);
    await expect(
      makeStore(h, path.join(h.baseDir, "respawned")).then((respawned) =>
        respawned.restoreFromSubstrate(),
      ),
    ).rejects.toThrow(/not valid JSON/);
  });

  test("a restore reads the committed state, not a working tree a crashed write left behind", async () => {
    const store = await makeStore(h, localDir);
    await store.restoreFromSubstrate();
    const first = await pushAndSettle(store, [], [userTurn("one")], {
      tokenUsageInput: 1,
    });
    const committed = await pushAndSettle(
      await reopen(store),
      first,
      [userTurn("two")],
      {
        tokenUsageInput: 2,
      },
    );

    // A crashed write can leave the working tree missing entries, and a
    // commit that fails leaves an entry no commit holds.
    const bucket = entryBucketDir(h.stateDir, 0);
    fs.rmSync(bucket, { recursive: true });
    fs.mkdirSync(bucket);
    fs.writeFileSync(
      path.join(bucket, "2.json"),
      serializeStepStateEntry([userTurn("never committed")], {
        pendingOperations: [],
        tokenUsage: tokenUsage(9),
        connectorState: null,
        parkedReplyTargets: {},
        invocation: invocation(1).invocation,
      }),
    );

    const respawned = await makeStore(h, path.join(h.baseDir, "respawned"));
    expect(await respawned.restoreFromSubstrate()).toBe(true);
    const loaded = await respawned.storage.load();
    expect(loaded.turns).toEqual(committed);
    expect(loaded.tokenUsage).toEqual(tokenUsage(2));

    await pushAndSettle(respawned, committed, [userTurn("three")], {
      tokenUsageInput: 3,
    });
    const after = await readCommitted(h);
    expect(after?.turns).toEqual([...committed, userTurn("three")]);
  });
});

describe("durable conversation store restore over the attempt's local store", () => {
  let h: Harness;
  let localDir: string;
  const attemptOne = invocation(1);

  beforeEach(async () => {
    h = await makeHarness();
    localDir = path.join(h.baseDir, "attempt-1");
  });

  afterEach(async () => {
    await fs.promises.rm(h.baseDir, { recursive: true, force: true });
  });

  test("a restore after a crash that beat the settle restores the committed state, not the uncommitted turn", async () => {
    const first = await makeStore(h, localDir, attemptOne);
    await first.restoreFromSubstrate();
    const committedTurns = await pushAndSettle(first, [], [userTurn("first")], {
      tokenUsageInput: 1,
    });

    // The next invocation's reactor commits its turn locally, then the host
    // dies before the settle commits.
    const crashed = await makeStore(h, localDir, attemptOne);
    await crashed.restoreFromSubstrate();
    await crashed.storage.writeTurns([...committedTurns, userTurn("second")]);
    await crashed.storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: tokenUsage(2),
    });
    await crashed.storage.commit({
      message: "turn",
      cycle: emptyCycleRecord(),
    });

    const resumed = await makeStore(h, localDir, attemptOne);
    expect(await resumed.restoreFromSubstrate()).toBe(true);
    const loaded = await resumed.storage.load();
    expect(loaded.turns).toEqual(committedTurns);
    expect(loaded.tokenUsage).toEqual(tokenUsage(1));

    await pushAndSettle(resumed, loaded.turns, [userTurn("third")], {
      tokenUsageInput: 3,
    });
    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual([...committedTurns, userTurn("third")]);
    expect(committed?.invocation?.attempt).toBe(1);
    // The entry carries only the new turn on top of the committed one.
    expect(readEntryTurns(h.stateDir, 1)).toEqual([userTurn("third")]);
  });

  test("a restore whose read of the state ref fails throws instead of starting over", async () => {
    const first = await makeStore(h, localDir, attemptOne);
    await first.restoreFromSubstrate();
    const once = await pushAndSettle(first, [], [userTurn("one")], {
      tokenUsageInput: 1,
    });
    const committedTurns = await pushAndSettle(
      await reopen(first),
      once,
      [userTurn("two")],
      { tokenUsageInput: 2 },
    );

    // An emptied ref file reads as a missing ref to isomorphic-git. Taken as
    // "no state", the restore would start the step with no conversation and
    // the next commit would add entry 0 over the committed history.
    const refFile = path.join(
      h.substrate.getRepoDir(h.workflowRunRepoId),
      ".git",
      ...WORKFLOW_RUN_REF.split("/"),
    );
    const sha = await fs.promises.readFile(refFile, "utf8");
    await fs.promises.writeFile(refFile, "");
    const blind = await makeStore(
      h,
      path.join(h.baseDir, "other-host"),
      attemptOne,
    );
    await expect(blind.restoreFromSubstrate()).rejects.toThrow(
      /exists but could not be read/,
    );

    await fs.promises.writeFile(refFile, sha);
    expect((await readCommitted(h))?.turns).toEqual(committedTurns);
  });

  test("a seeded attempt whose first turn crashed before its settle starts again from the seed", async () => {
    const seedTurns = [userTurn("imported question")];
    await h.substrate.writeTree(
      { kind: "hub" },
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
      {
        files: {
          [workflowRunStepSeedPath(RUN_ID, STEP_ID)]: JSON.stringify({
            version: 1,
            turns: seedTurns,
            tokenUsage: tokenUsage(11),
            connectorState: null,
          }),
        },
        message: "write the step's seed",
      },
    );
    const parked: PendingOperation = {
      correlationId: "corr-seeded",
      kind: "approval",
      registeredAt: 0,
      gateId: "gate-corr-seeded",
      turnId: "turn-corr-seeded",
      gated: true,
    };
    const crashed = await makeStore(h, localDir, attemptOne);
    await crashed.restoreFromSubstrate();
    await crashed.storage.writeTurns([...seedTurns, userTurn("asked")]);
    await crashed.storage.writeMetadata({
      pendingOperations: [parked],
      tokenUsage: tokenUsage(12),
    });
    await crashed.storage.commit({
      message: "suspend",
      cycle: emptyCycleRecord(),
    });
    expect(await readCommitted(h)).toBeNull();

    const resumed = await makeStore(h, localDir, attemptOne);
    await resumed.restoreFromSubstrate();
    const loaded = await resumed.storage.load();
    expect(loaded.turns).toEqual(seedTurns);
    expect(loaded.pendingOperations).toEqual([]);
  });
});

describe("durable conversation store with a seed", () => {
  let h: Harness;
  const seed = {
    version: 1 as const,
    turns: [
      userTurn("imported question"),
      {
        role: "assistant" as const,
        content: [{ type: "text" as const, text: "imported answer" }],
        model: "stub-model",
        timestamp: 1,
      },
    ],
    tokenUsage: tokenUsage(11),
    connectorState: null,
  };
  const seedPath = workflowRunStepSeedPath(RUN_ID, STEP_ID);

  beforeEach(async () => {
    h = await makeHarness();
    await h.substrate.writeTree(
      { kind: "hub" },
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
      {
        files: { [seedPath]: JSON.stringify(seed) },
        message: "write the step's seed",
      },
    );
  });

  afterEach(async () => {
    await fs.promises.rm(h.baseDir, { recursive: true, force: true });
  });

  test("a step with no state of its own starts from its seed and commits it with its first turn", async () => {
    const store = await makeStore(h, path.join(h.baseDir, "local"));
    expect(await store.restoreFromSubstrate()).toBe(true);
    const loaded = await store.storage.load();
    expect(loaded.turns).toEqual(seed.turns);
    expect(loaded.tokenUsage).toEqual(seed.tokenUsage);
    expect(loaded.connectorState).toEqual(seed.connectorState);
    expect(loaded.pendingOperations).toEqual([]);

    await pushAndSettle(store, loaded.turns, [userTurn("next")], {
      tokenUsageInput: 12,
    });
    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual([...seed.turns, userTurn("next")]);
    expect(committed?.connectorState).toEqual(seed.connectorState);

    // The seeded turns land in the first entry with the first turn.
    expect(entryNumbers(h.stateDir)).toEqual([0]);
    expect(readEntryTurns(h.stateDir, 0)).toEqual([
      ...seed.turns,
      userTurn("next"),
    ]);
  });

  test("a seeded first change whose commit fails commits nothing", async () => {
    const substrate = new Proxy(h.substrate, {
      get(target, prop, receiver): unknown {
        if (prop === "writeTreeDelta") {
          const write: RepoStore["writeTreeDelta"] = () =>
            Promise.reject(new Error("write refused"));
          return write;
        }
        return Reflect.get(target, prop, receiver);
      },
    });
    const store = await createDurableConversationStore({
      isogit: createIsogitStorage(createNodeStorageRuntime()),
      localStoreDir: path.join(h.baseDir, "local"),
      signer: h.signer,
      substrate,
      workflowRunRepoId: h.workflowRunRepoId,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: RUN_ID,
      stepId: STEP_ID,
      lifetime: invocation(1),
      mailboxAddress: "agent@example.com",
    });
    await store.restoreFromSubstrate();

    await store.storage.writeTurns([...seed.turns, userTurn("one")]);
    await store.storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: tokenUsage(12),
    });
    await store.storage.commit({ message: "turn", cycle: emptyCycleRecord() });
    await expect(settleAndCommit(store)).rejects.toThrow(/write refused/);
    expect(await readCommitted(h)).toBeNull();

    // The next invocation starts from the seed again.
    const next = await makeStore(h, path.join(h.baseDir, "next"));
    await next.restoreFromSubstrate();
    expect((await next.storage.load()).turns).toEqual(seed.turns);
  });

  test("a step's own state wins over its seed", async () => {
    const first = await makeStore(h, path.join(h.baseDir, "first"));
    await first.restoreFromSubstrate();
    await pushAndSettle(first, seed.turns, [userTurn("own turn")], {
      tokenUsageInput: 12,
    });

    const respawned = await makeStore(h, path.join(h.baseDir, "respawned"));
    expect(await respawned.restoreFromSubstrate()).toBe(true);
    const loaded = await respawned.storage.load();
    expect(loaded.turns).toEqual([...seed.turns, userTurn("own turn")]);
    expect(loaded.tokenUsage).toEqual(tokenUsage(12));
  });

  test("a retried attempt continues the earlier attempt's committed turns, not the seed", async () => {
    const attemptOne = await makeStore(
      h,
      path.join(h.baseDir, "attempt-1"),
      invocation(1),
    );
    await attemptOne.restoreFromSubstrate();
    await pushAndSettle(attemptOne, seed.turns, [userTurn("attempt one")], {
      tokenUsageInput: 12,
    });

    const attemptTwo = await makeStore(
      h,
      path.join(h.baseDir, "attempt-2"),
      invocation(2),
    );
    expect(await attemptTwo.restoreFromSubstrate()).toBe(true);
    const loaded = await attemptTwo.storage.load();
    expect(loaded.turns).toEqual([...seed.turns, userTurn("attempt one")]);

    await pushAndSettle(attemptTwo, loaded.turns, [userTurn("attempt two")], {
      tokenUsageInput: 13,
    });
    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual([
      ...seed.turns,
      userTurn("attempt one"),
      userTurn("attempt two"),
    ]);
    expect(committed?.invocation?.attempt).toBe(2);
  });

  test("another run's invocation of the same key continues the committed turns, not the seed", async () => {
    const first = await makeStore(
      h,
      path.join(h.baseDir, "first-run"),
      invocation(1, "run-body-1"),
    );
    await first.restoreFromSubstrate();
    await pushAndSettle(first, seed.turns, [userTurn("first run")], {
      tokenUsageInput: 12,
    });

    const second = await makeStore(
      h,
      path.join(h.baseDir, "second-run"),
      invocation(1, "run-body-2"),
    );
    expect(await second.restoreFromSubstrate()).toBe(true);
    const loaded = await second.storage.load();
    expect(loaded.turns).toEqual([...seed.turns, userTurn("first run")]);

    await pushAndSettle(second, loaded.turns, [userTurn("second run")], {
      tokenUsageInput: 13,
    });
    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual([
      ...seed.turns,
      userTurn("first run"),
      userTurn("second run"),
    ]);
    // A plain continue adds an entry to the committed entries.
    expect(entryNumbers(h.stateDir)).toEqual([0, 1]);
    expect(readEntryTurns(h.stateDir, 1)).toEqual([userTurn("second run")]);
    expect(committed?.invocation).toEqual({
      runId: "run-body-2",
      stepId: STEP_ID,
      attempt: 1,
    });
  });

  test("a restore reads the committed seed, not the working tree's copy", async () => {
    await fs.promises.writeFile(
      path.join(h.substrate.getRepoDir(h.workflowRunRepoId), seedPath),
      "not json",
    );
    const store = await makeStore(h, path.join(h.baseDir, "local"));
    expect(await store.restoreFromSubstrate()).toBe(true);
    expect((await store.storage.load()).turns).toEqual(seed.turns);
  });

  test("a damaged seed fails the restore instead of starting the step without it", async () => {
    await unvalidatedSubstrate(h).writeTree(
      { kind: "hub" },
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
      { files: { [seedPath]: "not json" }, message: "damage the seed" },
    );
    const store = await makeStore(h, path.join(h.baseDir, "local"));
    await expect(store.restoreFromSubstrate()).rejects.toThrow(
      /is not valid JSON/,
    );
  });
});

describe("durable conversation store across invocations of one key", () => {
  let h: Harness;

  beforeEach(async () => {
    h = await makeHarness();
  });

  afterEach(async () => {
    await fs.promises.rm(h.baseDir, { recursive: true, force: true });
  });

  /** A pending approval gate, which carries the call the approval re-runs. */
  function gate(correlationId: string): PendingOperation {
    return {
      correlationId,
      kind: "approval",
      registeredAt: 0,
      gateId: `gate-${correlationId}`,
      turnId: `turn-${correlationId}`,
      gated: true,
      suspendedCall: {
        id: `call-${correlationId}`,
        name: "charge",
        arguments: {},
      },
    };
  }

  function toolCall(correlationId: string): ConversationTurn {
    return {
      role: "assistant",
      content: [
        {
          type: "tool_call",
          id: `call-${correlationId}`,
          name: "charge",
          arguments: {},
        },
      ],
      model: "stub-model",
      timestamp: 0,
    };
  }

  function toolResult(correlationId: string): ConversationTurn {
    return {
      role: "user",
      content: [
        {
          type: "tool_result",
          callId: `call-${correlationId}`,
          content: [{ type: "text", text: "charged" }],
        },
      ],
      timestamp: 0,
    };
  }

  function mail(messageId: string) {
    return createInboundMessage({
      from: "alice@example.com",
      to: "agent@example.com",
      content: "please charge the card",
      messageId,
      interchangeType: "conversation.message",
    });
  }

  /**
   * One turn of an invocation the way the step invoker drives it: restore,
   * begin the turn, seed its mail, record its turns and pending operations
   * locally, park on `parkOn`, and settle. A resume passes the gate it
   * resumes and no mail.
   */
  async function runTurn(
    lifetime: DurableConversationLifetime,
    turn: {
      localDir: string;
      resume?: string;
      mail?: string;
      turns: (prior: ConversationTurn[]) => ConversationTurn[];
      pendingOperations: PendingOperation[];
      parkOn?: string;
      outcome?: "committed" | "crashed";
    },
  ): Promise<DurableConversationStore> {
    const store = await makeStore(h, turn.localDir, lifetime);
    await store.restoreFromSubstrate();
    await store.beginTurn(
      turn.resume !== undefined ? { resume: turn.resume } : {},
    );
    if (turn.mail !== undefined) await store.seedInbound(mail(turn.mail));
    const prior = (await store.storage.load()).turns;
    await store.storage.writeTurns(turn.turns(prior));
    await store.storage.writeMetadata({
      pendingOperations: turn.pendingOperations,
      tokenUsage: tokenUsage(prior.length + 1),
    });
    await store.storage.commit({ message: "turn", cycle: emptyCycleRecord() });
    if (turn.parkOn !== undefined) await store.parkTurn(turn.parkOn);
    if (turn.outcome !== "crashed") await settleAndCommit(store);
    return store;
  }

  function local(name: string): string {
    return path.join(h.baseDir, name);
  }

  test("a park records where its turn started, and a resume that parks again keeps it", async () => {
    const own = invocation(1, "run-body-1");
    await runTurn(own, {
      localDir: local("a"),
      turns: () => [userTurn("earlier")],
      pendingOperations: [],
    });
    await runTurn(own, {
      localDir: local("a"),
      mail: "<m1@example.com>",
      turns: (prior) => [...prior, userTurn("charge it"), toolCall("c1")],
      pendingOperations: [gate("c1")],
      parkOn: "c1",
    });
    expect((await readCommitted(h))?.parkedTurnStart).toBe(1);

    // The resume answers the first gate and parks on a second one.
    await runTurn(own, {
      localDir: local("a"),
      resume: "c1",
      turns: (prior) => [...prior, toolResult("c1"), toolCall("c2")],
      pendingOperations: [gate("c2")],
      parkOn: "c2",
    });
    const committed = await readCommitted(h);
    expect(committed?.turns).toHaveLength(5);
    expect(committed?.parkedTurnStart).toBe(1);

    // A turn that settles without a gate records none.
    await runTurn(own, {
      localDir: local("a"),
      resume: "c2",
      turns: (prior) => [...prior, toolResult("c2")],
      pendingOperations: [],
    });
    expect((await readCommitted(h))?.parkedTurnStart).toBeUndefined();
  });

  test("another invocation rolls back a turn left parked to the start of that turn", async () => {
    const first = invocation(1, "run-body-1");
    await runTurn(first, {
      localDir: local("first"),
      turns: () => [userTurn("earlier")],
      pendingOperations: [],
    });
    await runTurn(first, {
      localDir: local("first"),
      mail: "<m1@example.com>",
      turns: (prior) => [...prior, userTurn("charge it"), toolCall("c1")],
      pendingOperations: [gate("c1")],
      parkOn: "c1",
    });
    await runTurn(first, {
      localDir: local("first"),
      resume: "c1",
      turns: (prior) => [...prior, toolResult("c1"), toolCall("c2")],
      pendingOperations: [gate("c2")],
      parkOn: "c2",
    });
    const parked = await readCommitted(h);
    if (parked === null) throw new Error("expected committed step state");
    expect(Object.keys(parked.parkedReplyTargets)).toEqual(["c2"]);
    expect(parked.connectorState).not.toBeNull();

    const next = await makeStore(h, local("next"), invocation(1, "run-body-2"));
    expect(await next.restoreFromSubstrate()).toBe(true);
    const loaded = await next.storage.load();
    expect(loaded.turns).toEqual([userTurn("earlier")]);
    expect(loaded.pendingOperations).toEqual([]);
    expect(loaded.connectorState).toEqual(parked.connectorState);
    expect(loaded.tokenUsage).toEqual(parked.tokenUsage);

    await pushAndSettle(next, loaded.turns, [userTurn("next event")], {
      tokenUsageInput: 9,
    });
    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual([
      userTurn("earlier"),
      userTurn("next event"),
    ]);
    expect(committed?.pendingOperations).toEqual([]);
    expect(committed?.parkedReplyTargets).toEqual({});
    expect(committed?.parkedTurnStart).toBeUndefined();
    expect(committed?.invocation?.runId).toBe("run-body-2");
    // The rollback is not a prefix of the committed history, so its change
    // replaces the entries with one that holds every turn. The new entry
    // lands in the bucket that held the replaced ones.
    expect(entryNumbers(h.stateDir)).toEqual([3]);
  });

  test("a rollback's change keeps the replaced entries in the repo's history, and later entries number above them", async () => {
    const first = invocation(1, "run-body-1");
    await runTurn(first, {
      localDir: local("first"),
      turns: () => [userTurn("earlier")],
      pendingOperations: [],
    });
    await runTurn(first, {
      localDir: local("first"),
      mail: "<m1@example.com>",
      turns: (prior) => [...prior, userTurn("charge it"), toolCall("c1")],
      pendingOperations: [gate("c1")],
      parkOn: "c1",
    });
    const parked = await readCommitted(h);
    const parkedHead = await h.substrate.resolveRef(
      { kind: "hub" },
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
    );
    if (parked === null || parkedHead === null) {
      throw new Error("expected committed step state");
    }
    expect(entryNumbers(h.stateDir)).toEqual([0, 1]);

    const next = invocation(1, "run-body-2");
    await runTurn(next, {
      localDir: local("next"),
      turns: (prior) => [...prior, userTurn("next event")],
      pendingOperations: [],
    });
    const replacedTurns = [userTurn("earlier"), userTurn("next event")];
    const replaced = await readCommitted(h);
    expect(replaced?.turns).toEqual(replacedTurns);
    expect(entryNumbers(h.stateDir)).toEqual([2]);
    expect(readEntryTurns(h.stateDir, 2)).toEqual(replacedTurns);

    // The commit before the replace still holds the deleted entries.
    const reads = await h.substrate.openCommittedReadsAtCommit(
      PRINCIPAL,
      h.workflowRunRepoId,
      parkedHead,
    );
    if (reads === null) throw new Error("expected the parked commit");
    const history = await reconstructStepState(
      createCommittedStepStateReader(reads, STATE_PREFIX),
      "parked",
    );
    expect(history?.turns).toEqual(parked.turns);
    expect(history?.pendingOperations).toEqual([gate("c1")]);

    await runTurn(next, {
      localDir: local("next"),
      turns: (prior) => [...prior, userTurn("later")],
      pendingOperations: [],
    });
    expect(entryNumbers(h.stateDir)).toEqual([2, 3]);
    expect(readEntryTurns(h.stateDir, 3)).toEqual([userTurn("later")]);
  });

  test("an invocation keeps its own park, and resumes it", async () => {
    const own = invocation(1, "run-body-1");
    await runTurn(own, {
      localDir: local("a"),
      turns: () => [userTurn("charge it"), toolCall("c1")],
      pendingOperations: [gate("c1")],
    });

    const replacement = await makeStore(h, local("b"), own);
    await replacement.restoreFromSubstrate();
    const loaded = await replacement.storage.load();
    expect(loaded.turns).toEqual([userTurn("charge it"), toolCall("c1")]);
    expect(loaded.pendingOperations).toEqual([gate("c1")]);
  });

  test("a park held only in the local store over a rolled-back state does not survive a crash before its settle", async () => {
    await runTurn(invocation(1, "run-body-1"), {
      localDir: local("first"),
      turns: () => [userTurn("earlier"), userTurn("first"), toolCall("c1")],
      pendingOperations: [gate("c1")],
    });
    // The earlier turn was committed before the park in the same entry,
    // so the park records the start of a turn that began with nothing.
    expect((await readCommitted(h))?.parkedTurnStart).toBe(0);

    const second = invocation(1, "run-body-2");
    await runTurn(second, {
      localDir: local("second"),
      turns: (prior) => [...prior, userTurn("second"), toolCall("c2")],
      pendingOperations: [gate("c2")],
      outcome: "crashed",
    });

    const resumed = await makeStore(h, local("second"), second);
    await resumed.restoreFromSubstrate();
    const loaded = await resumed.storage.load();
    expect(loaded.turns).toEqual([]);
    expect(loaded.pendingOperations).toEqual([]);
  });

  test("a park's turn start survives the first settle over a seed", async () => {
    const seedTurns = [userTurn("imported question"), userTurn("imported")];
    await h.substrate.writeTree(
      { kind: "hub" },
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
      {
        files: {
          [workflowRunStepSeedPath(RUN_ID, STEP_ID)]: JSON.stringify({
            version: 1,
            turns: seedTurns,
            tokenUsage: tokenUsage(1),
            connectorState: null,
          }),
        },
        message: "write the step's seed",
      },
    );
    await runTurn(invocation(1, "run-body-1"), {
      localDir: local("first"),
      turns: (prior) => [...prior, userTurn("charge it"), toolCall("c1")],
      pendingOperations: [gate("c1")],
    });
    const committed = await readCommitted(h);
    expect(entryNumbers(h.stateDir)).toEqual([0]);
    expect(committed?.parkedTurnStart).toBe(2);

    const next = await makeStore(h, local("next"), invocation(1, "run-body-2"));
    await next.restoreFromSubstrate();
    expect((await next.storage.load()).turns).toEqual(seedTurns);
  });

  test("a restore refuses a parked turn start past the committed turns", async () => {
    await h.substrate.writeTreePreservingPrefix(
      PRINCIPAL,
      h.workflowRunRepoId,
      WORKFLOW_RUN_REF,
      {
        preservePrefix: STATE_PREFIX,
        merge: async () => ({
          [stepStateEntryPath(STATE_PREFIX, 0)]: serializeStepStateEntry(
            [userTurn("only")],
            {
              pendingOperations: [gate("c1")],
              tokenUsage: tokenUsage(1),
              connectorState: null,
              parkedReplyTargets: {},
              invocation: { runId: "run-body-1", stepId: STEP_ID, attempt: 1 },
              parkedTurnStart: 2,
            },
          ),
        }),
        message: "corrupt park start",
      },
    );

    for (const runId of ["run-body-1", "run-body-2"]) {
      const store = await makeStore(h, local(runId), invocation(1, runId));
      await expect(store.restoreFromSubstrate()).rejects.toThrow(
        /parked turn starting at turn 2, past its 1 turns/,
      );
    }
  });

  test("a rollback over entries in two buckets replaces them with one entry", async () => {
    let a = await makeStore(h, local("run-a"), invocation(1, "run-a"));
    await a.restoreFromSubstrate();
    const turns: ConversationTurn[] = [];
    for (let i = 0; i < 130; i += 1) {
      if (i > 0) a = await reopen(a);
      turns.push(userTurn(`t${String(i)}`));
      await a.beginTurn({});
      await a.storage.writeTurns([...turns]);
      await a.storage.writeMetadata({
        pendingOperations: i === 129 ? [gate("c1")] : [],
        tokenUsage: tokenUsage(i),
      });
      await a.storage.commit({ message: "turn", cycle: emptyCycleRecord() });
      await settleAndCommit(a);
    }
    const parked = await readCommitted(h);
    expect(entryNumbers(h.stateDir)).toHaveLength(130);
    expect(parked?.parkedTurnStart).toBe(129);

    const b = await makeStore(h, local("run-b"), invocation(1, "run-b"));
    await b.restoreFromSubstrate();
    const loaded = await b.storage.load();
    expect(loaded.turns).toHaveLength(129);
    await pushAndSettle(b, loaded.turns, [userTurn("b")], {
      tokenUsageInput: 1,
    });

    const after = await readCommitted(h);
    expect(entryNumbers(h.stateDir)).toEqual([130]);
    expect(after?.turns).toHaveLength(130);
  }, 60_000);
});

describe("an invocation's reply by mail", () => {
  let h: Harness;
  // Set to make the local store's commits fail, as a full or broken local
  // disk would. The substrate signs with its own key, so it still commits.
  let localCommitsFail: boolean;
  const SENT = "<sent-1@agent.example.com>";

  beforeEach(async () => {
    h = await makeHarness();
    localCommitsFail = false;
  });

  afterEach(async () => {
    await fs.promises.rm(h.baseDir, { recursive: true, force: true });
  });

  function storeFor(
    name: string,
    lifetime: DurableConversationLifetime,
  ): Promise<DurableConversationStore> {
    return createDurableConversationStore({
      isogit: createIsogitStorage(createNodeStorageRuntime()),
      localStoreDir: path.join(h.baseDir, name),
      signer: async (payload) => {
        if (localCommitsFail) throw new Error("local disk is full");
        return h.signer(payload);
      },
      substrate: h.substrate,
      workflowRunRepoId: h.workflowRunRepoId,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: RUN_ID,
      stepId: STEP_ID,
      lifetime,
      mailboxAddress: "agent@example.com",
    });
  }

  const reply: ConversationTurn = {
    role: "assistant",
    content: [{ type: "text", text: "charged" }],
    model: "stub-model",
    timestamp: 0,
  };

  /**
   * Run a mail turn up to its sent reply: seed the mail, commit the turn
   * locally the way the reactor does, and compose the reply.
   */
  async function replyTurn(store: DurableConversationStore): Promise<{
    turns: ConversationTurn[];
    references: readonly string[];
  }> {
    await store.restoreFromSubstrate();
    await store.beginTurn({});
    await store.seedInbound(
      createInboundMessage({
        from: "alice@example.com",
        to: "agent@example.com",
        content: "please charge the card",
        messageId: "<a@example.com>",
        interchangeType: "conversation.message",
      }),
    );
    const turns = [userTurn("please charge the card"), reply];
    await store.storage.writeTurns(turns);
    await store.storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: tokenUsage(1),
    });
    await store.storage.commit({ message: "reply", cycle: emptyCycleRecord() });
    const parts = store.composeReply();
    if (parts === null) throw new Error("expected a reply address");
    return { turns, references: parts.references ?? [] };
  }

  test("a reply commits its turn and the thread advance", async () => {
    const store = await storeFor("own", invocation(1, "run-body-1"));
    const { turns, references } = await replyTurn(store);

    await store.onReplySent(
      { messageId: SENT, status: "delivered" },
      references,
    );
    await settleAndCommit(store);

    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual(turns);
    expect(committed?.connectorState?.lastMessageId).toBe(SENT);

    const next = await storeFor("next", invocation(1, "run-body-2"));
    expect(await next.restoreFromSubstrate()).toBe(true);
    const loaded = await next.storage.load();
    expect(loaded.turns).toEqual(turns);
    expect(loaded.connectorState?.lastMessageId).toBe(SENT);
  });

  test("a same-host restore of the invocation continues the committed thread advance, which its local store lacks", async () => {
    const store = await storeFor("own", invocation(1, "run-body-1"));
    const { turns, references } = await replyTurn(store);
    await store.onReplySent(
      { messageId: SENT, status: "delivered" },
      references,
    );
    await settleAndCommit(store);
    expect((await store.storage.load()).connectorState?.lastMessageId).toBe(
      "<a@example.com>",
    );

    const again = await storeFor("own", invocation(1, "run-body-1"));
    await again.restoreFromSubstrate();
    expect((await again.storage.load()).connectorState?.lastMessageId).toBe(
      SENT,
    );
    await again.beginTurn({});
    await again.storage.writeTurns([...turns, userTurn("next input")]);
    await again.storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: tokenUsage(2),
    });
    await again.storage.commit({ message: "next", cycle: emptyCycleRecord() });
    await settleAndCommit(again);
    expect((await readCommitted(h))?.connectorState?.lastMessageId).toBe(SENT);
  });

  test("a sent reply the thread refuses commits the turn without the thread advance", async () => {
    const store = await storeFor("own", invocation(1, "run-body-1"));
    const { turns, references } = await replyTurn(store);

    // A turn that answers no mail has no thread to advance.
    await store.beginTurn({});
    await expect(
      store.onReplySent({ messageId: SENT, status: "delivered" }, references),
    ).rejects.toThrow();
    await settleAndCommit(store);

    const committed = await readCommitted(h);
    expect(committed?.turns).toEqual(turns);
    expect(committed?.connectorState?.lastMessageId).toBe("<a@example.com>");
  });

  test("a failed reactor checkpoint still stops the settle of a turn whose reply was sent", async () => {
    const store = await storeFor("own", invocation(1, "run-body-1"));
    const { references } = await replyTurn(store);
    // The reactor's next local commit fails, so the local files can lag the
    // agent's state.
    localCommitsFail = true;
    await store.storage.writeTurns([userTurn("more")]);
    await expect(
      store.storage.commit({ message: "turn", cycle: emptyCycleRecord() }),
    ).rejects.toThrow(/local disk is full/);
    localCommitsFail = false;

    await store.onReplySent(
      { messageId: SENT, status: "delivered" },
      references,
    );
    await expect(settleAndCommit(store)).rejects.toThrow(
      /failed its last checkpoint/,
    );
    expect(await readCommitted(h)).toBeNull();
  });
});
