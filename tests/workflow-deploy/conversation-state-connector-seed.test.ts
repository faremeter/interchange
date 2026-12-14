// Unit tests for the durable conversation store's connector-seed hook
// (design §3c threading). Seeding drives the store's connector router from
// each mail-derived inbound message so the step agent's reply path has
// thread state, and the turn's mirror commits the router's state to the
// workflow-run substrate so it survives a child respawn. Every store here
// serves one invocation, so a respawned store continues the state that
// invocation committed.
//
// The tests drive a REAL `createRepoStore` workflow-run substrate and a REAL
// isogit local store (the production path), so the connector-state flush, the
// run-boundary mirror, and the committed-tree reconstruction
// are exercised end to end -- not mocked. This mirrors the harness in
// conversation-state-wal.test.ts; the substrate dependency is why these live
// under tests/ rather than co-located in apps/sidecar/src (co-location would
// force a workflow-run-substrate dependency cycle).

import { describe, test, expect, beforeEach, afterEach } from "bun:test";
import { emptyCycleRecord } from "@intx/types/cycle-record";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair, createSSHSignature } from "@intx/crypto";
import {
  TurnAnswersNoMailError,
  type ConnectorReplyParts,
} from "@intx/harness";
import { createInboundMessage } from "@intx/mime";
import type { KeyPair } from "@intx/types/key-pair";
import type { InboundMessage } from "@intx/types/mail-transport";
import type { PendingOperation } from "@intx/types/reactor";
import type { TokenUsage } from "@intx/types/conversation";
import { emptyTokenUsage } from "@intx/types/conversation";
import type {
  RepoId,
  RepoStore,
  WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions";
import {
  createRepoStore,
  stepStateEntryPath,
  workflowRunKindHandler,
  workflowRunStepStatePrefix,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import {
  createDurableConversationStore as createStore,
  readStepState,
  type DurableConversationStore,
  type DurableConversationStoreOpts,
} from "@intx/workflow-host";
import { commitStepStateDelta } from "@intx/workflow-host/testing";

import {
  createNodeStorageRuntime,
  createIsogitStorage,
} from "@intx/storage-isogit/node";

// The options each store was created with: its change commits to the
// substrate and repo it reads, and the store of its next turn opens with
// them.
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
 * Settle the store and commit its change on its own, as the runtime commits
 * it with the event that records the turn.
 */
async function mirror(store: DurableConversationStore): Promise<void> {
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
 * The store of the next turn of `store`'s invocation, restored over the same
 * local store, as the step invoker opens one for each turn: a store settles
 * once.
 */
async function reopen(
  store: DurableConversationStore,
): Promise<DurableConversationStore> {
  const next = await createDurableConversationStore(optsOf(store));
  await next.restoreFromSubstrate();
  return next;
}
const WORKFLOW_RUN_REF = "refs/heads/main";
const RUN_ID = "run_connector_seed";
const STEP_ID = "step-1";

const PRINCIPAL: WorkflowRunWorkflowProcessPrincipal = {
  kind: "workflow-process",
  anchorRunId: "connector-seed-unit",
};

interface Harness {
  baseDir: string;
  signingKey: KeyPair;
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  signer: (payload: string) => Promise<string>;
}

async function makeHarness(): Promise<Harness> {
  const baseDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "connector-seed-unit-"),
  );
  const signingKey: KeyPair = await generateKeyPair();
  const workflowRunRepoId: RepoId = {
    kind: "workflow-run",
    id: "connector-seed-unit",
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
  return { baseDir, signingKey, substrate, workflowRunRepoId, signer };
}

/**
 * A second substrate over the harness repo that skips push validation, to
 * commit state the validated substrate refuses.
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

async function makeStore(
  h: Harness,
  localDir: string,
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
    lifetime: {
      invocation: { runId: RUN_ID, stepId: STEP_ID, attempt: 1 },
    },
    mailboxAddress: "agent@example.com",
  });
}

function requireReply(store: DurableConversationStore): ConnectorReplyParts {
  const reply = store.composeReply();
  if (reply === null) {
    throw new Error("composeReply() returned no reply address");
  }
  return reply;
}

/** Build a mail-derived inbound message the way the step invoker delivers it. */
function inbound(opts: {
  from: string;
  messageId: string;
  inReplyTo?: string;
  references?: string[];
  subject?: string;
  cc?: string[];
}): InboundMessage {
  return createInboundMessage({
    from: opts.from,
    to: "agent@example.com",
    ...(opts.cc !== undefined ? { cc: opts.cc } : {}),
    content: "hello",
    messageId: opts.messageId,
    interchangeType: "conversation.message",
    ...(opts.inReplyTo !== undefined ? { inReplyTo: opts.inReplyTo } : {}),
    ...(opts.references !== undefined ? { references: opts.references } : {}),
    ...(opts.subject !== undefined ? { subject: opts.subject } : {}),
  });
}

describe("durable conversation store connector seed (design §3c)", () => {
  let h: Harness;
  let localDir: string;

  beforeEach(async () => {
    h = await makeHarness();
    localDir = path.join(h.baseDir, "local");
  });

  afterEach(async () => {
    await fs.promises.rm(h.baseDir, { recursive: true, force: true });
  });

  test("composeReply throws before any inbound has been seeded", async () => {
    const store = await makeStore(h, localDir);
    expect(() => store.composeReply()).toThrow(TurnAnswersNoMailError);
  });

  test("seeding an inbound starts a thread that composeReply targets at its sender", async () => {
    const store = await makeStore(h, localDir);
    await store.seedInbound(
      inbound({
        from: "alice@example.com",
        messageId: "<a@example.com>",
        subject: "hi there",
      }),
    );

    const reply = requireReply(store);
    // The first inbound starts the thread: reply to its sender, in-reply-to
    // its own message id, no other participants yet.
    expect(reply.to).toBe("alice@example.com");
    expect(reply.inReplyTo).toBe("<a@example.com>");
    expect(reply.cc).toEqual([]);
    expect(reply.subject).toBe("hi there");
  });

  test("seeding a reply-shaped continuation advances the thread and carries prior speakers to cc", async () => {
    const store = await makeStore(h, localDir);
    await store.seedInbound(
      inbound({
        from: "alice@example.com",
        messageId: "<a@example.com>",
        cc: ["bob@example.com"],
      }),
    );
    // Bob, whom Alice cc'd, replies to Alice's message: In-Reply-To matches
    // the thread's last message id, so this is a continuation.
    await store.seedInbound(
      inbound({
        from: "bob@example.com",
        messageId: "<b@example.com>",
        inReplyTo: "<a@example.com>",
      }),
    );

    const reply = requireReply(store);
    // Bob is now the most recent speaker (the primary recipient); Alice moves
    // into cc; the reply threads onto Bob's message.
    expect(reply.to).toBe("bob@example.com");
    expect(reply.cc).toEqual(["alice@example.com"]);
    expect(reply.inReplyTo).toBe("<b@example.com>");
  });

  test("a passthrough inbound is answered to its own sender and leaves the thread pinned", async () => {
    const first = await makeStore(h, localDir);
    await first.restoreFromSubstrate();
    await first.seedInbound(
      inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
    );
    await mirror(first);
    const store = await reopen(first);
    // Carol's message references nothing on the thread, so on an already-active
    // thread it routes as a passthrough. The reply to it goes to Carol, under
    // her message, and not to the thread owner.
    await store.beginTurn({});
    await store.seedInbound(
      inbound({
        from: "carol@example.com",
        messageId: "<c@example.com>",
        subject: "side question",
      }),
    );

    const reply = requireReply(store);
    expect(reply).toEqual({
      to: "carol@example.com",
      cc: [],
      inReplyTo: "<c@example.com>",
      references: ["<c@example.com>"],
      subject: "side question",
    });

    // The send of that reply leaves the thread pinned to Alice.
    await store.onReplySent(
      { messageId: "<to-carol@example.com>", status: "delivered" },
      reply.references ?? [],
    );
    await mirror(store);
    const reconstructed = await readStepState({
      substrate: h.substrate,
      workflowRunRepoId: h.workflowRunRepoId,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: RUN_ID,
      stepId: STEP_ID,
    });
    if (reconstructed === null) throw new Error("expected a reconstruction");
    expect(reconstructed.connectorState).toEqual({
      threadRoot: "<a@example.com>",
      lastMessageId: "<a@example.com>",
      replyTo: "alice@example.com",
      cc: [],
    });
  });

  test("a non-participant that names the thread is answered alone and does not join it", async () => {
    const first = await makeStore(h, localDir);
    await first.restoreFromSubstrate();
    await first.seedInbound(
      inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
    );
    await mirror(first);
    const store = await reopen(first);
    // Mallory's headers name Alice's message, but nobody on the thread
    // addressed Mallory, so the message does not continue the thread.
    await store.beginTurn({});
    await store.seedInbound(
      inbound({
        from: "mallory@example.com",
        messageId: "<m@example.com>",
        inReplyTo: "<a@example.com>",
        references: ["<a@example.com>"],
      }),
    );

    expect(requireReply(store)).toEqual({
      to: "mallory@example.com",
      cc: [],
      inReplyTo: "<m@example.com>",
      references: ["<a@example.com>", "<m@example.com>"],
    });
    await mirror(store);
    const reconstructed = await readStepState({
      substrate: h.substrate,
      workflowRunRepoId: h.workflowRunRepoId,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: RUN_ID,
      stepId: STEP_ID,
    });
    if (reconstructed === null) throw new Error("expected a reconstruction");
    expect(reconstructed.connectorState).toEqual({
      threadRoot: "<a@example.com>",
      lastMessageId: "<a@example.com>",
      replyTo: "alice@example.com",
      cc: [],
    });
  });

  test("a turn that seeds no mail after a passthrough replies to nobody", async () => {
    const first = await makeStore(h, localDir);
    await first.restoreFromSubstrate();
    await first.seedInbound(
      inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
    );
    await mirror(first);
    const store = await reopen(first);
    await store.beginTurn({});
    await store.seedInbound(
      inbound({ from: "carol@example.com", messageId: "<c@example.com>" }),
    );
    expect(requireReply(store).to).toBe("carol@example.com");

    // The next turn starts from a non-mail input, so it seeds nothing and
    // answers no mail.
    await store.beginTurn({});

    expect(store.turnAnswersMail()).toBe(false);
    expect(() => store.composeReply()).toThrow(TurnAnswersNoMailError);
  });

  test("seeded connector state persists to the substrate and restores into a fresh store", async () => {
    const first = await makeStore(h, localDir);
    await first.restoreFromSubstrate();
    // Two messages, each a seed followed by its run-boundary mirror -- the
    // production per-message shape (seed before the send, mirror after it).
    await first.seedInbound(
      inbound({
        from: "alice@example.com",
        messageId: "<a@example.com>",
        subject: "durable thread",
        cc: ["bob@example.com"],
      }),
    );
    await mirror(first);
    const store = await reopen(first);
    await store.seedInbound(
      inbound({
        from: "bob@example.com",
        messageId: "<b@example.com>",
        inReplyTo: "<a@example.com>",
      }),
    );
    // Bob's turn parks on an approval gate, so its resume answers the thread
    // after the respawn.
    await store.parkTurn("t1");
    await mirror(store);

    // The substrate carries the advanced connector thread, not a stale null.
    const reconstructed = await readStepState({
      substrate: h.substrate,
      workflowRunRepoId: h.workflowRunRepoId,
      workflowRunRef: WORKFLOW_RUN_REF,
      principal: PRINCIPAL,
      runId: RUN_ID,
      stepId: STEP_ID,
    });
    if (reconstructed === null) throw new Error("expected a reconstruction");
    expect(reconstructed.connectorState).toEqual({
      threadRoot: "<a@example.com>",
      lastMessageId: "<b@example.com>",
      lastReferences: ["<a@example.com>"],
      replyTo: "bob@example.com",
      cc: ["alice@example.com"],
      addressed: ["bob@example.com"],
      subject: "durable thread",
    });

    // A fresh store (a respawn with an empty local FS) restores the seeded
    // thread, and the approval resume composes the same reply -- the
    // cross-respawn continuity a parked mail turn depends on.
    const freshLocalDir = path.join(h.baseDir, "respawn-local");
    const fresh = await makeStore(h, freshLocalDir);
    expect(await fresh.restoreFromSubstrate()).toBe(true);
    await fresh.beginTurn({ resume: "t1" });

    const reply = requireReply(fresh);
    expect(reply.to).toBe("bob@example.com");
    expect(reply.cc).toEqual(["alice@example.com"]);
    expect(reply.inReplyTo).toBe("<b@example.com>");
    expect(reply.references).toEqual(["<a@example.com>", "<b@example.com>"]);
    expect(reply.subject).toBe("durable thread");
  });

  describe("a passthrough turn parked on an approval gate", () => {
    const CAROL_REPLY = {
      to: "carol@example.com",
      cc: [],
      inReplyTo: "<c@example.com>",
      references: ["<earlier@example.com>", "<c@example.com>"],
      subject: "side question",
    };

    async function readCommitted() {
      const state = await readStepState({
        substrate: h.substrate,
        workflowRunRepoId: h.workflowRunRepoId,
        workflowRunRef: WORKFLOW_RUN_REF,
        principal: PRINCIPAL,
        runId: RUN_ID,
        stepId: STEP_ID,
      });
      if (state === null) throw new Error("expected a reconstruction");
      return state;
    }

    // Alice starts the thread; Carol's unthreaded mail is the passthrough
    // turn, which parks on gate c1. Returns the store of the next turn.
    async function parkCarolOnC1(): Promise<DurableConversationStore> {
      const first = await makeStore(h, localDir);
      await first.restoreFromSubstrate();
      await first.seedInbound(
        inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
      );
      await mirror(first);
      const parking = await reopen(first);
      await parking.beginTurn({});
      await parking.seedInbound(
        inbound({
          from: "carol@example.com",
          messageId: "<c@example.com>",
          references: ["<earlier@example.com>"],
          subject: "side question",
        }),
      );
      await parking.parkTurn("c1");
      await mirror(parking);
      return reopen(parking);
    }

    test("the approval resume replies to the passthrough sender", async () => {
      const store = await parkCarolOnC1();

      await store.beginTurn({ resume: "c1" });

      expect(requireReply(store)).toEqual(CAROL_REPLY);
    });

    test("parking and resuming keep the reactor's gate and token usage", async () => {
      const first = await makeStore(h, localDir);
      await first.restoreFromSubstrate();
      await first.seedInbound(
        inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
      );
      await mirror(first);
      const store = await reopen(first);
      await store.beginTurn({});
      await store.seedInbound(
        inbound({ from: "carol@example.com", messageId: "<c@example.com>" }),
      );
      // The reactor stages the gate and the turn's usage before the turn
      // parks; the park and the resume must not overwrite them.
      const gate: PendingOperation = {
        correlationId: "c1",
        kind: "approval",
        registeredAt: 1,
        gateId: "g1",
        turnId: "t1",
        gated: true,
      };
      const usage: TokenUsage = {
        input: 7,
        output: 3,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      };
      await store.storage.writeMetadata({
        pendingOperations: [gate],
        tokenUsage: usage,
      });
      await store.storage.commit({
        message: "turn",
        cycle: emptyCycleRecord(),
      });

      await store.parkTurn("c1");
      await mirror(store);
      const parked = await readCommitted();
      expect(parked.pendingOperations).toEqual([gate]);
      expect(parked.tokenUsage).toEqual(usage);
      const parkedC1 = parked.parkedReplyTargets.c1;
      expect(
        parkedC1 !== undefined && "parts" in parkedC1
          ? parkedC1.parts?.to
          : undefined,
      ).toBe("carol@example.com");

      const resuming = await reopen(store);
      await resuming.beginTurn({ resume: "c1" });
      await mirror(resuming);
      const resumed = await readCommitted();
      expect(resumed.pendingOperations).toEqual([gate]);
      expect(resumed.tokenUsage).toEqual(usage);
      expect(resumed.parkedReplyTargets).toEqual({});
    });

    test("a resumed turn that parks again moves the target to the new gate durably", async () => {
      const store = await parkCarolOnC1();
      await store.beginTurn({ resume: "c1" });
      await store.parkTurn("c2");
      await mirror(store);

      const fresh = await makeStore(h, path.join(h.baseDir, "respawn-local"));
      expect(await fresh.restoreFromSubstrate()).toBe(true);

      // The first resume took the target off `c1`, so a second resume of it
      // answers no mail.
      await fresh.beginTurn({ resume: "c1" });
      expect(() => fresh.composeReply()).toThrow(TurnAnswersNoMailError);

      await fresh.beginTurn({ resume: "c2" });
      expect(requireReply(fresh)).toEqual(CAROL_REPLY);
    });

    test("a resume of an id with no filed target replies to nobody", async () => {
      const store = await parkCarolOnC1();

      await store.beginTurn({ resume: "unknown" });

      expect(store.turnAnswersMail()).toBe(false);
      expect(() => store.composeReply()).toThrow(TurnAnswersNoMailError);
    });

    test("a respawned store resumes the parked turn to the passthrough sender", async () => {
      await parkCarolOnC1();

      const fresh = await makeStore(h, path.join(h.baseDir, "respawn-local"));
      expect(await fresh.restoreFromSubstrate()).toBe(true);
      await fresh.beginTurn({ resume: "c1" });

      expect(requireReply(fresh)).toEqual(CAROL_REPLY);
    });

    test("a respawned store resumes a parked turn with no sender address to no reply", async () => {
      const first = await makeStore(h, localDir);
      await first.restoreFromSubstrate();
      await first.seedInbound(
        inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
      );
      await mirror(first);
      const store = await reopen(first);
      await store.beginTurn({});
      const noFrom: InboundMessage = {
        ref: { uid: 9, mailbox: "INBOX" },
        headers: {
          to: ["agent@example.com"],
          date: new Date().toISOString(),
          messageId: "<nofrom@example.com>",
        },
        flags: [],
        content: "x",
        signatureStatus: "missing",
      };
      await store.seedInbound(noFrom);
      await store.parkTurn("c1");
      await mirror(store);

      const fresh = await makeStore(h, path.join(h.baseDir, "respawn-local"));
      expect(await fresh.restoreFromSubstrate()).toBe(true);
      await mirror(fresh);
      const resumed = await reopen(fresh);
      await resumed.beginTurn({ resume: "c1" });

      expect(resumed.composeReply()).toBeNull();
    });

    test("a restore rejects a malformed parked reply target", async () => {
      const statePrefix = workflowRunStepStatePrefix(RUN_ID, STEP_ID);
      const entry = JSON.stringify({
        turns: [],
        metadata: {
          pendingOperations: [],
          tokenUsage: emptyTokenUsage(),
          connectorState: null,
          parkedReplyTargets: { c1: { parts: { to: 5, cc: [] } } },
          invocation: { runId: RUN_ID, stepId: STEP_ID, attempt: 1 },
        },
      });
      await unvalidatedSubstrate(h).writeTree(
        PRINCIPAL,
        h.workflowRunRepoId,
        WORKFLOW_RUN_REF,
        {
          files: { [stepStateEntryPath(statePrefix, 0)]: entry },
          message: "write a malformed parked reply target",
        },
      );

      const store = await makeStore(h, localDir);
      await expect(store.restoreFromSubstrate()).rejects.toThrow(
        /parkedReplyTargets/,
      );
    });
  });

  describe("a thread turn parked on an approval gate", () => {
    test("the parked thread mode survives the mirror and a respawned store's restore", async () => {
      const store = await makeStore(h, localDir);
      await store.restoreFromSubstrate();
      await store.beginTurn({});
      await store.seedInbound(
        inbound({ from: "alice@example.com", messageId: "<a@example.com>" }),
      );
      expect(store.turnAnswersMail()).toBe(true);
      await store.parkTurn("c1");
      await mirror(store);

      const committed = await readStepState({
        substrate: h.substrate,
        workflowRunRepoId: h.workflowRunRepoId,
        workflowRunRef: WORKFLOW_RUN_REF,
        principal: PRINCIPAL,
        runId: RUN_ID,
        stepId: STEP_ID,
      });
      expect(committed?.parkedReplyTargets).toEqual({ c1: { mode: "thread" } });

      const fresh = await makeStore(h, path.join(h.baseDir, "respawn-local"));
      expect(await fresh.restoreFromSubstrate()).toBe(true);
      await fresh.beginTurn({});
      expect(fresh.turnAnswersMail()).toBe(false);
      await fresh.beginTurn({ resume: "c1" });

      expect(fresh.turnAnswersMail()).toBe(true);
      const reply = requireReply(fresh);
      expect(reply.to).toBe("alice@example.com");
      expect(reply.inReplyTo).toBe("<a@example.com>");
    });
  });
});
