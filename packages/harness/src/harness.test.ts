// Composition-layer tests for `createHarness`.
//
// These tests verify the layer's own responsibilities -- INBOX watch
// subscription, the connector router's pass-through default, lifecycle
// teardown, and the pass-through surface exposed to consumers.
// Behaviours that moved into `@intx/agent` as part of the harness
// split (audit accumulation and flush, reactor lifecycle, source
// rotation, env-validation field-by-field blame) are exercised by the
// agent package's own tests.

import {
  afterAll,
  afterEach,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";
import { mkdtempSync, rmSync } from "node:fs";
import { emptyCycleRecord } from "@intx/types/cycle-record";
import { tmpdir } from "node:os";
import { join } from "node:path";

import {
  AgentContextLockError,
  createDefaultDirectorRegistry,
  createDirectorRegistry,
  defaultDirectorFactory,
  defineAgent,
  defineDirector,
  defineTool,
  type BaseEnv,
} from "@intx/agent";
import { noopAuditStore, permissiveAuthorize } from "@intx/agent/testing";
import { type } from "arktype";
import {
  setupHarness as setupInferenceHarness,
  type Harness as InferenceTestHarness,
} from "@intx/inference-testing";
import { createEd25519Crypto, generateKeyPair } from "@intx/crypto";
import { createLogCapture } from "@intx/log/testing";
import { createInMemoryTransport } from "@intx/mail-memory";
import { createInboundMessage } from "@intx/mime";
import { createIsogitStore } from "@intx/storage-isogit/node";
import type {
  ConnectorThreadState,
  TurnReplyTargets,
} from "@intx/types/context-store";
import type {
  InboundMessage,
  MessageRef,
  MessageTransport,
  SearchQuery,
} from "@intx/types/mail-transport";
import type { InferenceSource } from "@intx/types/inference-config";
import type {
  PersistedPendingOperation,
  ReactorCapabilities,
  ReactorInboundEvent,
  ReactorState,
} from "@intx/types/reactor";

import { createConnectorRouter } from "./connector-router";
import {
  bindAndDeliver,
  createHarness,
  createWrappedStorageOverrides,
  defineMailTools,
  MAIL_FETCH_FAILED_FLAG,
  type Harness,
  type MailEnv,
} from "./harness";
import { waitForReactorDone } from "@intx/agent/testing";
import { waitUntil } from "@intx/types/testing";

type StreamEvent =
  ReturnType<Harness["stream"]> extends AsyncIterable<infer E> ? E : never;

const SOURCE: InferenceSource = {
  id: "anthropic:claude-3-5-sonnet",
  provider: "anthropic",
  baseURL: "https://api.anthropic.com",
  credentialId: "sk-test-harness",
  model: "claude-3-5-sonnet",
};

const AGENT_ADDRESS = "agent@test.local";

interface MockTransportShape {
  fire(event: { type: string; uid: number }): void;
  fireExists(uid: number): void;
  enqueue(uid: number, message: InboundMessage): void;
  enqueueUnfetchable(uid: number): void;
  watchCount(): number;
  unsubscribeCount(): number;
  getFlags(uid: number): string[];
  isPresent(uid: number): boolean;
  getFetchedUids(): number[];
  getSent(): unknown[];
}

function makeInboundMessage(uid: number): InboundMessage {
  // The harness's INBOX pipeline reads `ref.uid`, `ref.mailbox`, and
  // (via the connector router) headers like `from`, `to`,
  // `inReplyTo`, `references`. Anything else stays mock-shaped.
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub, never inspected beyond the fields the harness pipeline reads
  return {
    ref: { uid, mailbox: "INBOX" },
    headers: {
      from: "alice@example.com",
      to: AGENT_ADDRESS,
      subject: "subject",
      date: new Date().toISOString(),
      messageId: `<${String(uid)}@test>`,
      inReplyTo: undefined,
      references: [],
    },
  } as unknown as InboundMessage;
}

function makeMockTransport(): {
  transport: MessageTransport;
  control: MockTransportShape;
} {
  type WatchCallback = (event: {
    type: string;
    uid: number;
    headers?: unknown;
  }) => void;
  const callbacks: WatchCallback[] = [];
  const fetchedUids: number[] = [];
  const sent: unknown[] = [];
  const messages = new Map<number, InboundMessage>();
  const unfetchable = new Set<number>();
  // The uids the mailbox holds, and the flags each carries. A uid leaves
  // `present` only through an expunge, so a test can tell "the harness left
  // the message alone" from "the harness consumed it".
  const present = new Set<number>();
  const flagsByUid = new Map<number, Set<string>>();
  let unsubscribes = 0;

  function flagsOf(uid: number): Set<string> {
    let flags = flagsByUid.get(uid);
    if (flags === undefined) {
      flags = new Set();
      flagsByUid.set(uid, flags);
    }
    return flags;
  }

  // The harness reads `transport.watch`, `transport.fetchFull`,
  // `transport.search`, `transport.setFlags`, `transport.expunge`, and
  // `transport.send`. The mock provides those; the rest of the
  // `MessageTransport` surface is satisfied via the double-cast pattern,
  // which the project conventions sanction for library-type test stubs.
  const stub = {
    async watch(
      _mailbox: unknown,
      callback: WatchCallback,
    ): Promise<() => void> {
      callbacks.push(callback);
      return () => {
        unsubscribes += 1;
      };
    },
    async fetchFull(ref: MessageRef): Promise<InboundMessage> {
      fetchedUids.push(ref.uid);
      if (unfetchable.has(ref.uid)) {
        throw new Error(`invalid message payload on uid ${String(ref.uid)}`);
      }
      const message = messages.get(ref.uid);
      if (message === undefined) {
        throw new Error(`no message for uid ${String(ref.uid)}`);
      }
      return { ...message, flags: [...flagsOf(ref.uid)] };
    },
    async search(_mailbox: string, query: SearchQuery): Promise<MessageRef[]> {
      // The harness only ever queries by keyword. Any other query shape is a
      // change the mock has not been taught, so it says so rather than
      // answering with an empty result the caller would read as "no match".
      const wanted = query.hasFlags;
      if (wanted === undefined || Object.keys(query).length !== 1) {
        throw new Error(
          `the mock implements only a hasFlags search; got ${JSON.stringify(query)}`,
        );
      }
      return [...present]
        .filter((uid) => wanted.every((flag) => flagsOf(uid).has(flag)))
        .map((uid) => ({ uid, mailbox: "INBOX" }));
    },
    async setFlags(ref: MessageRef, flags: string[]): Promise<void> {
      for (const flag of flags) flagsOf(ref.uid).add(flag);
    },
    async expunge(): Promise<{ expungedUids: number[] }> {
      const expungedUids = [...present].filter((uid) =>
        flagsOf(uid).has("\\Deleted"),
      );
      for (const uid of expungedUids) {
        present.delete(uid);
        flagsByUid.delete(uid);
        messages.delete(uid);
        unfetchable.delete(uid);
      }
      return { expungedUids };
    },
    async send(message: unknown): Promise<{ messageId: string }> {
      sent.push(message);
      return { messageId: `<sent-${String(sent.length)}@test>` };
    },
  };

  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- partial mock of a large library interface (MESSAGE.md); methods the harness does not call are not implemented
  const transport = stub as unknown as MessageTransport;

  return {
    transport,
    control: {
      fire(event: { type: string; uid: number }) {
        for (const cb of callbacks) {
          cb(event);
        }
      },
      fireExists(uid: number) {
        this.fire({ type: "exists", uid });
      },
      enqueue(uid: number, message: InboundMessage) {
        messages.set(uid, message);
        present.add(uid);
      },
      // An envelope `fetchFull` cannot assemble, a uid a concurrent expunge
      // removed, or a faulting read: the transport throws rather than
      // returning a message with its content omitted.
      enqueueUnfetchable(uid: number) {
        unfetchable.add(uid);
        present.add(uid);
      },
      watchCount(): number {
        return callbacks.length;
      },
      unsubscribeCount(): number {
        return unsubscribes;
      },
      getFlags(uid: number): string[] {
        return [...flagsOf(uid)];
      },
      isPresent(uid: number): boolean {
        return present.has(uid);
      },
      getFetchedUids(): number[] {
        return fetchedUids;
      },
      getSent(): unknown[] {
        return sent;
      },
    },
  };
}

function mailEnv(opts: {
  workdir: string;
  storage: MailEnv["storage"];
  transport: MessageTransport;
}): MailEnv {
  return {
    sources: [SOURCE],
    defaultSource: SOURCE.id,
    storage: opts.storage,
    workdir: opts.workdir,
    audit: noopAuditStore(),
    authorize: permissiveAuthorize(),
    directors: createDefaultDirectorRegistry(),
    // Identity resolver: the mock adapter never sends the injected secret, so
    // returning the credentialId as its own secret resolves any source these
    // tests install (including the outbound env that overrides `sources`).
    readCurrentMaterial: (credentialId) => ({ secret: credentialId }),
    transport: opts.transport,
    address: AGENT_ADDRESS,
  };
}

// Empty mail-tool factory: declares the env requirements without
// providing actual mail tools. These tests do not exercise mail-tool
// invocation; they only verify the composition layer's transport-side
// pipeline.
const emptyMailFactory = defineMailTools(
  () => ({
    definitions: [],
    async run(call) {
      return { callId: call.id, content: "" };
    },
  }),
  [],
);

function emptyDef() {
  return defineAgent({
    id: "harness-test",
    systemPrompt: "test",
    tools: [emptyMailFactory],
    capabilities: [],
    inference: {
      sources: [{ provider: SOURCE.provider, model: SOURCE.model }],
    },
  });
}

describe("createHarness", () => {
  let workDir: string;

  beforeEach(() => {
    workDir = mkdtempSync(join(tmpdir(), "harness-test-"));
  });

  afterEach(() => {
    rmSync(workDir, { recursive: true, force: true });
  });

  test("subscribes to INBOX on construction", async () => {
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    try {
      expect(control.watchCount()).toBeGreaterThanOrEqual(1);
    } finally {
      await harness.close();
    }
  });

  test("close unsubscribes the INBOX watch", async () => {
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    expect(control.unsubscribeCount()).toBe(0);
    await harness.close();
    expect(control.unsubscribeCount()).toBeGreaterThanOrEqual(1);
  });

  test("close is idempotent", async () => {
    const { transport } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    await harness.close();
    await harness.close();
  });

  test("watch 'exists' event causes the harness to fetch the message", async () => {
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );

    try {
      const message = makeInboundMessage(42);
      control.enqueue(42, message);
      control.fireExists(42);

      // The watch callback's fetch runs on its own async body, so wait
      // for the recorded fetch rather than for an interval.
      await waitUntil(() => control.getFetchedUids().includes(42));

      // The harness must have fetched the message via the transport.
      // Whether it then consumes from INBOX (start/continue routing)
      // or leaves it intact (passthrough) depends on the inbound
      // headers; both outcomes mean the pipeline ran, but the fetch
      // is the precondition.
      expect(control.getFetchedUids()).toContain(42);
    } finally {
      await harness.close();
    }
  });

  test("exposes a stream() pass-through to the underlying agent", async () => {
    const { transport } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    try {
      const iter = harness.stream();
      expect(iter).toBeDefined();
      expect(typeof iter[Symbol.asyncIterator]).toBe("function");
    } finally {
      await harness.close();
    }
  });

  test("exposes blobReader from the underlying agent", async () => {
    const { transport } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    try {
      expect(harness.blobReader).toBeDefined();
      expect(typeof harness.blobReader.read).toBe("function");
    } finally {
      await harness.close();
    }
  });
});

describe("createHarness outbound pipeline", () => {
  let workDir: string;
  let inference: InferenceTestHarness;
  const logs = createLogCapture();
  beforeAll(logs.install);
  afterAll(logs.restore);
  beforeEach(logs.reset);

  beforeEach(() => {
    workDir = mkdtempSync(join(tmpdir(), "harness-outbound-"));
    inference = setupInferenceHarness();
  });

  afterEach(() => {
    inference.dispose();
    rmSync(workDir, { recursive: true, force: true });
  });

  // Exercises the end-to-end outbound path: an INBOX-routed start
  // decision drives the agent through stubbed inference, the agent
  // emits connector.reply, and the harness's drain forwards the
  // reply via transport.send.
  test("delivers a connector.reply through to transport.send", async () => {
    inference.scenario.replyOnce("anthropic", { text: "outbound reply" });

    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);

    const env: MailEnv = {
      ...mailEnv({ workdir: workDir, storage, transport }),
      sources: [
        {
          id: "anthropic:claude-3-5-sonnet",
          provider: "anthropic",
          baseURL: "https://api.anthropic.com",
          credentialId: "sk-test-harness-outbound",
          model: "claude-3-5-sonnet",
        },
      ],
      defaultSource: "anthropic:claude-3-5-sonnet",
      deps: inference.deps,
    };

    const harness = await createHarness(emptyDef(), env);

    try {
      const message = createInboundMessage({
        from: "alice@example.com",
        to: AGENT_ADDRESS,
        content: "Hello agent",
        interchangeType: "conversation.message",
      });
      const stored: InboundMessage = {
        ...message,
        ref: { uid: 101, mailbox: "INBOX" },
      };
      control.enqueue(101, stored);
      control.fireExists(101);

      // The stubbed inference advances on the harness clock, and the
      // reply drain that follows it runs on the real event loop, so
      // the send needs both pumped. The loop carries no deadline: a
      // send that never lands is the lane timeout's to report.
      while (control.getSent().length === 0) {
        await inference.run();
        await new Promise((resolve) => setTimeout(resolve, 0));
      }

      expect(control.getSent().length).toBeGreaterThanOrEqual(1);
    } finally {
      await harness.close();
    }
  });

  function outboundEnv(
    transport: MessageTransport,
    storage: MailEnv["storage"],
  ) {
    return {
      ...mailEnv({ workdir: workDir, storage, transport }),
      deps: inference.deps,
    };
  }

  function storedMessage(
    uid: number,
    opts: {
      from: string;
      messageId: string;
      references?: string[];
      cc?: string[];
    },
  ): InboundMessage {
    const message = createInboundMessage({
      from: opts.from,
      to: AGENT_ADDRESS,
      content: "Hello agent",
      messageId: opts.messageId,
      interchangeType: "conversation.message",
      ...(opts.references !== undefined ? { references: opts.references } : {}),
      ...(opts.cc !== undefined ? { cc: opts.cc } : {}),
    });
    return { ...message, ref: { uid, mailbox: "INBOX" } };
  }

  // The stubbed inference advances on the harness clock, and the reply
  // drain that follows it runs on the real event loop, so both are pumped.
  // The loop carries no deadline: a state that never arrives is the lane
  // timeout's to report.
  async function pumpUntil(done: () => boolean): Promise<void> {
    while (!done()) {
      await inference.run();
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
  }

  // Two arrival events for one uid that overlap deliver and answer the
  // message once: the second comes before the first has marked it seen.
  test("overlapping arrival events for one message answer it once", async () => {
    inference.scenario.replyOnce("anthropic", { text: "answer for sam" });
    inference.scenario.replyOnce("anthropic", { text: "answer for alice" });
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      outboundEnv(transport, storage),
    );

    try {
      control.enqueue(
        951,
        storedMessage(951, {
          from: "sam@example.com",
          messageId: "<sam-9@example.com>",
        }),
      );
      control.fireExists(951);
      control.fireExists(951);
      // The drain sends replies in order, so once Alice's reply is out, a
      // second answer to Sam would already have gone out before it.
      control.enqueue(
        952,
        storedMessage(952, {
          from: "alice@example.com",
          messageId: "<alice-1@example.com>",
        }),
      );
      control.fireExists(952);
      await pumpUntil(() =>
        control
          .getSent()
          .some(
            (message) =>
              typeof message === "object" &&
              message !== null &&
              "to" in message &&
              message.to === "alice@example.com",
          ),
      );

      expect(control.getSent()).toMatchObject([
        { content: "answer for sam", to: "sam@example.com" },
        { content: "answer for alice", to: "alice@example.com" },
      ]);
    } finally {
      await harness.close();
    }
  });

  // The same flow on the in-memory mail transport rather than the mock: the
  // transport's own fetch carries the `\\Seen` mark the harness set. A copy
  // of the read message back into the INBOX keeps its flags and arrives as a
  // new uid, and the harness does not answer it again.
  test("a passthrough sender on the in-memory transport gets one reply", async () => {
    inference.scenario.replyOnce("anthropic", { text: "answer for alice" });
    inference.scenario.replyOnce("anthropic", { text: "answer for sam" });
    inference.scenario.replyOnce("anthropic", { text: "second answer" });
    const mail = createInMemoryTransport();
    for (const address of [
      AGENT_ADDRESS,
      "alice@example.com",
      "sam@example.com",
    ]) {
      mail.register(address, createEd25519Crypto(await generateKeyPair()));
    }
    const agentTransport = mail.getTransportFor(AGENT_ADDRESS);
    const alice = mail.getTransportFor("alice@example.com");
    const sam = mail.getTransportFor("sam@example.com");
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      outboundEnv(agentTransport, storage),
    );
    async function inboxOf(transport: MessageTransport) {
      const refs = await transport.search("INBOX", {});
      return Promise.all(refs.map((ref) => transport.fetchFull(ref)));
    }
    async function pumpUntilInbox(
      transport: MessageTransport,
      count: number,
    ): Promise<InboundMessage[]> {
      let messages = await inboxOf(transport);
      while (messages.length < count) {
        await inference.run();
        await new Promise((resolve) => setTimeout(resolve, 0));
        messages = await inboxOf(transport);
      }
      return messages;
    }

    try {
      await alice.send({
        to: AGENT_ADDRESS,
        type: "conversation.message",
        content: "start",
        subject: "Thread",
      });
      const [aliceReply] = await pumpUntilInbox(alice, 1);
      await sam.send({
        to: AGENT_ADDRESS,
        type: "conversation.message",
        content: "side question",
        subject: "Side",
      });
      const [samReply] = await pumpUntilInbox(sam, 1);

      const seen = await agentTransport.search("INBOX", {
        hasFlags: ["\\Seen"],
      });
      expect(seen).toHaveLength(1);
      const [samMessage] = await inboxOf(agentTransport);
      expect(samReply?.headers.inReplyTo).toBe(samMessage?.headers.messageId);

      const [seenRef] = seen;
      if (seenRef === undefined) throw new Error("no seen message");
      await agentTransport.copy(seenRef, "Archive");
      const [archived] = await agentTransport.search("Archive", {});
      if (archived === undefined) throw new Error("no archived message");
      await agentTransport.copy(archived, "INBOX");

      // The drain sends replies in order, so once Alice's second reply is
      // out, a second answer to Sam would already have gone out before it.
      await alice.send({
        to: AGENT_ADDRESS,
        type: "conversation.message",
        content: "more",
        ...(aliceReply?.headers.messageId !== undefined
          ? {
              inReplyTo: aliceReply.headers.messageId,
              references: [aliceReply.headers.messageId],
            }
          : {}),
      });
      await pumpUntilInbox(alice, 2);

      expect((await inboxOf(sam)).map((m) => m.content)).toEqual([
        "answer for sam",
      ]);
    } finally {
      await harness.close();
    }
  });

  // A message the router rejects is delivered under a turn with no reply
  // target: its reply is dropped, and the message stays in the INBOX
  // marked seen. The drain sends replies in order, so once the next
  // message's reply is out, the rejected turn's reply was already handled.
  test("a router-rejected message gets no reply and stays seen", async () => {
    inference.scenario.replyOnce("anthropic", { text: "dropped answer" });
    inference.scenario.replyOnce("anthropic", { text: "answer for alice" });
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      outboundEnv(transport, storage),
    );
    const events: StreamEvent[] = [];
    const reader = (async () => {
      for await (const event of harness.stream()) events.push(event);
    })();

    try {
      const rejected = storedMessage(901, {
        from: "alice@example.com",
        messageId: "<bad-1@example.com>",
      });
      control.enqueue(901, {
        ...rejected,
        headers: { ...rejected.headers, from: "not an address" },
      });
      control.fireExists(901);
      await pumpUntil(() =>
        events.some((e) => e.type === "reactor.turn.ended"),
      );

      // A second arrival event for the rejected uid does not deliver it.
      control.fireExists(901);
      control.enqueue(
        902,
        storedMessage(902, {
          from: "alice@example.com",
          messageId: "<alice-1@example.com>",
        }),
      );
      control.fireExists(902);
      await pumpUntil(() => control.getSent().length === 1);

      expect(
        events.flatMap((e) =>
          e.type === "connector.reply" ? [e.data.content] : [],
        ),
      ).toEqual(["dropped answer", "answer for alice"]);
      expect(control.getSent()).toEqual([
        {
          content: "answer for alice",
          type: "conversation.message",
          to: "alice@example.com",
          cc: [],
          inReplyTo: "<alice-1@example.com>",
          references: ["<alice-1@example.com>"],
        },
      ]);
      expect(control.getFetchedUids()).toEqual([901, 901, 902]);
      expect(control.isPresent(901)).toBe(true);
      expect(control.getFlags(901)).toContain("\\Seen");
      const rejection = await logs.waitForRecord(
        "Connector router rejected message uid=901",
      );
      const turnId = /turn (\S+) has no reply target/.exec(
        rejection.message,
      )?.[1];
      expect(turnId).toBeDefined();
      await logs.waitForRecord(
        `Dropping connector reply: turn ${String(turnId)} has no reply target`,
      );
    } finally {
      await harness.close();
      await reader;
    }
  });

  // The reactor restores the connector thread in its first load, which runs
  // asynchronously at startup. Mail that arrives before that load ends must
  // still route against the restored thread.
  test("a continuation that arrives at startup continues the restored thread", async () => {
    inference.scenario.replyOnce("anthropic", { text: "answer for alice" });
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    storage.setConnectorState({
      threadRoot: "<root@example.com>",
      lastMessageId: "<alice-last@example.com>",
      replyTo: "alice@example.com",
      cc: [],
    });
    await storage.writeTurns([]);
    await storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      },
    });
    await storage.commit({
      message: "restored thread",
      cycle: emptyCycleRecord(),
    });

    const states: (ConnectorThreadState | null)[] = [];
    const harness = await createHarness(emptyDef(), {
      ...outboundEnv(transport, storage),
      onConnectorStateChanged: (state) => {
        states.push(state);
      },
    });

    try {
      control.enqueue(
        501,
        storedMessage(501, {
          from: "alice@example.com",
          messageId: "<alice-2@example.com>",
          references: ["<root@example.com>", "<alice-last@example.com>"],
        }),
      );
      control.fireExists(501);
      await pumpUntil(() => control.getSent().length === 1);

      expect(control.getSent()[0]).toMatchObject({
        content: "answer for alice",
        to: "alice@example.com",
        inReplyTo: "<alice-2@example.com>",
        references: [
          "<root@example.com>",
          "<alice-last@example.com>",
          "<alice-2@example.com>",
        ],
      });
      expect(control.isPresent(501)).toBe(false);
      expect(states.at(-1)).toMatchObject({
        threadRoot: "<root@example.com>",
        replyTo: "alice@example.com",
        lastMessageId: "<sent-1@test>",
      });
    } finally {
      await harness.close();
    }
  });

  // Each INBOX message gets its own turn, and the reply target of that turn
  // is fixed when the message is routed, so mail that arrives before the
  // agent answers does not redirect the answer.
  test("each reply goes to the message its turn answers", async () => {
    inference.scenario.replyOnce("anthropic", { text: "first answer" });
    inference.scenario.replyOnce("anthropic", { text: "answer for alice" });
    inference.scenario.replyOnce("anthropic", { text: "answer for pat" });
    inference.scenario.replyOnce("anthropic", { text: "answer for sam" });
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const states: (ConnectorThreadState | null)[] = [];
    const harness = await createHarness(emptyDef(), {
      ...outboundEnv(transport, storage),
      onConnectorStateChanged: (state) => {
        states.push(state);
      },
    });

    try {
      // Alice starts the thread and addresses Pat, so Pat is a participant.
      control.enqueue(
        401,
        storedMessage(401, {
          from: "alice@example.com",
          messageId: "<alice-1@example.com>",
          cc: ["pat@example.com"],
        }),
      );
      control.fireExists(401);
      await pumpUntil(() => control.getSent().length === 1);

      // Alice continues, then Pat continues and Sam, a stranger, writes, all
      // before the agent answers Alice.
      control.enqueue(
        402,
        storedMessage(402, {
          from: "alice@example.com",
          messageId: "<alice-2@example.com>",
          references: ["<alice-1@example.com>"],
        }),
      );
      control.enqueue(
        403,
        storedMessage(403, {
          from: "pat@example.com",
          messageId: "<pat-1@example.com>",
          references: ["<alice-1@example.com>"],
        }),
      );
      control.enqueue(
        404,
        storedMessage(404, {
          from: "sam@example.com",
          messageId: "<sam-1@example.com>",
        }),
      );
      control.fireExists(402);
      control.fireExists(403);
      control.fireExists(404);
      await pumpUntil(() => control.getSent().length === 4);

      expect(control.getSent().slice(1)).toEqual([
        {
          content: "answer for alice",
          type: "conversation.message",
          to: "alice@example.com",
          cc: [],
          inReplyTo: "<alice-2@example.com>",
          references: ["<alice-1@example.com>", "<alice-2@example.com>"],
        },
        {
          content: "answer for pat",
          type: "conversation.message",
          to: "pat@example.com",
          cc: ["alice@example.com"],
          inReplyTo: "<pat-1@example.com>",
          references: ["<alice-1@example.com>", "<pat-1@example.com>"],
        },
        {
          content: "answer for sam",
          type: "conversation.message",
          to: "sam@example.com",
          cc: [],
          inReplyTo: "<sam-1@example.com>",
          references: ["<sam-1@example.com>"],
        },
      ]);
      // Pat's message came after Alice's turn was bound, so Alice's late
      // answer does not become the thread's parent; Pat's answer does.
      expect(states.at(-1)).toMatchObject({
        replyTo: "pat@example.com",
        lastMessageId: "<sent-3@test>",
      });
      // Thread mail is consumed; Sam's passthrough stays, marked as read.
      expect(control.isPresent(402)).toBe(false);
      expect(control.isPresent(403)).toBe(false);
      expect(control.isPresent(404)).toBe(true);
      expect(control.getFlags(404)).toContain("\\Seen");
    } finally {
      await harness.close();
    }
  });

  // A restored thread answers only mail that continues it. Mail with no
  // thread headers is a passthrough: its sender gets a reply of their own,
  // and the restored thread does not move.
  test("mail with no thread headers after a restore gets its own reply", async () => {
    inference.scenario.replyOnce("anthropic", { text: "direct answer" });
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const restored: ConnectorThreadState = {
      threadRoot: "<root@example.com>",
      lastMessageId: "<alice-last@example.com>",
      replyTo: "alice@example.com",
      cc: [],
    };
    storage.setConnectorState(restored);
    await storage.writeTurns([]);
    await storage.writeMetadata({
      pendingOperations: [],
      tokenUsage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      },
    });
    await storage.commit({
      message: "restored thread",
      cycle: emptyCycleRecord(),
    });
    const states: (ConnectorThreadState | null)[] = [];
    const harness = await createHarness(emptyDef(), {
      ...outboundEnv(transport, storage),
      onConnectorStateChanged: (state) => {
        states.push(state);
      },
    });

    try {
      control.enqueue(
        601,
        storedMessage(601, {
          from: "alice@example.com",
          messageId: "<direct-1@example.com>",
        }),
      );
      control.fireExists(601);
      await pumpUntil(() => control.getSent().length === 1);

      expect(control.getSent()[0]).toEqual({
        content: "direct answer",
        type: "conversation.message",
        to: "alice@example.com",
        cc: [],
        inReplyTo: "<direct-1@example.com>",
        references: ["<direct-1@example.com>"],
      });
      expect(states).toEqual([restored]);
    } finally {
      await harness.close();
    }
  });

  // Mail the harness delivered and left in the INBOX is marked `\Seen`, so
  // an arrival event for it does not deliver and answer it again.
  test("mail already marked seen is not delivered again", async () => {
    inference.scenario.replyOnce("anthropic", { text: "answer for sam" });
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      outboundEnv(transport, storage),
    );

    try {
      control.enqueue(
        701,
        storedMessage(701, {
          from: "sam@example.com",
          messageId: "<sam-0@example.com>",
        }),
      );
      await transport.setFlags({ uid: 701, mailbox: "INBOX" }, ["\\Seen"]);
      control.enqueue(
        702,
        storedMessage(702, {
          from: "sam@example.com",
          messageId: "<sam-1@example.com>",
        }),
      );
      control.fireExists(701);
      control.fireExists(702);
      await pumpUntil(() => control.getSent().length === 1);

      expect(control.getSent()).toHaveLength(1);
      expect(control.getSent()[0]).toMatchObject({
        to: "sam@example.com",
        inReplyTo: "<sam-1@example.com>",
      });
    } finally {
      await harness.close();
    }
  });

  // An agent whose `charge_card` tool waits on an approval. The first
  // inference asks for the tool, and the second answers after the approval.
  function approvalAgent(
    transport: MessageTransport,
    storage: MailEnv["storage"],
    onConnectorStateChanged?: (state: ConnectorThreadState | null) => void,
  ): Promise<Harness> {
    const chargeTool = defineTool<BaseEnv>({
      id: "@intx-test/harness/charge_card",
      definitions: [{ name: "charge_card" }],
      factory: () => ({
        definitions: [
          {
            name: "charge_card",
            description: "Charge the card",
            inputSchema: { type: "object", properties: {} },
          },
        ],
        async run(call) {
          return { callId: call.id, content: "charged" };
        },
      }),
    });
    const def = defineAgent({
      id: "harness-approval-test",
      systemPrompt: "test",
      tools: [emptyMailFactory, chargeTool],
      capabilities: [],
      inference: {
        sources: [{ provider: SOURCE.provider, model: SOURCE.model }],
      },
    });
    return createHarness(def, {
      ...outboundEnv(transport, storage),
      authorize: async (resource) =>
        resource === "tool:charge_card"
          ? { effect: "ask", matchingGrants: [], resolvedBy: null }
          : { effect: "allow", matchingGrants: [], resolvedBy: null },
      ...(onConnectorStateChanged !== undefined
        ? { onConnectorStateChanged }
        : {}),
    });
  }

  function scriptCharge(): void {
    inference.scenario.replyOnce("anthropic", {
      toolCalls: [{ callId: "call-charge", name: "charge_card", args: {} }],
    });
    inference.scenario.replyOnce("anthropic", { text: "card charged" });
  }

  function collect(harness: Harness): {
    events: StreamEvent[];
    reader: Promise<void>;
  } {
    const events: StreamEvent[] = [];
    const reader = (async () => {
      for await (const event of harness.stream()) events.push(event);
    })();
    return { events, reader };
  }

  // Alice's message starts the thread, and its turn parks on the approval
  // gate. Returns the gate's correlation id.
  async function parkAliceTurn(
    control: MockTransportShape,
    events: StreamEvent[],
  ): Promise<string> {
    control.enqueue(
      801,
      storedMessage(801, {
        from: "alice@example.com",
        messageId: "<alice-1@example.com>",
      }),
    );
    control.fireExists(801);
    await pumpUntil(() =>
      events.some((e) => e.type === "reactor.gate.blocked"),
    );
    const blocked = events.find((e) => e.type === "reactor.gate.blocked");
    const correlationId =
      blocked?.type === "reactor.gate.blocked"
        ? blocked.data.correlationId
        : undefined;
    if (correlationId === undefined) {
      throw new Error("expected a gate with a correlation id");
    }
    return correlationId;
  }

  function deliverApproval(
    control: MockTransportShape,
    correlationId: string,
    from: { address: string; references?: string[] },
  ): void {
    const approval = createInboundMessage({
      from: from.address,
      to: AGENT_ADDRESS,
      content: JSON.stringify({ outcome: "approved" }),
      messageId: "<approval-1@example.com>",
      ...(from.references !== undefined ? { references: from.references } : {}),
      correlationId,
    });
    control.enqueue(802, {
      ...approval,
      ref: { uid: 802, mailbox: "INBOX" },
    });
    control.fireExists(802);
  }

  const ALICE_REPLY = {
    content: "card charged",
    type: "conversation.message",
    to: "alice@example.com",
    cc: [],
    inReplyTo: "<alice-1@example.com>",
    references: ["<alice-1@example.com>"],
  };

  // An approval decision that arrives as INBOX mail runs its own turn, which
  // joins the parked turn it decides. The parked turn's reply goes to the
  // target bound when its own mail arrived. The decision is thread mail that
  // came after that turn was bound, so the reply does not move the parent.
  test("a parked turn answers its own message after an approval arrives by mail", async () => {
    scriptCharge();
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const states: (ConnectorThreadState | null)[] = [];
    const harness = await approvalAgent(transport, storage, (state) => {
      states.push(state);
    });
    const { events, reader } = collect(harness);

    try {
      const correlationId = await parkAliceTurn(control, events);
      deliverApproval(control, correlationId, {
        address: "alice@example.com",
        references: ["<alice-1@example.com>"],
      });
      await pumpUntil(() => control.getSent().length === 1);

      expect(control.getSent()[0]).toEqual(ALICE_REPLY);
      expect(states.at(-1)?.lastMessageId).toBe("<approval-1@example.com>");
      expect(
        events.flatMap((e) =>
          e.type === "reactor.turn.ended" ? [e.data.outcome] : [],
        ),
      ).toEqual(["joined", "replied"]);
    } finally {
      await harness.close();
      await reader;
    }
  });

  // Park Alice's turn, stop the harness, and start a new one on the same
  // store. Returns the new harness, its transport control, and the gate's
  // correlation id.
  async function parkThenRestart(
    states: (ConnectorThreadState | null)[],
  ): Promise<{
    harness: Harness;
    control: MockTransportShape;
    events: StreamEvent[];
    reader: Promise<void>;
    correlationId: string;
  }> {
    const before = makeMockTransport();
    const parked = await approvalAgent(
      before.transport,
      await createIsogitStore(workDir),
    );
    const first = collect(parked);
    let correlationId: string;
    try {
      correlationId = await parkAliceTurn(before.control, first.events);
    } finally {
      await parked.close();
      await first.reader;
    }

    const after = makeMockTransport();
    const harness = await approvalAgent(
      after.transport,
      await createIsogitStore(workDir),
      (state) => {
        states.push(state);
      },
    );
    return {
      harness,
      control: after.control,
      correlationId,
      ...collect(harness),
    };
  }

  // The parked turn's target persists with the connector state, so the turn
  // answers its own message when an approval resumes it after a restart.
  // The approval is thread mail, so the reply does not move the parent.
  test("a parked turn answers its own message after a restart", async () => {
    scriptCharge();
    const states: (ConnectorThreadState | null)[] = [];
    const { harness, control, reader, correlationId } =
      await parkThenRestart(states);

    try {
      deliverApproval(control, correlationId, {
        address: "alice@example.com",
        references: ["<alice-1@example.com>"],
      });
      await pumpUntil(() => control.getSent().length === 1);

      expect(control.getSent()[0]).toEqual(ALICE_REPLY);
      expect(states.at(-1)?.lastMessageId).toBe("<approval-1@example.com>");
    } finally {
      await harness.close();
      await reader;
    }
  });

  // An approval from outside the thread does not change the thread state, so
  // the restored target is still current: the reply moves the thread's
  // parent as it would with no restart.
  test("a parked turn resumed after a restart by passthrough mail moves the thread parent", async () => {
    scriptCharge();
    const states: (ConnectorThreadState | null)[] = [];
    const { harness, control, reader, correlationId } =
      await parkThenRestart(states);

    try {
      deliverApproval(control, correlationId, {
        address: "approver@example.com",
      });
      await pumpUntil(() => control.getSent().length === 1);

      expect(control.getSent()[0]).toEqual(ALICE_REPLY);
      expect(states.at(-1)).toMatchObject({
        lastMessageId: "<sent-1@test>",
        lastReferences: ["<alice-1@example.com>"],
      });
    } finally {
      await harness.close();
      await reader;
    }
  });

  describe("createHarness own address", () => {
    // The connector router learns the agent's own address from the
    // harness, so mail to the agent does not list the agent among the
    // thread's addressed participants.
    test("leaves the agent's own address out of the thread's addressed participants", async () => {
      inference.scenario.replyOnce("anthropic", { text: "answer" });
      const { transport, control } = makeMockTransport();
      const storage = await createIsogitStore(workDir);
      const states: (ConnectorThreadState | null)[] = [];
      const harness = await createHarness(emptyDef(), {
        ...outboundEnv(transport, storage),
        onConnectorStateChanged: (state) => {
          states.push(state);
        },
      });

      try {
        control.enqueue(
          501,
          storedMessage(501, {
            from: "alice@example.com",
            messageId: "<alice-own@example.com>",
            cc: ["bob@example.com"],
          }),
        );
        control.fireExists(501);
        await pumpUntil(() => states.length > 0);

        expect(states[0]).toMatchObject({ addressed: ["bob@example.com"] });
      } finally {
        await harness.close();
      }
    });
  });
});

describe("bindAndDeliver", () => {
  function startDecision(router: ReturnType<typeof createConnectorRouter>) {
    return router.route(
      createInboundMessage({
        from: "alice@example.com",
        to: AGENT_ADDRESS,
        content: "hello",
        messageId: "<alice-1@example.com>",
      }),
    );
  }
  const message = createInboundMessage({
    from: "alice@example.com",
    to: AGENT_ADDRESS,
    content: "hello",
  });

  test("delivers the message under the bound turn", () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const delivered: (string | undefined)[] = [];

    bindAndDeliver(
      router,
      {
        deliver: (_message, opts) => {
          delivered.push(opts?.turnId);
        },
      },
      message,
      startDecision(router),
      "t1",
    );

    expect(delivered).toEqual(["t1"]);
    expect(router.hasTurn("t1")).toBe(true);
  });

  test("a delivery that throws releases the turn's target and rethrows", () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const closed = new Error("agent closed");

    expect(() => {
      bindAndDeliver(
        router,
        {
          deliver: () => {
            throw closed;
          },
        },
        message,
        startDecision(router),
        "t1",
      );
    }).toThrow(closed);
    expect(router.hasTurn("t1")).toBe(false);
  });
});

describe("createWrappedStorageOverrides dirty-bit gating", () => {
  // The boot-only restore fix pins the following invariant: the
  // wrapped storage's `load()` calls `connectorRouter.restore(...)`
  // only while no router commit has produced a state change. Once the
  // router emits a state change the harness flips its in-memory-state-
  // authoritative bit, and every subsequent `load()` returns the
  // delegate's payload unchanged without resetting the router's
  // in-memory snapshot. These tests pin the bit-gating directly so a
  // regression in the load() guard is caught without depending on the
  // full reactor cycle the end-to-end test exercises.

  const makeStubStorage = (
    connectorState: unknown,
    persisted: {
      turnReplyTargets?: TurnReplyTargets;
      pendingOperations?: PersistedPendingOperation[];
    } = {},
  ): {
    storage: MailEnv["storage"];
    loadCount: () => number;
    setConnectorStateCalls: () => unknown[];
    setTurnReplyTargetsCalls: () => TurnReplyTargets[];
  } => {
    let loads = 0;
    const setCalls: unknown[] = [];
    const setTargetsCalls: TurnReplyTargets[] = [];
    const stub = {
      async loadTurnReplyTargets() {
        return persisted.turnReplyTargets ?? {};
      },
      setTurnReplyTargets(targets: TurnReplyTargets) {
        setTargetsCalls.push(targets);
      },
      async load() {
        loads += 1;
        return {
          history: [],
          pendingOperations: persisted.pendingOperations ?? [],
          tokenUsage: { totalInputTokens: 0, totalOutputTokens: 0 },
          connectorState,
        };
      },
      setConnectorState(state: unknown) {
        setCalls.push(state);
      },
      async writeMetadata() {
        // No-op: the test does not exercise the persisted-write path.
      },
    };
    return {
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- partial mock; methods the override does not call are not implemented
      storage: stub as unknown as MailEnv["storage"],
      loadCount: () => loads,
      setConnectorStateCalls: () => setCalls,
      setTurnReplyTargetsCalls: () => setTargetsCalls,
    };
  };

  const stateFromDisk = {
    threadRoot: "<root-from-disk@test>",
    lastMessageId: "<last-from-disk@test>",
    replyTo: "alice@example.com",
    cc: [],
  };

  const stateFromRouter = {
    threadRoot: "<root-from-router@test>",
    lastMessageId: "<last-from-router@test>",
    replyTo: "alice@example.com",
    cc: [],
  };

  test("restores from disk while the bit is unset", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const { storage } = makeStubStorage(stateFromDisk);
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => false,
      () => undefined,
    );
    expect(router.snapshot()).toBeNull();
    await overrides.load();
    // Bit unset -> restore() was called, router now reflects disk.
    expect(router.snapshot()).toEqual(stateFromDisk);
  });

  test("does not restore from disk after the bit is set", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    router.restore(stateFromRouter);
    expect(router.snapshot()).toEqual(stateFromRouter);

    // Bit set: the in-memory router state is authoritative. The
    // override must NOT call restore() with the disk's stale payload.
    const bit = true;
    const { storage } = makeStubStorage(stateFromDisk);
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => bit,
      () => undefined,
    );
    await overrides.load();
    expect(router.snapshot()).toEqual(stateFromRouter);
  });

  test("respects the bit's live value across successive loads", async () => {
    // The harness reads the bit as a thunk every load, so a flip
    // between two loads must be observed. The first load restores
    // (bit=false). After the flip, the second load preserves the
    // router's then-current snapshot (bit=true). Asserts both halves
    // of the gating in a single closure so a single-direction read of
    // the bit (cached at construction time) would fail one of them.
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    let bit = false;
    const { storage, loadCount } = makeStubStorage(stateFromDisk);
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => bit,
      () => undefined,
    );

    // First load: bit unset, restore from disk.
    await overrides.load();
    expect(router.snapshot()).toEqual(stateFromDisk);
    expect(loadCount()).toBe(1);

    // Simulate a router commit setting in-memory state and flipping
    // the bit (this is the wiring the harness installs via
    // onStateChanged).
    router.restore(stateFromRouter);
    bit = true;

    // Second load: bit set, must NOT restore from disk.
    await overrides.load();
    expect(router.snapshot()).toEqual(stateFromRouter);
    expect(loadCount()).toBe(2);
  });

  test("reports a settled load after its restore", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const { storage } = makeStubStorage(stateFromDisk);
    const seen: unknown[] = [];
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => false,
      () => {
        seen.push(router.snapshot());
      },
    );
    await overrides.load();
    expect(seen).toEqual([stateFromDisk]);
  });

  test("reports a settled load when the delegate's load rejects", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const { storage } = makeStubStorage(stateFromDisk);
    storage.load = () => Promise.reject(new Error("load failed"));
    let settled = 0;
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => false,
      () => {
        settled += 1;
      },
    );
    await expect(overrides.load()).rejects.toThrow("load failed");
    expect(settled).toBe(1);
  });

  test("writeMetadata flushes the router's current snapshot through setConnectorState", async () => {
    // Independent of the gating, the writeMetadata override has to
    // forward the router's snapshot into the delegate store's
    // setConnectorState buffer so the next durable write picks it up.
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    router.restore(stateFromRouter);
    const { storage, setConnectorStateCalls } = makeStubStorage(null);
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => true,
      () => undefined,
    );
    await overrides.writeMetadata({
      pendingOperations: [],
      tokenUsage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      },
    });
    expect(setConnectorStateCalls()).toEqual([stateFromRouter]);
  });

  const ALICE_PARTS = { to: "alice@example.com", cc: [] };

  function pendingOperation(
    correlationId: string,
    fields: { turnId?: string; gated?: boolean },
  ): PersistedPendingOperation {
    return {
      correlationId,
      kind: "approval",
      registeredAt: 0,
      gateId: `gate-${correlationId}`,
      ...fields,
    };
  }

  test("the first load restores only the targets of turns the restart resumes", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const passthrough = { kind: "passthrough" as const, parts: ALICE_PARTS };
    const { storage } = makeStubStorage(stateFromDisk, {
      turnReplyTargets: {
        parked: { kind: "thread", parts: ALICE_PARTS, current: true },
        "legacy-gated": passthrough,
        ungated: passthrough,
        "in-flight": passthrough,
      },
      pendingOperations: [
        pendingOperation("c1", { turnId: "parked", gated: true }),
        pendingOperation("c2", { turnId: "legacy-gated" }),
        pendingOperation("c3", { turnId: "ungated", gated: false }),
        pendingOperation("c4", {}),
      ],
    });
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => false,
      () => undefined,
    );

    await overrides.load();

    expect(router.turnReplyTargets()).toEqual({
      parked: { kind: "thread", parts: ALICE_PARTS, current: true },
      "legacy-gated": passthrough,
    });
  });

  test("a turn id that names an inherited property restores no target", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const { storage } = makeStubStorage(stateFromDisk, {
      pendingOperations: [
        pendingOperation("c1", { turnId: "toString", gated: true }),
      ],
    });
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => false,
      () => undefined,
    );

    await overrides.load();

    expect(router.turnReplyTargets()).toEqual({});
  });

  test("a later load restores no targets", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    const { storage } = makeStubStorage(stateFromDisk, {
      turnReplyTargets: {
        parked: { kind: "passthrough", parts: null },
      },
      pendingOperations: [
        pendingOperation("c1", { turnId: "parked", gated: true }),
      ],
    });
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => false,
      () => undefined,
    );

    await overrides.load();
    router.releaseTurn("parked");
    await overrides.load();

    expect(router.turnReplyTargets()).toEqual({});
  });

  test("writeMetadata buffers the router's turn reply targets", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT_ADDRESS });
    router.restoreTurnReplyTargets({
      t1: { kind: "passthrough", parts: ALICE_PARTS },
    });
    const { storage, setTurnReplyTargetsCalls } = makeStubStorage(null);
    const overrides = createWrappedStorageOverrides(
      storage,
      router,
      () => true,
      () => undefined,
    );
    await overrides.writeMetadata({
      pendingOperations: [],
      tokenUsage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      },
    });
    expect(setTurnReplyTargetsCalls()).toEqual([
      { t1: { kind: "passthrough", parts: ALICE_PARTS } },
    ]);
  });
});

describe("defineMailTools", () => {
  test("produces a factory declaring transport and address requirements", () => {
    const factory = defineMailTools(
      () => ({
        definitions: [],
        async run(call) {
          return { callId: call.id, content: "" };
        },
      }),
      [],
    );
    expect(factory.id).toBe("@intx/harness/mail");
    expect(factory.requires).toContain("transport");
    expect(factory.requires).toContain("address");
  });
});

// ---------------------------------------------------------------------------
// Delivery pipeline -- the message reaches the reactor
// ---------------------------------------------------------------------------

// Director registry whose decide() records every `message.received`
// event and signals via the supplied counter. Used to assert that
// the harness's INBOX path actually surfaces the message into reactor
// decisions, not just into the fetch buffer.
function recordingDirectorRegistry(received: { count: number }) {
  const defined = defineDirector({
    id: "@intx-test/harness/delivery-probe",
    configSchema: type({}),
    factory: () => ({
      async decide(
        event: ReactorInboundEvent,
        _state: ReactorState,
        caps: ReactorCapabilities,
      ) {
        if (event.type === "message.received") {
          received.count += 1;
          return caps.done();
        }
        return caps.wait();
      },
    }),
  });
  return createDirectorRegistry({
    factories: [defined.factory],
    defaultId: defined.factory.id,
  });
}

function recordingDef() {
  return defineAgent({
    id: "harness-delivery-probe",
    systemPrompt: "test",
    tools: [emptyMailFactory],
    capabilities: [],
    inference: {
      sources: [{ provider: SOURCE.provider, model: SOURCE.model }],
    },
  });
}

describe("createHarness message delivery", () => {
  let workDir: string;

  beforeEach(() => {
    workDir = mkdtempSync(join(tmpdir(), "harness-delivery-"));
  });

  afterEach(() => {
    rmSync(workDir, { recursive: true, force: true });
  });

  test("a watch 'exists' event surfaces the message to the reactor", async () => {
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const received = { count: 0 };
    const env: MailEnv = {
      ...mailEnv({ workdir: workDir, storage, transport }),
      directors: recordingDirectorRegistry(received),
    };
    const harness = await createHarness(recordingDef(), env);

    try {
      const message = createInboundMessage({
        from: "alice@example.com",
        to: AGENT_ADDRESS,
        content: "Hello",
        interchangeType: "conversation.message",
      });
      const stored: InboundMessage = {
        ...message,
        ref: { uid: 7, mailbox: "INBOX" },
      };
      control.enqueue(7, stored);
      control.fireExists(7);

      const stream = harness.stream();
      await waitForReactorDone(stream);
      expect(received.count).toBe(1);
    } finally {
      await harness.close();
    }
  });

  test("non-'exists' watch events do not produce a fetch or delivery", async () => {
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const received = { count: 0 };
    const env: MailEnv = {
      ...mailEnv({ workdir: workDir, storage, transport }),
      directors: recordingDirectorRegistry(received),
    };
    const harness = await createHarness(recordingDef(), env);

    try {
      const message = createInboundMessage({
        from: "alice@example.com",
        to: AGENT_ADDRESS,
        content: "Hello",
        interchangeType: "conversation.message",
      });
      const stored: InboundMessage = {
        ...message,
        ref: { uid: 9, mailbox: "INBOX" },
      };
      control.enqueue(9, stored);

      // The harness's watch callback checks `event.type === "exists"`
      // and returns synchronously for anything else, so a non-exists
      // event queues no work at all. Fire one, then fire a real
      // `exists` for a different uid and wait for the fetch that one
      // does produce. The mock invokes its callbacks in order, so that
      // fetch is ordered after the non-exists callback returned: had
      // the guard let the expunged event through, uid 8 would already
      // be in the fetch record by then.
      control.fire({ type: "expunged", uid: 8 });
      control.fire({ type: "exists", uid: 9 });

      await waitUntil(() => control.getFetchedUids().length > 0);
      expect(control.getFetchedUids()).toEqual([9]);

      await waitUntil(() => received.count >= 1);
      expect(received.count).toBe(1);
    } finally {
      await harness.close();
    }
  });

  test("a message that cannot be fetched is flagged and left in the INBOX", async () => {
    // A fetch throws on an envelope the sender chose, and also on a uid a
    // concurrent expunge removed and on a faulting read. Consuming the message
    // here would hand a peer the power to delete its own mail out of the INBOX
    // by malforming a header, so the message stays and carries the reason.
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const received = { count: 0 };
    const env: MailEnv = {
      ...mailEnv({ workdir: workDir, storage, transport }),
      directors: recordingDirectorRegistry(received),
    };
    const harness = await createHarness(recordingDef(), env);

    try {
      control.enqueueUnfetchable(13);
      control.fireExists(13);

      await waitUntil(() =>
        control.getFlags(13).includes(MAIL_FETCH_FAILED_FLAG),
      );

      // The flag write is the last act of the failure path, so once it lands
      // the decision about the message is made: it was not marked `\Deleted`
      // and it is still in the mailbox.
      expect(control.getFlags(13)).not.toContain("\\Deleted");
      expect(control.isPresent(13)).toBe(true);

      // The delivery of a message the harness can handle is the fence for
      // the negative: `agent.deliver` runs before `consumeFromInbox` on the
      // delivered path, so a count of one after uid 14 lands proves uid 13
      // reached the reactor not at all.
      const message = createInboundMessage({
        from: "alice@example.com",
        to: AGENT_ADDRESS,
        content: "Hello",
        interchangeType: "conversation.message",
      });
      control.enqueue(14, { ...message, ref: { uid: 14, mailbox: "INBOX" } });
      control.fireExists(14);

      await waitUntil(() => received.count >= 1);
      expect(received.count).toBe(1);
    } finally {
      await harness.close();
    }
  });

  test("a flagged message is not fetched again when its arrival replays", async () => {
    // Preserving the message cannot mean retrying it forever. A transport that
    // replays `exists` -- on reconnect, or on a fresh watch over a mailbox that
    // still holds the message -- would otherwise drive the same failing fetch
    // for as long as the message sits there.
    const { transport, control } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const received = { count: 0 };
    const env: MailEnv = {
      ...mailEnv({ workdir: workDir, storage, transport }),
      directors: recordingDirectorRegistry(received),
    };
    const harness = await createHarness(recordingDef(), env);

    try {
      control.enqueueUnfetchable(21);
      control.fireExists(21);
      await waitUntil(() =>
        control.getFlags(21).includes(MAIL_FETCH_FAILED_FLAG),
      );

      const message = createInboundMessage({
        from: "alice@example.com",
        to: AGENT_ADDRESS,
        content: "Hello",
        interchangeType: "conversation.message",
      });
      control.enqueue(22, { ...message, ref: { uid: 22, mailbox: "INBOX" } });

      // The mock invokes its callbacks in order and each arrival consults the
      // keyword before anything else, so uid 21's replay has finished its
      // flag query by the time uid 22's fetch is recorded. Uid 21 appearing
      // once in the record is therefore the skip.
      control.fireExists(21);
      control.fireExists(22);

      await waitUntil(() => control.getFetchedUids().includes(22));
      expect(control.getFetchedUids()).toEqual([21, 22]);
      expect(control.isPresent(21)).toBe(true);
    } finally {
      await harness.close();
    }
  });
});

// ---------------------------------------------------------------------------
// blobReader -- pass-through to the wrapped store
// ---------------------------------------------------------------------------

describe("createHarness blobReader", () => {
  let workDir: string;

  beforeEach(() => {
    workDir = mkdtempSync(join(tmpdir(), "harness-blob-"));
  });

  afterEach(() => {
    rmSync(workDir, { recursive: true, force: true });
  });

  test("resolves a tool-output URI through the wrapped context store", async () => {
    const { transport } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    await storage.writeBlob(
      "abc123",
      new TextEncoder().encode("spilled bytes"),
    );
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    try {
      const bytes = await harness.blobReader.read("tool-output:///abc123");
      expect(new TextDecoder().decode(bytes)).toBe("spilled bytes");
    } finally {
      await harness.close();
    }
  });

  test("throws when the underlying store has no matching blob", async () => {
    const { transport } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    try {
      let thrown: Error | undefined;
      try {
        await harness.blobReader.read("tool-output:///missing");
      } catch (cause) {
        thrown = cause instanceof Error ? cause : new Error(String(cause));
      }
      expect(thrown?.message).toContain("Blob not found");
    } finally {
      await harness.close();
    }
  });

  test("rejects malformed URIs without touching the store", async () => {
    const { transport } = makeMockTransport();
    const storage = await createIsogitStore(workDir);
    let readCount = 0;
    const originalReadBlob = storage.readBlob.bind(storage);
    storage.readBlob = async (key, signal) => {
      readCount += 1;
      return originalReadBlob(key, signal);
    };
    const harness = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport }),
    );
    try {
      let thrown: Error | undefined;
      try {
        await harness.blobReader.read("file:///abc");
      } catch (cause) {
        thrown = cause instanceof Error ? cause : new Error(String(cause));
      }
      expect(thrown?.message).toContain("invalid tool-output URI scheme");
      expect(readCount).toBe(0);
    } finally {
      await harness.close();
    }
  });
});

// ---------------------------------------------------------------------------
// Workdir lock -- second createHarness on the same workdir is rejected
// ---------------------------------------------------------------------------

describe("createHarness workdir lock", () => {
  let workDir: string;

  beforeEach(() => {
    workDir = mkdtempSync(join(tmpdir(), "harness-lock-"));
  });

  afterEach(() => {
    rmSync(workDir, { recursive: true, force: true });
  });

  test("rejects a second instance on the same workdir", async () => {
    const { transport: transportA } = makeMockTransport();
    const { transport: transportB } = makeMockTransport();
    const storage = await createIsogitStore(workDir);

    const first = await createHarness(
      emptyDef(),
      mailEnv({ workdir: workDir, storage, transport: transportA }),
    );

    try {
      let thrown: unknown;
      try {
        await createHarness(
          emptyDef(),
          mailEnv({ workdir: workDir, storage, transport: transportB }),
        );
      } catch (cause) {
        thrown = cause;
      }
      expect(thrown).toBeInstanceOf(AgentContextLockError);
    } finally {
      await first.close();
    }
  });
});

describe("createHarness reactor-once", () => {
  // The composition-layer cross-check for the @intx/agent fixture
  // suite: `createHarness(def, env)` must wrap the reactor exactly
  // once per instantiation, the same invariant the planner.test.ts
  // and mail.test.ts fixtures pin on the agent-only path. The
  // mail-fixture docstring at packages/agent/src/internal-fixtures/
  // mail.test.ts:11-15 promises this assertion lives here so the
  // agent package does not have to import @intx/harness (which would
  // cycle the workspace dependency).
  //
  // The reactor count is a precise proxy for "the reactor assembly
  // is wrapped exactly once": each createAgent (and therefore each
  // createHarness, which delegates to it) resolves the director
  // through the registry, calls the resolved factory once, and
  // feeds the resulting director into createReactorAssembly.

  test("invokes the director factory exactly once per instantiation", async () => {
    let factoryCallCount = 0;
    const countingDefault = defineDirector({
      id: "@intx-harness-test/reactor-once/counting-default",
      configSchema: type({}),
      factory: (_config, env, agent) => {
        factoryCallCount += 1;
        return defaultDirectorFactory({}, env, agent);
      },
    });
    const directors = createDirectorRegistry({
      factories: [countingDefault.factory],
      defaultId: countingDefault.factory.id,
    });

    const workdir = mkdtempSync(join(tmpdir(), "harness-reactor-once-"));
    try {
      const { transport } = makeMockTransport();
      const storage = await createIsogitStore(workdir);
      const harness = await createHarness(emptyDef(), {
        ...mailEnv({ workdir, storage, transport }),
        directors,
      });
      try {
        expect(factoryCallCount).toBe(1);
      } finally {
        await harness.close();
      }
    } finally {
      rmSync(workdir, { recursive: true, force: true });
    }
  });
});
