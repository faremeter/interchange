// Unit tests for the connector reply drain. The drain is exercised
// against a plain async stream, a real connector router for the per-turn
// reply targets, and a stub send -- no full agent or transport -- so the
// contract (one send per connector.reply, composed from the target of its
// turn, serialized ordering, a released target at the turn's end, and a
// surfaced send failure) is asserted in isolation.

import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  test,
} from "bun:test";

import type { InferenceEvent } from "@intx/types/inference-events";
import type {
  InboundMessage,
  OutboundMessage,
  SendReceipt,
} from "@intx/types/mail-transport";

import { createLogCapture } from "@intx/log/testing";
import { createInboundMessage } from "@intx/mime";

import {
  createConnectorRouter,
  type ConnectorReplyParts,
  type ConnectorRouter,
} from "./connector-router";
import { driveConnectorReplies, sendConnectorReply } from "./reply-drain";

const AGENT = "agent@example.com";

function replyEvent(
  seq: number,
  content: string,
  turnId?: string,
): InferenceEvent {
  return {
    type: "connector.reply",
    seq,
    data: { content, ...(turnId !== undefined ? { turnId } : {}) },
  };
}

function endEvent(seq: number, turnId: string): InferenceEvent {
  return {
    type: "reactor.turn.ended",
    seq,
    data: { turnId, outcome: "replied" },
  };
}

// A non-reply event the drain must ignore. `reactor.start` carries an empty
// data object, so it is the cheapest event to interleave.
function noiseEvent(seq: number): InferenceEvent {
  return { type: "reactor.start", seq, data: {} };
}

async function* streamOf(
  events: InferenceEvent[],
): AsyncGenerator<InferenceEvent> {
  for (const event of events) {
    yield event;
    // Yield to the microtask queue between events so the drain's reply chain
    // has a chance to interleave, matching the real agent stream's async
    // delivery.
    await Promise.resolve();
  }
}

function mail(opts: {
  from: string;
  messageId: string;
  references?: string[];
}): InboundMessage {
  return createInboundMessage({
    from: opts.from,
    to: [AGENT],
    content: "hello",
    messageId: opts.messageId,
    ...(opts.references !== undefined ? { references: opts.references } : {}),
  });
}

// A router with turn `t1` bound to alice's thread-starting message.
function routerWithAliceTurn(): ConnectorRouter {
  const router = createConnectorRouter({ ownAddress: AGENT });
  router.bindTurn(
    "t1",
    router.route(
      mail({
        from: "alice@example.com",
        messageId: "<alice-1@example.com>",
        references: ["<earlier@example.com>"],
      }),
    ),
  );
  return router;
}

// A send that records each message and acks it with `<sent-N@example.com>`.
function recordingSend(sent: OutboundMessage[]) {
  return async (message: OutboundMessage): Promise<SendReceipt> => {
    sent.push(message);
    return {
      messageId: `<sent-${String(sent.length)}@example.com>`,
      status: "delivered",
    };
  };
}

describe("driveConnectorReplies", () => {
  const logs = createLogCapture();
  beforeAll(logs.install);
  afterAll(logs.restore);
  beforeEach(logs.reset);

  test("sends one reply per connector.reply, composed from its turn's target", async () => {
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([
        noiseEvent(1),
        replyEvent(2, "the reply body", "t1"),
        noiseEvent(3),
      ]),
      turns: router,
      send: recordingSend(sent),
    });
    await drain.done;

    expect(sent).toEqual([
      {
        to: "alice@example.com",
        cc: [],
        inReplyTo: "<alice-1@example.com>",
        references: ["<earlier@example.com>", "<alice-1@example.com>"],
        content: "the reply body",
        type: "conversation.message",
      },
    ]);
    expect(router.snapshot()?.lastMessageId).toBe("<sent-1@example.com>");
  });

  test("a turn's replies go to its own target when other mail arrived after it", async () => {
    const router = routerWithAliceTurn();
    router.bindTurn(
      "t2",
      router.route(
        mail({
          from: "mallory@example.com",
          messageId: "<mallory-1@example.com>",
        }),
      ),
    );
    const sent: OutboundMessage[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([
        replyEvent(1, "for alice", "t1"),
        replyEvent(2, "for mallory", "t2"),
      ]),
      turns: router,
      send: recordingSend(sent),
    });
    await drain.done;

    expect(sent.map((m) => [m.content, m.to, m.inReplyTo])).toEqual([
      ["for alice", "alice@example.com", "<alice-1@example.com>"],
      ["for mallory", "mallory@example.com", "<mallory-1@example.com>"],
    ]);
  });

  test("a turn's second reply threads under its first", async () => {
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([
        replyEvent(1, "first", "t1"),
        replyEvent(2, "second", "t1"),
      ]),
      turns: router,
      send: recordingSend(sent),
    });
    await drain.done;

    expect(sent[1]?.inReplyTo).toBe("<sent-1@example.com>");
    expect(sent[1]?.references).toEqual([
      "<earlier@example.com>",
      "<alice-1@example.com>",
      "<sent-1@example.com>",
    ]);
  });

  test("drops a reply that names no turn or a turn with no target", async () => {
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];
    const failures: unknown[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([
        replyEvent(1, "no turn"),
        replyEvent(2, "unknown turn", "never-bound"),
      ]),
      turns: router,
      send: recordingSend(sent),
      onSendFailed: (failure) => {
        failures.push(failure);
      },
    });
    await drain.done;

    expect(sent).toEqual([]);
    expect(failures).toEqual([]);
    expect(router.hasTurn("t1")).toBe(true);
    await logs.waitForRecord("Dropping connector reply: it names no turn");
    await logs.waitForRecord(
      "Dropping connector reply: turn never-bound has no reply target",
    );
  });

  test("a turn's end releases its target after the replies it emitted", async () => {
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([
        replyEvent(1, "before the end", "t1"),
        endEvent(2, "t1"),
        replyEvent(3, "after the end", "t1"),
      ]),
      turns: router,
      send: recordingSend(sent),
    });
    await drain.done;

    expect(sent.map((m) => m.content)).toEqual(["before the end"]);
    expect(router.hasTurn("t1")).toBe(false);
  });

  test("drops a reply whose target has no address without a send or a failure", async () => {
    const router = createConnectorRouter({ ownAddress: AGENT });
    router.bindTurn(
      "t1",
      router.route({
        ref: { uid: 7, mailbox: "INBOX" },
        headers: {
          to: [AGENT],
          date: new Date().toISOString(),
          messageId: "<anon@example.com>",
        },
        flags: [],
        content: "x",
        signatureStatus: "missing",
      }),
    );
    const sent: OutboundMessage[] = [];
    const failures: unknown[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([replyEvent(1, "no one to answer", "t1")]),
      turns: router,
      send: recordingSend(sent),
      onSendFailed: (failure) => {
        failures.push(failure);
      },
    });
    await drain.done;

    expect(sent).toEqual([]);
    expect(failures).toEqual([]);
  });

  test("serializes replies so each composes after the previous one is recorded", async () => {
    // If the drain did not serialize compose -> send -> onReplySent, the
    // second reply would compose before the first's receipt threads it.
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([
        replyEvent(1, "first", "t1"),
        replyEvent(2, "second", "t1"),
      ]),
      turns: router,
      send: recordingSend(sent),
    });
    await drain.done;

    expect(sent.map((m) => m.inReplyTo)).toEqual([
      "<alice-1@example.com>",
      "<sent-1@example.com>",
    ]);
  });

  test("surfaces a send failure and leaves the thread unadvanced", async () => {
    const router = routerWithAliceTurn();
    const sentinel = new Error("outbound bridge rejected the send");
    const failures: unknown[] = [];

    const drain = driveConnectorReplies({
      stream: streamOf([replyEvent(1, "will fail", "t1")]),
      turns: router,
      send: async () => {
        throw sentinel;
      },
      onSendFailed: (failure) => {
        failures.push(failure);
      },
    });
    await drain.done;

    expect(failures).toEqual([{ phase: "send", cause: sentinel }]);
    expect(router.snapshot()?.lastMessageId).toBe("<alice-1@example.com>");
  });

  test("does not let a send failure reject the done promise", async () => {
    // The drain must keep running past a per-reply failure: `done` resolves,
    // and a later reply still sends. A rejecting `done` would take down the
    // caller that awaits it on teardown.
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];
    let failCount = 0;

    const drain = driveConnectorReplies({
      stream: streamOf([
        replyEvent(1, "boom", "t1"),
        replyEvent(2, "ok", "t1"),
      ]),
      turns: router,
      send: async (message) => {
        if (message.content === "boom") {
          failCount += 1;
          throw new Error("first send fails");
        }
        sent.push(message);
        return { messageId: "<child@example.com>", status: "delivered" };
      },
    });

    await expect(drain.done).resolves.toBeUndefined();
    expect(failCount).toBe(1);
    expect(sent.map((m) => m.content)).toEqual(["ok"]);
  });

  test("stop() halts the loop before the next event's reply", async () => {
    // `stop()` is the cooperative early exit a teardown uses before the
    // stream ends on its own. After it is set, the loop breaks at the next
    // event rather than sending its reply.
    const router = routerWithAliceTurn();
    const sent: OutboundMessage[] = [];
    let stopHandle: (() => void) | null = null;

    async function* controlledStream(): AsyncGenerator<InferenceEvent> {
      yield replyEvent(1, "first", "t1");
      await Promise.resolve();
      // Stop before the second reply is observed.
      stopHandle?.();
      yield replyEvent(2, "second", "t1");
    }

    const drain = driveConnectorReplies({
      stream: controlledStream(),
      turns: router,
      send: recordingSend(sent),
    });
    stopHandle = drain.stop;
    await drain.done;

    expect(sent.map((m) => m.content)).toEqual(["first"]);
  });
});

describe("sendConnectorReply", () => {
  const PARTS: ConnectorReplyParts = {
    to: "alice@example.com",
    cc: [],
    inReplyTo: "<parent@interchange>",
    references: ["<root@interchange>", "<parent@interchange>"],
  };
  const RECEIPT: SendReceipt = {
    messageId: "<child@interchange>",
    status: "delivered",
  };

  test("reports an empty chain for parts that carry no References", async () => {
    const sent: OutboundMessage[] = [];
    const reported: (readonly string[])[] = [];

    const settlement = await sendConnectorReply(
      {
        composeReply: () => ({ to: "alice@example.com", cc: [] }),
        send: async (message) => {
          sent.push(message);
          return RECEIPT;
        },
        onReplySent: (_receipt, references) => {
          reported.push(references);
        },
      },
      "no ancestor",
    );

    expect(settlement).toEqual({ ok: true, receipt: RECEIPT });
    expect(sent[0]?.references).toBeUndefined();
    expect(reported).toEqual([[]]);
  });

  test("sends the reply and reports the receipt and References", async () => {
    const sent: OutboundMessage[] = [];
    const reported: [SendReceipt, readonly string[]][] = [];

    const settlement = await sendConnectorReply(
      {
        composeReply: () => PARTS,
        send: async (message) => {
          sent.push(message);
          return RECEIPT;
        },
        onReplySent: (receipt, references) => {
          reported.push([receipt, references]);
        },
      },
      "the reply body",
    );

    expect(settlement).toEqual({ ok: true, receipt: RECEIPT });
    expect(sent).toEqual([
      { ...PARTS, content: "the reply body", type: "conversation.message" },
    ]);
    expect(reported).toEqual([
      [RECEIPT, ["<root@interchange>", "<parent@interchange>"]],
    ]);
  });

  test("a reply with no recipient settles with no receipt and no send", async () => {
    let sendCalled = false;
    let onReplySentCalled = false;

    const settlement = await sendConnectorReply(
      {
        composeReply: () => null,
        send: async () => {
          sendCalled = true;
          return RECEIPT;
        },
        onReplySent: () => {
          onReplySentCalled = true;
        },
      },
      "no one to answer",
    );

    expect(settlement).toEqual({ ok: true, receipt: null });
    expect(sendCalled).toBe(false);
    expect(onReplySentCalled).toBe(false);
  });

  test("a compose failure settles in the compose phase without a send", async () => {
    const sentinel = new Error("no thread");
    let sendCalled = false;

    const settlement = await sendConnectorReply(
      {
        composeReply: () => {
          throw sentinel;
        },
        send: async () => {
          sendCalled = true;
          return RECEIPT;
        },
        onReplySent: () => undefined,
      },
      "reply",
    );

    expect(settlement).toEqual({
      ok: false,
      phase: "compose",
      cause: sentinel,
    });
    expect(sendCalled).toBe(false);
  });

  test("a send failure settles in the send phase without onReplySent", async () => {
    const sentinel = new Error("bridge rejected the send");
    let onReplySentCalled = false;

    const settlement = await sendConnectorReply(
      {
        composeReply: () => PARTS,
        send: async () => {
          throw sentinel;
        },
        onReplySent: () => {
          onReplySentCalled = true;
        },
      },
      "reply",
    );

    expect(settlement).toEqual({ ok: false, phase: "send", cause: sentinel });
    expect(onReplySentCalled).toBe(false);
  });

  test("an onReplySent failure after the send settles in the persist phase", async () => {
    const sentinel = new Error("metadata write failed");
    const sent: OutboundMessage[] = [];

    const settlement = await sendConnectorReply(
      {
        composeReply: () => PARTS,
        send: async (message) => {
          sent.push(message);
          return RECEIPT;
        },
        onReplySent: async () => {
          throw sentinel;
        },
      },
      "reply",
    );

    expect(settlement).toEqual({
      ok: false,
      phase: "persist",
      cause: sentinel,
    });
    expect(sent.length).toBe(1);
  });
});
