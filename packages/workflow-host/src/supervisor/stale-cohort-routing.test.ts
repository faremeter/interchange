// Stale-cohort routing pinch-point verification.
//
// The supervisor's `pumpUpstreamControl` closes over the cohort
// broadcaster captured at pump-start time, NOT a broadcaster resolved
// dynamically per `terminal.event`. During a recycle, the supervisor
// mints a fresh broadcaster for the new cohort and disposes the old
// one. A `terminal.event` frame the OLD child emitted before its kill
// landed sits in the OLD iterator's buffer; when the OLD pump
// eventually consumes it, the notify routes to the OLD cohort's (now
// disposed) broadcaster, whose `notify` is a no-op — so the frame does
// NOT fan out to the NEW cohort's listeners.
//
// The realistic scenario:
//   - A run is in-flight on cohort A under the stable runId (the
//     deployment mail address, the stable id of its one top-level run).
//   - Cohort A crashes mid-run before markConsumed → recycle.
//   - The processing/ entry is replayed back to inbox/.
//   - Cohort B dispatches the fresh mail under that same stable runId
//     and subscribes cohort B's broadcaster for it.
//   - Meanwhile, cohort A's iterator still has a buffered
//     `terminal.event` for the stable runId from the previous
//     incarnation.
//   - The OLD pump dequeues the buffered frame and calls
//     `notify(runId, staleEvent)` on cohort A's captured broadcaster,
//     which is disposed, so the notify drops. Cohort B's listener is
//     NOT settled early.
//   - Cohort B's markConsumed stays gated on `waitForRunTerminalOrPark`
//     and does not fire until cohort B emits the run's real terminal
//     event.

import { describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import { base64Encode, hexEncode } from "@intx/types";
import { deriveDeliveryKey } from "@intx/types/message-id";
import { claimCheckIdentity } from "@intx/hub-sessions";
import type { RepoId, RepoStore } from "@intx/hub-sessions";
import {
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  createMockMailBus,
  createChangeNotifier,
  readPayloadsOfType,
  waitForTriggerFireRunIds,
  waitForUpstreamPayload,
  waitForUpstreamPayloads,
  sendDefinition,
  TEST_DEFINITION_HASH,
  inboundDelivery,
} from "@intx/workflow-host/testing";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";

import type { DrainTimeoutAccumulatorFactory } from "./drain-timeout";
import {
  createWorkflowSupervisor,
  type InboxPrimitives,
  type SignedPayload,
  type SubprocessHandle,
  type SubprocessSpawner,
  type WorkflowSupervisorBindings,
} from "./index";
import { createControlChannelSender } from "../ipc/index";
import { seedStepGrants, seededOnRunStart } from "./step-grants.test-helpers";

async function makeTempDir(prefix: string): Promise<string> {
  return fs.mkdtemp(path.join(os.tmpdir(), prefix));
}

function createStubRepoStore(
  baseDir: string,
  onWrite?: (
    opts: Parameters<RepoStore["writeTreeDelta"]>[3],
  ) => void | Promise<void>,
): RepoStore {
  const stub: Partial<RepoStore> = {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(repoId: RepoId): string {
      return path.join(baseDir, repoId.kind, repoId.id);
    },
    async writeTreePreservingPrefix() {
      return { commitSha: "deadbeefcafef00d", newlyTerminalRuns: [] };
    },
    async writeTreeDelta(_principal, _repoId, _ref, opts) {
      await onWrite?.(opts);
      return { commitSha: "deadbeefcafef00d", newlyTerminalRuns: [] };
    },
    // Its writes land nowhere, so it holds no history.
    openCommittedReads: async () => null,
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; missing methods surface as a precise failure via the proxy
  return new Proxy(stub as RepoStore, {
    get(t, p, r) {
      const v = Reflect.get(t, p, r);
      if (v !== undefined) return v;
      return () => {
        throw new Error(`stub: ${String(p)}`);
      };
    },
  });
}

function createMemoryInbox(): InboxPrimitives & {
  seedProcessing: (
    address: string,
    messageId: string,
    receivedAt: number,
  ) => void;
} {
  type E = {
    messageId: string;
    authenticatedSender?: string;
    deliveryKey?: string;
    receivedAt: number;
    rawMessage?: string;
  };
  const st = new Map<
    string,
    {
      inbox: Map<string, E>;
      processing: Map<string, E>;
      consumed: Map<string, E>;
    }
  >();
  function get(a: string) {
    let e = st.get(a);
    if (e === undefined) {
      e = { inbox: new Map(), processing: new Map(), consumed: new Map() };
      st.set(a, e);
    }
    return e;
  }
  function k(r: number, m: string): string {
    return `${String(r)}-${m}`;
  }
  return {
    async enqueueInbox(_s, _p, _r, args) {
      const s = get(args.address);
      const deliveryKey = await deriveDeliveryKey(
        args.authenticatedSender,
        args.messageId,
      );
      const key = k(args.receivedAt, deliveryKey);
      const env: E = {
        messageId: args.messageId,
        authenticatedSender: args.authenticatedSender,
        deliveryKey,
        receivedAt: args.receivedAt,
        ...(args.rawMessage !== undefined
          ? { rawMessage: args.rawMessage }
          : {}),
      };
      s.inbox.set(key, env);
      return {
        outcome: "enqueued",
        commitSha: "memory",
        inboxKey: key,
        envelope: {
          messageId: args.messageId,
          authenticatedSender: args.authenticatedSender,
          deliveryKey,
          receivedAt: args.receivedAt,
          address: args.address,
        },
      };
    },
    async dequeueToProcessing(_s, _p, _r, address) {
      const s = get(address);
      const sorted = [...s.inbox.entries()].sort(
        ([, a], [, b]) => a.receivedAt - b.receivedAt,
      );
      const head = sorted[0];
      if (head === undefined) return null;
      const [key, env] = head;
      s.inbox.delete(key);
      s.processing.set(key, env);
      return {
        commitSha: "memory",
        key,
        envelope: {
          messageId: env.messageId,
          ...(env.authenticatedSender !== undefined
            ? { authenticatedSender: env.authenticatedSender }
            : {}),
          ...(env.deliveryKey !== undefined
            ? { deliveryKey: env.deliveryKey }
            : {}),
          receivedAt: env.receivedAt,
          address,
          ...(env.rawMessage !== undefined
            ? { rawMessage: env.rawMessage }
            : {}),
        },
      };
    },
    async markConsumed(_s, _p, _r, args) {
      const s = get(args.address);
      for (const [key, value] of s.processing) {
        if (claimCheckIdentity(value) === args.identity) {
          s.processing.delete(key);
          s.consumed.set(args.identity, value);
          return {
            commitSha: "memory",
            envelope: {
              messageId: value.messageId,
              ...(value.authenticatedSender !== undefined
                ? { authenticatedSender: value.authenticatedSender }
                : {}),
              ...(value.deliveryKey !== undefined
                ? { deliveryKey: value.deliveryKey }
                : {}),
              receivedAt: value.receivedAt,
              address: args.address,
              runId: args.runId,
              consumedAt: args.consumedAt,
            },
            watermark: 0,
            prunedIdentities: [],
          };
        }
      }
      throw new Error("processing not found");
    },
    async hasInboxEntries(_s, _p, _r, address) {
      return get(address).inbox.size > 0;
    },
    async replayProcessingToInbox(_s, _p, _r, address) {
      const s = get(address);
      for (const [key, value] of s.processing) {
        s.inbox.set(key, value);
      }
      s.processing.clear();
      return { commitSha: "memory", replayedKeys: [], retainedIdentities: [] };
    },
    seedProcessing(address, messageId, receivedAt) {
      const s = get(address);
      const key = k(receivedAt, messageId);
      s.processing.set(key, {
        messageId,
        receivedAt,
        rawMessage: base64Encode(
          new TextEncoder().encode(`Message-ID: ${messageId}\r\n\r\nbody`),
        ),
      });
    },
  };
}

type FakeChild = {
  pid: number;
  channelId: string | undefined;
  s2c: ReturnType<typeof createMemoryNdjsonStream>;
  c2s: ReturnType<typeof createMemoryNdjsonStream>;
  events: ReturnType<typeof createMemoryFrameStream>;
  resolveExit: ((c: number) => void) | undefined;
  exited: Promise<number>;
  killSignals: string[];
  closeOnKill: boolean;
};

function createSpawnTracker() {
  const children: FakeChild[] = [];
  // Reports each spawn so a test can wait for the child rather than re-read
  // the array on a timer.
  const spawnChanges = createChangeNotifier();
  const spawner: SubprocessSpawner = ({ env }) => {
    const s2c = createMemoryNdjsonStream();
    const c2s = createMemoryNdjsonStream();
    const events = createMemoryFrameStream();
    let resolveExit: ((c: number) => void) | undefined;
    const exited = new Promise<number>((r) => {
      resolveExit = r;
    });
    const child: FakeChild = {
      pid: 4000 + children.length,
      channelId: env.IPC_CHANNEL_ID,
      s2c,
      c2s,
      events,
      resolveExit,
      exited,
      killSignals: [],
      closeOnKill: true,
    };
    children.push(child);
    spawnChanges.notify();
    const handle: SubprocessHandle = {
      pid: child.pid,
      controlWriter: s2c.writer,
      controlReader: c2s.reader,
      eventReader: events.reader,
      kill: (signal) => {
        const sig = typeof signal === "string" ? signal : String(signal ?? "");
        child.killSignals.push(sig);
        if (child.closeOnKill) {
          events.close();
          c2s.close();
        }
        child.resolveExit?.(0);
      },
      exited,
    };
    return handle;
  };
  return {
    spawner,
    children,
    awaitChildren: (count: number) =>
      spawnChanges.until(() => children.length >= count),
  };
}

async function driveReady(
  child: FakeChild,
  ipcKp: { privateKey: Uint8Array; publicKey: Uint8Array },
) {
  if (child.channelId === undefined) throw new Error("no channelId");
  const sender = createControlChannelSender({
    privateKeySeed: ipcKp.privateKey,
    channelId: child.channelId,
    writer: {
      write(line: string) {
        child.c2s.inject(line);
      },
    },
  });
  await sendDefinition(sender, {
    childPid: child.pid,
    childPublicKey: hexEncode(ipcKp.publicKey),
  });
  await sender.send({ type: "ready" });
  return sender;
}

describe("H-S2 stale-cohort routing pinch-point", () => {
  test("a stale terminal.event from the OLD child does not leak into the NEW cohort's dispatch wait", async () => {
    const baseDir = await makeTempDir("hs2-leak-");
    const ipcKp = await generateKeyPair();
    const mailBus = createMockMailBus();
    const tracker = createSpawnTracker();
    const inbox = createMemoryInbox();

    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const consumedRecord: string[] = [];
    // The markConsumed callback is the event; the poll it replaces re-read
    // this array every ten milliseconds against a one-second deadline.
    const consumedChanges = createChangeNotifier();
    const wrappedInbox: InboxPrimitives = {
      ...inbox,
      async markConsumed(s, p, r, args) {
        consumedRecord.push(args.identity);
        consumedChanges.notify();
        return inbox.markConsumed(s, p, r, args);
      },
    };

    const bindings: WorkflowSupervisorBindings = {
      repoStore: createStubRepoStore(baseDir),
      signAsPrincipal: async (): Promise<SignedPayload> => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus,
      subprocessSpawner: tracker.spawner,
      substrateEnv: { DATA_DIR: baseDir },
      workflowRunRepoId: { kind: "workflow-run", id: "run_deployment-x" },
      workflowRunRef: "refs/heads/main",
      anchorRunId: "run_deployment-x",
      deploymentMailAddress: "run_deployment-x@example.com",
      onRunStart: seededOnRunStart(baseDir),
      layoutSteps: () => Promise.resolve(["step-1"]),
      ipcKeyPairFactory: () => Promise.resolve(ipcKp),
      inboxPrimitives: wrappedInbox,
    };

    const supervisor = createWorkflowSupervisor(bindings);
    const spawnP = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: () => undefined,
    });
    await tracker.awaitChildren(1);
    const childA = tracker.children[0];
    if (childA === undefined) throw new Error("tracker.children[0] missing");
    // Disable closeOnKill on cohort A so we can inject stale frames AFTER kill.
    childA.closeOnKill = false;
    const senderA = await driveReady(childA, ipcKp);
    await spawnP;

    // Begin recycle; cohort A's iterator does NOT terminate on kill in
    // this test (we want to keep it alive so the OLD pump can still
    // dequeue frames after the recycle returns).
    const recycleP = supervisor.recycle({ reason: "h-s2-probe" });
    await tracker.awaitChildren(2);
    const childB = tracker.children[1];
    if (childB === undefined) throw new Error("tracker.children[1] missing");
    const senderB = await driveReady(childB, ipcKp);
    await recycleP;

    // The recycle finished. State is now `running` with cohort B's
    // broadcaster. Cohort A's pump is STILL ALIVE (we left c2s open)
    // and waiting on the iterator.
    //
    // Deliver a fresh mail to cohort B and let it land in the inbox.
    // The runtime body of cohort B has NOT processed it yet; the
    // dispatch loop will dequeue it, subscribe cohort B's broadcaster
    // for the stable runId (the deployment mail address), then forward
    // trigger.fire. At that point, cohort B's broadcaster has a listener
    // for that runId.
    const TEST_MESSAGE =
      "Message-ID: <stale-routing-probe@example.com>\r\n\r\nbody";
    const TEST_SENDER = "sender@example.test";
    // The claim-check identity markConsumed names: the delivery key of the
    // sender and the Message-ID.
    const TEST_IDENTITY = await deriveDeliveryKey(
      TEST_SENDER,
      "<stale-routing-probe@example.com>",
    );
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode(TEST_MESSAGE), TEST_SENDER),
    );

    // Wait until cohort B has forwarded the trigger.fire (which means
    // the cohort B broadcaster has a listener for the stable runId).
    await waitForTriggerFireRunIds(childB.s2c, 1);
    expect(childB.s2c.flushed().some((f) => f.includes("trigger.fire"))).toBe(
      true,
    );

    // Now inject a STALE `terminal.event` for the stable runId from the
    // OLD child (cohort A). The OLD pump (still alive on A's iterator)
    // picks it up. `pumpUpstreamControl` notifies the broadcaster it
    // captured at pump-start — cohort A's, which the recycle disposed —
    // so the notify drops and cohort B's listener is untouched.
    const readsBeforeStale = childA.c2s.readCount();
    await senderA.send({
      type: "terminal.event",
      data: {
        runId: bindings.anchorRunId,
        kind: "RunCompleted",
        seq: 0,
        at: "stale-from-cohort-A",
      },
    });

    // The assertion below is that the stale frame changed nothing, which is
    // only worth making once the old pump has actually read it. The stream
    // reports the read, so that is the wait; a pause would have let the
    // assertion run against a frame still sitting in the buffer, where
    // "nothing happened" is true for the wrong reason.
    await childA.c2s.awaitReadCount(readsBeforeStale + 1);

    // Under unified dispatch markConsumed is gated on
    // waitForRunTerminalOrPark.  The stale terminal.event from cohort A
    // is routed to cohort A's own broadcaster (captured at pump-start
    // time), NOT cohort B's, so it does NOT resolve cohort B's wait.
    // The message therefore stays in processing/ until cohort B sends a
    // real terminal event.
    expect(consumedRecord).not.toContain(TEST_IDENTITY);

    // Settle the run legitimately from cohort B under the stable runId.
    await senderB.send({
      type: "terminal.event",
      data: {
        runId: bindings.anchorRunId,
        kind: "RunCompleted",
        seq: 0,
        at: "real-from-cohort-B",
      },
    });

    // The real terminal event from cohort B resolves
    // waitForRunTerminalOrPark, allowing markConsumed to run.
    await consumedChanges.until(() => consumedRecord.includes(TEST_IDENTITY));
    expect(consumedRecord).toContain(TEST_IDENTITY);

    childA.c2s.close();
    await supervisor.shutdown();
  });
});

type ChildToReplace = {
  supervisor: ReturnType<typeof createWorkflowSupervisor>;
  tracker: ReturnType<typeof createSpawnTracker>;
  ipcKp: { privateKey: Uint8Array; publicKey: Uint8Array };
  childA: FakeChild;
  senderA: ReturnType<typeof createControlChannelSender>;
};

// The child a test replaces. Its pipe stays open past its kill, so the test
// can send the frames a real child still had buffered when it was replaced.
async function spawnChildToReplace(opts: {
  prefix: string;
  bindings?: (baseDir: string) => Partial<WorkflowSupervisorBindings>;
  // Holds the replacement's spawn, which the recycle starts after its replay.
  respawnGate?: { reached: () => void; release: Promise<unknown> };
}): Promise<ChildToReplace> {
  const baseDir = await makeTempDir(opts.prefix);
  const ipcKp = await generateKeyPair();
  const tracker = createSpawnTracker();
  await seedStepGrants(baseDir, "step-1", [
    { resource: "thing", action: "read" },
  ]);
  let keyPairs = 0;
  const supervisor = createWorkflowSupervisor({
    repoStore: createStubRepoStore(baseDir),
    signAsPrincipal: async (): Promise<SignedPayload> => ({
      sig: new Uint8Array(64),
      principalKind: "supervisor",
    }),
    mailBus: createMockMailBus(),
    subprocessSpawner: tracker.spawner,
    substrateEnv: { DATA_DIR: baseDir },
    workflowRunRepoId: { kind: "workflow-run", id: "run_deployment-x" },
    workflowRunRef: "refs/heads/main",
    anchorRunId: "run_deployment-x",
    deploymentMailAddress: "run_deployment-x@example.com",
    onRunStart: seededOnRunStart(baseDir),
    layoutSteps: () => Promise.resolve(["step-1"]),
    ipcKeyPairFactory: async () => {
      keyPairs += 1;
      if (keyPairs > 1 && opts.respawnGate !== undefined) {
        opts.respawnGate.reached();
        await opts.respawnGate.release;
      }
      return ipcKp;
    },
    inboxPrimitives: createMemoryInbox(),
    ...opts.bindings?.(baseDir),
  });
  const spawned = supervisor.spawn({
    definitionHash: TEST_DEFINITION_HASH,
    onInferenceEvent: () => undefined,
  });
  await tracker.awaitChildren(1);
  const childA = tracker.children[0];
  if (childA === undefined) throw new Error("tracker.children[0] missing");
  childA.closeOnKill = false;
  const senderA = await driveReady(childA, ipcKp);
  await spawned;
  return { supervisor, tracker, ipcKp, childA, senderA };
}

async function replaceChild(
  harness: ChildToReplace,
  recycled = harness.supervisor.recycle({ reason: "replace-probe" }),
) {
  await harness.tracker.awaitChildren(2);
  const childB = harness.tracker.children[1];
  if (childB === undefined) throw new Error("tracker.children[1] missing");
  const senderB = await driveReady(childB, harness.ipcKp);
  await recycled;
  return { childB, senderB };
}

// Sends a frame from the replaced child and waits until its pump is done
// with it.
async function sendFromOldChild(
  harness: ChildToReplace,
  frame: Parameters<ChildToReplace["senderA"]["send"]>[0],
): Promise<void> {
  const readsBefore = harness.childA.c2s.readCount();
  await harness.senderA.send(frame);
  await harness.childA.c2s.awaitReadCount(readsBefore + 1);
}

async function stopHarness(harness: ChildToReplace): Promise<void> {
  harness.childA.c2s.close();
  await harness.supervisor.shutdown();
}

function lateWriteRequest(requestId: string) {
  return {
    type: "substrate.write-delta.request" as const,
    data: {
      requestId,
      repoId: { kind: "workflow-run" as const, id: "run_deployment-x" },
      ref: "refs/heads/main",
      changedPathPrefixes: ["runs/run_deployment-x/events/"],
      message: "late write",
    },
  };
}

function outboundRequest(requestId: string) {
  return {
    type: "outbound.message" as const,
    data: {
      requestId,
      senderAddress: "run_deployment-x@example.com",
      message: {
        to: "someone@example.com",
        type: "conversation.message" as const,
        content: "late reply",
      },
    },
  };
}

function searchRequest(requestId: string) {
  return {
    type: "mailbox.call.request" as const,
    data: {
      requestId,
      runId: "run-x",
      op: "search" as const,
      mailbox: "INBOX",
      query: {},
    },
  };
}

function appendRequest(requestId: string) {
  return {
    type: "mailbox.call.request" as const,
    data: {
      requestId,
      runId: "run-x",
      op: "append" as const,
      mailbox: "INBOX",
      headers: {
        from: "sender@example.com",
        to: ["run_deployment-x@example.com"],
        messageId: `<${requestId}@example.com>`,
        date: "Tue, 01 Jan 2030 00:00:00 +0000",
        subject: requestId,
      },
      content: requestId,
    },
  };
}

function mailboxStatusRequest(requestId: string) {
  return {
    type: "mailbox.call.request" as const,
    data: {
      requestId,
      runId: "run-x",
      op: "getMailboxStatus" as const,
      mailbox: "INBOX",
    },
  };
}

function markSeenRequest(requestId: string) {
  return {
    type: "mailbox.mutate.request" as const,
    data: {
      requestId,
      runId: "run-x",
      mailbox: "INBOX",
      op: "addFlags" as const,
      uid: 1,
      flags: ["\\Seen"],
    },
  };
}

// Appends one message from the still-active first child, so a late change
// has a message it could mark seen.
async function appendFromActiveChild(harness: ChildToReplace): Promise<void> {
  await harness.senderA.send(appendRequest("append-before"));
  const appended = await waitForUpstreamPayload(
    harness.childA.s2c,
    "mailbox.call.response",
    (m) => m.data.requestId === "append-before",
  );
  expect(appended.data.ok).toBe(true);
}

describe("a replaced child's late frames", () => {
  test("runs a replaced child reports late do not join the new child's runs", async () => {
    const armedRunIds: string[] = [];
    const drainTimeoutAccumulatorFactory: DrainTimeoutAccumulatorFactory = (
      opts,
    ) => {
      armedRunIds.push(opts.runId);
      return {
        start: () => undefined,
        pause: () => undefined,
        resume: () => undefined,
        stop: () => undefined,
        accumulatedMs: () => 0,
        escalated: false,
        disposed: () => Promise.resolve(),
      };
    };
    const harness = await spawnChildToReplace({
      prefix: "replaced-runs-",
      bindings: () => ({ drainTimeoutAccumulatorFactory }),
    });
    await replaceChild(harness);

    await sendFromOldChild(harness, {
      type: "resumed.runs",
      data: { runIds: ["run_ghost"] },
    });

    // The new child drives no run, so a drain arms nothing.
    await harness.supervisor.drain({ deadlineMs: 5_000 });
    expect(armedRunIds).toEqual([]);
    await stopHarness(harness);
  });

  test("a recycle a replaced child asks for late does not recycle the new child", async () => {
    const harness = await spawnChildToReplace({ prefix: "replaced-recycle-" });
    await replaceChild(harness);

    // A pump that starts a recycle reads no further, so the wait ends on the
    // read or on the recycle's spawn.
    const readsBefore = harness.childA.c2s.readCount();
    await harness.senderA.send({
      type: "recycle.request",
      data: { reason: "late" },
    });
    await Promise.race([
      harness.childA.c2s.awaitReadCount(readsBefore + 1),
      harness.tracker.awaitChildren(3),
    ]);
    expect(harness.tracker.children.length).toBe(2);
    await stopHarness(harness);
  });

  test("a write a replaced child asks for late does not land", async () => {
    let writes = 0;
    const harness = await spawnChildToReplace({
      prefix: "replaced-write-",
      bindings: (baseDir) => ({
        repoStore: createStubRepoStore(baseDir, () => {
          writes += 1;
        }),
      }),
    });
    await replaceChild(harness);
    const writesBefore = writes;

    await sendFromOldChild(harness, lateWriteRequest("sw-late"));
    await stopHarness(harness);

    expect(writes).toBe(writesBefore);
  });

  test("a delta answer from a replaced child does not answer the new child's delta", async () => {
    const puts: string[][] = [];
    const harness = await spawnChildToReplace({
      prefix: "replaced-delta-answer-",
      bindings: (baseDir) => ({
        repoStore: createStubRepoStore(baseDir, async (opts) => {
          const delta = await opts.computeDelta("0".repeat(40), {
            listDirOids: () => Promise.reject(new Error("stub: no prior")),
            readBlobByOid: () => Promise.reject(new Error("stub: no prior")),
          });
          puts.push(Object.keys(delta.puts));
        }),
      }),
    });
    const { childB, senderB } = await replaceChild(harness);

    await senderB.send(lateWriteRequest("sw-1"));
    const sentToB = (type: string) =>
      childB.s2c.flushed().some((f) => f.includes(type));
    while (!sentToB("substrate.delta.request")) await childB.s2c.nextWrite();

    const answer = (path: string, contentBase64: string) => ({
      type: "substrate.delta.response" as const,
      data: {
        requestId: "sw-1",
        result: {
          ok: true as const,
          puts: [{ path, contentBase64 }],
          deletes: [],
        },
      },
    });
    await sendFromOldChild(
      harness,
      answer("runs/run_deployment-x/events/from-a", "QQ=="),
    );
    await senderB.send(answer("runs/run_deployment-x/events/from-b", "Qg=="));
    while (!sentToB("substrate.write.response")) await childB.s2c.nextWrite();
    await stopHarness(harness);

    expect(puts).toEqual([["runs/run_deployment-x/events/from-b"]]);
  });

  test("mail a replaced child asks to send late does not go out", async () => {
    const bus = createMockMailBus();
    let sent = 0;
    const harness = await spawnChildToReplace({
      prefix: "replaced-outbound-",
      bindings: () => ({
        mailBus: {
          ...bus,
          sendOutbound: (...args) => {
            sent += 1;
            return bus.sendOutbound(...args);
          },
        },
      }),
    });
    await replaceChild(harness);

    // The send starts before the handler's first await, so it would have
    // happened by the time the pump is done with the frame.
    await sendFromOldChild(harness, outboundRequest("out-late"));
    await stopHarness(harness);

    expect(sent).toBe(0);
  });

  test("mail a child asks to send after its recycle began does not go out", async () => {
    const bus = createMockMailBus();
    let sent = 0;
    const reached = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const harness = await spawnChildToReplace({
      prefix: "recycling-outbound-",
      bindings: () => ({
        mailBus: {
          ...bus,
          sendOutbound: (...args) => {
            sent += 1;
            return bus.sendOutbound(...args);
          },
        },
      }),
      respawnGate: {
        reached: () => reached.resolve(undefined),
        release: release.promise,
      },
    });
    const recycled = harness.supervisor.recycle({ reason: "recycle-probe" });
    // The recycle has stopped the child, and no other child has taken over.
    await reached.promise;

    await sendFromOldChild(harness, outboundRequest("out-recycling"));
    release.resolve(undefined);
    await replaceChild(harness, recycled);
    await stopHarness(harness);

    expect(sent).toBe(0);
  });

  test("a mailbox call a replaced child makes late gets no answer", async () => {
    const harness = await spawnChildToReplace({
      prefix: "replaced-mailbox-call-",
    });
    const { childB, senderB } = await replaceChild(harness);

    await sendFromOldChild(harness, {
      type: "mailbox.call.request",
      data: { requestId: "mc-late", runId: "run-x", op: "listMailboxes" },
    });
    // The same call to the active child takes the same steps, so once it is
    // answered a late answer to child A would have been written too.
    await senderB.send({
      type: "mailbox.call.request",
      data: { requestId: "mc-active", runId: "run-x", op: "listMailboxes" },
    });
    await waitForUpstreamPayload(
      childB.s2c,
      "mailbox.call.response",
      (m) => m.data.requestId === "mc-active",
    );
    await stopHarness(harness);

    expect(
      readPayloadsOfType(harness.childA.s2c.flushed(), "mailbox.call.response"),
    ).toEqual([]);
    expect(childB.s2c.flushed().some((f) => f.includes('"mc-late"'))).toBe(
      false,
    );
  });

  test("mail a replaced child asks to compose late gets no answer", async () => {
    const harness = await spawnChildToReplace({ prefix: "replaced-compose-" });
    const { childB, senderB } = await replaceChild(harness);
    const compose = (requestId: string) => ({
      type: "mail.compose.request" as const,
      data: {
        requestId,
        message: { to: "someone@example.com", content: "late" },
      },
    });

    await sendFromOldChild(harness, compose("compose-late"));
    // The same request from the active child takes the same steps.
    await senderB.send(compose("compose-active"));
    await waitForUpstreamPayload(
      childB.s2c,
      "mail.compose.response",
      (m) => m.data.requestId === "compose-active",
    );
    await stopHarness(harness);

    const answeredLate = (child: FakeChild) =>
      readPayloadsOfType(child.s2c.flushed(), "mail.compose.response").some(
        (m) => m.data.requestId === "compose-late",
      );
    expect(answeredLate(harness.childA)).toBe(false);
    expect(answeredLate(childB)).toBe(false);
  });

  test("a mailbox change a replaced child asks for late does not land", async () => {
    const harness = await spawnChildToReplace({ prefix: "replaced-mutate-" });
    await appendFromActiveChild(harness);
    const { childB, senderB } = await replaceChild(harness);

    await sendFromOldChild(harness, markSeenRequest("mutate-late"));
    // A call from the active child takes the mailbox after the change would
    // have, so it sees the change if it landed.
    await senderB.send(mailboxStatusRequest("status-active"));
    const status = await waitForUpstreamPayload(
      childB.s2c,
      "mailbox.call.response",
      (m) => m.data.requestId === "status-active",
    );
    await stopHarness(harness);

    expect(status.data).toMatchObject({
      ok: true,
      value: { total: 1, unseen: 1 },
    });
    const answeredLate = (child: FakeChild) =>
      readPayloadsOfType(child.s2c.flushed(), "mailbox.mutate.response").some(
        (m) => m.data.requestId === "mutate-late",
      );
    expect(answeredLate(harness.childA)).toBe(false);
    expect(answeredLate(childB)).toBe(false);
  });

  test("a mailbox change that gets the mailbox after its child's recycle began does not land", async () => {
    let holdRead: { reached: () => void; release: Promise<unknown> } | null =
      null;
    const releaseRead = Promise.withResolvers<undefined>();
    // The boot replay reads the repository too, so the hold is armed after it.
    const booted = Promise.withResolvers<undefined>();
    const harness = await spawnChildToReplace({
      prefix: "recycling-mutate-",
      bindings: (baseDir) => {
        const base = createStubRepoStore(baseDir);
        const inbox = createMemoryInbox();
        return {
          // The recycle waits for the change before its replay, once it has
          // stopped the child.
          onRespawnWait: (waiting) => {
            if (waiting === "writes") releaseRead.resolve(undefined);
          },
          inboxPrimitives: {
            ...inbox,
            replayProcessingToInbox: async (...args) => {
              const replayed = await inbox.replayProcessingToInbox(...args);
              booted.resolve(undefined);
              return replayed;
            },
          },
          repoStore: new Proxy(base, {
            get(target, prop, receiver) {
              if (prop !== "openCommittedReads")
                return Reflect.get(target, prop, receiver);
              return async (
                ...args: Parameters<RepoStore["openCommittedReads"]>
              ) => {
                const hold = holdRead;
                holdRead = null;
                if (hold !== null) {
                  hold.reached();
                  await hold.release;
                }
                return target.openCommittedReads(...args);
              };
            },
          }),
        };
      },
    });
    await booted.promise;
    await appendFromActiveChild(harness);
    const readHeld = Promise.withResolvers<undefined>();
    holdRead = {
      reached: () => readHeld.resolve(undefined),
      release: releaseRead.promise,
    };
    // A search holds the mailbox while its read is held, so the change waits.
    await harness.senderA.send(searchRequest("search-holds"));
    await readHeld.promise;
    await sendFromOldChild(harness, markSeenRequest("mutate-waiting"));

    // The recycle waits for the change before its replay, so by the time the
    // new child is in, the change has had its turn.
    const { childB, senderB } = await replaceChild(harness);
    await senderB.send(mailboxStatusRequest("status-after"));
    const status = await waitForUpstreamPayload(
      childB.s2c,
      "mailbox.call.response",
      (m) => m.data.requestId === "status-after",
    );
    await stopHarness(harness);

    expect(status.data).toMatchObject({
      ok: true,
      value: { total: 1, unseen: 1 },
    });
    expect(
      readPayloadsOfType(
        harness.childA.s2c.flushed(),
        "mailbox.mutate.response",
      ),
    ).toEqual([]);
  });

  test("an append that gets the mailbox after its child's recycle began does not land", async () => {
    let holdRead: { reached: () => void; release: Promise<unknown> } | null =
      null;
    const releaseRead = Promise.withResolvers<undefined>();
    const booted = Promise.withResolvers<undefined>();
    const harness = await spawnChildToReplace({
      prefix: "recycling-append-",
      bindings: (baseDir) => {
        const base = createStubRepoStore(baseDir);
        const inbox = createMemoryInbox();
        return {
          // The recycle waits for the append before its replay, once it has
          // stopped the child.
          onRespawnWait: (waiting) => {
            if (waiting === "writes") releaseRead.resolve(undefined);
          },
          inboxPrimitives: {
            ...inbox,
            replayProcessingToInbox: async (...args) => {
              const replayed = await inbox.replayProcessingToInbox(...args);
              booted.resolve(undefined);
              return replayed;
            },
          },
          repoStore: new Proxy(base, {
            get(target, prop, receiver) {
              if (prop !== "openCommittedReads")
                return Reflect.get(target, prop, receiver);
              return async (
                ...args: Parameters<RepoStore["openCommittedReads"]>
              ) => {
                const hold = holdRead;
                holdRead = null;
                if (hold !== null) {
                  hold.reached();
                  await hold.release;
                }
                return target.openCommittedReads(...args);
              };
            },
          }),
        };
      },
    });
    await booted.promise;
    const readHeld = Promise.withResolvers<undefined>();
    holdRead = {
      reached: () => readHeld.resolve(undefined),
      release: releaseRead.promise,
    };
    await harness.senderA.send(searchRequest("search-holds"));
    await readHeld.promise;
    await sendFromOldChild(harness, appendRequest("append-waiting"));

    const { childB, senderB } = await replaceChild(harness);
    await senderB.send(mailboxStatusRequest("status-after"));
    const status = await waitForUpstreamPayload(
      childB.s2c,
      "mailbox.call.response",
      (m) => m.data.requestId === "status-after",
    );
    await stopHarness(harness);

    expect(status.data).toMatchObject({ ok: true, value: { total: 0 } });
    expect(
      readPayloadsOfType(
        harness.childA.s2c.flushed(),
        "mailbox.call.response",
      ).filter((m) => m.data.requestId === "append-waiting"),
    ).toEqual([]);
  });

  test("a parked answer from a replaced child does not answer the new child's query", async () => {
    const registered: string[] = [];
    const harness = await spawnChildToReplace({
      prefix: "replaced-parked-answer-",
      bindings: () => ({
        onSuspensionRegister: (registration) => {
          registered.push(registration.correlationId);
        },
      }),
    });
    const { childB, senderB } = await replaceChild(harness);
    // The recycle asks the new child what it is parked on.
    const query = await waitForUpstreamPayload(
      childB.s2c,
      "parked-correlations.request",
    );

    await sendFromOldChild(harness, {
      type: "parked-correlations.response",
      data: {
        requestId: query.data.requestId,
        parked: [
          {
            runId: "run_deployment-x",
            correlationId: "corr-from-a",
            parkKind: "approval",
          },
        ],
      },
    });
    const readsBefore = childB.c2s.readCount();
    await senderB.send({
      type: "parked-correlations.response",
      data: { requestId: query.data.requestId, parked: [] },
    });
    await childB.c2s.awaitReadCount(readsBefore + 1);
    await stopHarness(harness);

    expect(registered).toEqual([]);
  });

  test("a quiet answer from a replaced child does not answer the new child's query", async () => {
    const harness = await spawnChildToReplace({
      prefix: "replaced-quiet-answer-",
    });
    const { childB, senderB } = await replaceChild(harness);
    await answerParkedQuery(childB, senderB, 1);

    const inStandby = harness.supervisor.enterStandby({ pause: true });
    const [query] = await waitForUpstreamPayloads(childB.s2c, "quiet.request");
    if (query === undefined) throw new Error("quiet query missing");
    await sendFromOldChild(harness, {
      type: "quiet.response",
      data: { requestId: query.data.requestId, quiet: false },
    });
    // The new child's own answers carry the attempt through.
    expect((await answerQuiet(childB, senderB, 1)).wait).toBe(true);
    expect((await answerQuiet(childB, senderB, 2)).wait).toBe(false);
    await answerParkedQuery(childB, senderB, 2);
    await waitForUpstreamPayload(childB.s2c, "shutdown");
    childB.events.close();
    childB.c2s.close();
    childB.resolveExit?.(0);
    await inStandby;

    expect(harness.supervisor.isPaused()).toBe(true);
    await stopHarness(harness);
  });

  test("a write a replaced child asks for while the new child stops for standby does not wake it", async () => {
    let writes = 0;
    const harness = await spawnChildToReplace({
      prefix: "replaced-standby-write-",
      bindings: (baseDir) => ({
        repoStore: createStubRepoStore(baseDir, () => {
          writes += 1;
        }),
      }),
    });
    const { childB, senderB } = await replaceChild(harness);
    await answerParkedQuery(childB, senderB, 1);

    const inStandby = harness.supervisor.enterStandby({ pause: true });
    expect((await answerQuiet(childB, senderB, 1)).wait).toBe(true);
    expect((await answerQuiet(childB, senderB, 2)).wait).toBe(false);
    await answerParkedQuery(childB, senderB, 2);
    // From here the stop holds back the new child's writes, and any it
    // holds would wake the child for that work.
    await waitForUpstreamPayload(childB.s2c, "shutdown");
    const writesBefore = writes;
    await sendFromOldChild(harness, lateWriteRequest("sw-during-stop"));
    childB.events.close();
    childB.c2s.close();
    childB.resolveExit?.(0);
    await inStandby;

    expect(harness.supervisor.isPaused()).toBe(true);
    expect(harness.tracker.children.length).toBe(2);
    expect(writes).toBe(writesBefore);
    await stopHarness(harness);
  });
});

describe("a replaced child's channel crash", () => {
  test("a malformed frame from a replaced child leaves the new child running", async () => {
    const harness = await spawnChildToReplace({ prefix: "replaced-crash-" });
    const { childB } = await replaceChild(harness);
    // The crash ends the old child's receiver, which reads nothing more.
    harness.childA.c2s.inject("this is not json\n");
    await harness.childA.c2s.readerReleased();

    expect(childB.killSignals).toEqual([]);
    await stopHarness(harness);
  });

  test("a torn last frame from the child a respawn killed does not stop the deployment", async () => {
    const reached = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const selfTerminated: string[] = [];
    const harness = await spawnChildToReplace({
      prefix: "replaced-crash-respawn-",
      bindings: () => ({
        onSelfTerminate: (info) => {
          selfTerminated.push(info.reason);
        },
      }),
      respawnGate: {
        reached: () => reached.resolve(undefined),
        release: release.promise,
      },
    });
    const recycled = harness.supervisor.recycle({ reason: "torn-frame" });
    await reached.promise;
    // The killed child's stdout ends mid-frame.
    harness.childA.c2s.inject('{"envelope":{"seq":9');
    harness.childA.c2s.close();
    await harness.childA.c2s.readerReleased();
    release.resolve(undefined);
    await replaceChild(harness, recycled);

    expect(selfTerminated).toEqual([]);
    await harness.supervisor.shutdown();
  });
});

async function answerParkedQuery(
  child: FakeChild,
  sender: ReturnType<typeof createControlChannelSender>,
  count: number,
): Promise<void> {
  const queries = await waitForUpstreamPayloads(
    child.s2c,
    "parked-correlations.request",
    count,
  );
  const query = queries[count - 1];
  if (query === undefined) throw new Error("correlation query missing");
  await sender.send({
    type: "parked-correlations.response",
    data: { requestId: query.data.requestId, parked: [] },
  });
}

// Answers the `count`th quiet query as quiet, and returns the query.
async function answerQuiet(
  child: FakeChild,
  sender: ReturnType<typeof createControlChannelSender>,
  count: number,
): Promise<{ wait: boolean }> {
  const queries = await waitForUpstreamPayloads(
    child.s2c,
    "quiet.request",
    count,
  );
  const query = queries[count - 1];
  if (query === undefined) throw new Error("quiet query missing");
  await sender.send({
    type: "quiet.response",
    data: { requestId: query.data.requestId, quiet: true, quietForMs: 0 },
  });
  return query.data;
}

describe("a respawn's replay of the old child's mail", () => {
  const probeMail = () =>
    inboundDelivery(
      new TextEncoder().encode(
        "Message-ID: <replay-probe@example.com>\r\n\r\nbody",
      ),
      "sender@example.test",
    );

  test("mail the old child takes after the replay put it back goes to the new child", async () => {
    const bus = createMockMailBus();
    const idles = createChangeNotifier();
    let idleCount = 0;
    const reached = Promise.withResolvers<undefined>();
    const release = Promise.withResolvers<undefined>();
    const harness = await spawnChildToReplace({
      prefix: "replay-late-answer-",
      bindings: () => ({
        mailBus: bus,
        dispatchWaitBackstopMs: 1,
        dispatchRetryBackoffMs: 0,
        onDispatchIdle: () => {
          idleCount += 1;
          idles.notify();
        },
      }),
      respawnGate: {
        reached: () => reached.resolve(undefined),
        release: release.promise,
      },
    });
    bus.deliver("run_deployment-x@example.com", probeMail());
    const fired = await waitForUpstreamPayload(
      harness.childA.s2c,
      "trigger.fire",
    );
    const { requestId } = fired.data;
    if (requestId === undefined)
      throw new Error("the trigger has no requestId");
    // The dispatch gives up on the run before the child answers.
    const idleBefore = idleCount;
    await idles.until(() => idleCount > idleBefore);

    const recycled = harness.supervisor.recycle({ reason: "late-answer" });
    // The replay found no run that took the mail and put it back.
    await reached.promise;
    await sendFromOldChild(harness, {
      type: "input.taken",
      data: { requestId, committed: true },
    });
    release.resolve(undefined);
    const { childB } = await replaceChild(harness, recycled);

    const again = await waitForUpstreamPayload(childB.s2c, "trigger.fire");
    expect(again.data.mailIdentity).toEqual(fired.data.mailIdentity);
    await stopHarness(harness);
  });

  test("a respawn replays only once the old dispatch loop has put its mail back", async () => {
    const inbox = createMemoryInbox();
    const bus = createMockMailBus();
    const order: string[] = [];
    let recording = false;
    const putBackHeld = Promise.withResolvers<undefined>();
    const releasePutBack = Promise.withResolvers<undefined>();
    const idles = createChangeNotifier();
    let idleCount = 0;
    const harness = await spawnChildToReplace({
      prefix: "replay-after-put-back-",
      bindings: () => ({
        mailBus: bus,
        dispatchWaitBackstopMs: 1,
        dispatchRetryBackoffMs: 0,
        onDispatchIdle: () => {
          idleCount += 1;
          idles.notify();
        },
        // The recycle waits for the old loop here; without that wait the
        // replay itself lets the put back finish, after it.
        onRespawnWait: (waiting) => {
          if (waiting === "dispatch") releasePutBack.resolve(undefined);
        },
        inboxPrimitives: {
          ...inbox,
          replayProcessingToInbox: async (...args) => {
            if (!recording) return inbox.replayProcessingToInbox(...args);
            if (args[4]?.onlyIdentities === undefined) {
              order.push("replay");
              releasePutBack.resolve(undefined);
              return inbox.replayProcessingToInbox(...args);
            }
            order.push("put back");
            putBackHeld.resolve(undefined);
            await releasePutBack.promise;
            const putBack = await inbox.replayProcessingToInbox(...args);
            order.push("put back done");
            return putBack;
          },
        },
      }),
    });
    recording = true;
    bus.deliver("run_deployment-x@example.com", probeMail());
    const fired = await waitForUpstreamPayload(
      harness.childA.s2c,
      "trigger.fire",
    );
    const { requestId } = fired.data;
    if (requestId === undefined)
      throw new Error("the trigger has no requestId");
    // The dispatch gives up on the run, and the child then declines the mail,
    // so the dispatch loop puts it back.
    const idleBefore = idleCount;
    await idles.until(() => idleCount > idleBefore);
    await harness.senderA.send({
      type: "input.taken",
      data: { requestId, committed: false },
    });
    await putBackHeld.promise;

    await replaceChild(harness);
    expect(order).toEqual(["put back", "put back done", "replay"]);
    await stopHarness(harness);
  });
});
