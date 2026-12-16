import {
  describe,
  test,
  expect,
  afterAll,
  afterEach,
  beforeAll,
} from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";

import { generateKeyPair } from "@intx/crypto";
import {
  base64Decode,
  base64Encode,
  hexDecode,
  hexEncode,
  signalName,
} from "@intx/types";
import {
  deriveDeliveryKey,
  deriveMessageId,
  type InboundDelivery,
} from "@intx/types/message-id";
import type { OutboundMessage } from "@intx/types/mail-transport";
import { isMail } from "@intx/types/mail-transport";
import type { NewlyTerminalRun, RepoId, RepoStore } from "@intx/hub-sessions";
import { claimCheckIdentity, StaleInboxEnqueueError } from "@intx/hub-sessions";
import type { EnqueueInboxOutcome } from "@intx/hub-sessions";
import { WriteNotDurableError } from "@intx/hub-sessions/substrate";
import { RefNotDurableError } from "@intx/storage-isogit";
import { createLogCapture } from "@intx/log/testing";
import {
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  createSupervisorReaper,
  createMockMailBus,
  type MockMailBus,
  createSpawnObserver,
  parseTriggerFireRunIds,
  waitForTriggerFireRunIds,
  waitForUpstreamPayload,
  waitForUpstreamPayloads,
  createChangeNotifier,
  type UpstreamFrameSource,
  sendDefinition,
  TEST_DEFINITION,
  TEST_DEFINITION_HASH,
  inboundDelivery,
} from "@intx/workflow-host/testing";
import {
  classifyTerminalEvent,
  resumeFromLog,
} from "@intx/workflow/state-machine";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRepoDirectoryReads } from "@intx/hub-sessions/substrate";

import {
  createWorkflowSupervisor,
  type DispatchLegMark,
  type DispatchRoundtripMark,
  type DrainTimeoutAccumulator,
  type DrainTimeoutAccumulatorFactory,
  type DrainTimeoutOpts,
  type InboxPrimitives,
  type MailBusBindings,
  type SubprocessSpawner,
  type SubprocessHandle,
  type SignedPayload,
  type WorkflowSupervisorBindings,
} from "./index";
import { commitCancelRequested } from "./cancel-signing";
import { nodeDispatchDiagnostics } from "./dispatch-attribution";
import {
  createControlChannelSender,
  createEventChannelSender,
  ControlPayload,
  receiveControlChannel,
  SignedEnvelope,
  generateHmacKey,
  generateChannelId,
} from "../ipc/index";
import {
  seedStepGrants,
  seededOnRunStart,
  seededSnapshot,
} from "./step-grants.test-helpers";

/** The sender a test names when it derives a delivery key itself. */
const TEST_SENDER = "sender@example.test";

/**
 * The frame `type`s the supervisor writes to the child control stream, in
 * write order. Used to assert the per-run grants barrier orders a
 * `grants-updated` push STRICTLY before the run's `trigger.fire`.
 */
function parseControlFrameTypes(lines: readonly string[]): string[] {
  const types: string[] = [];
  for (const line of lines) {
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) continue;
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) continue;
    types.push(payload.type);
  }
  return types;
}

/**
 * Parse every `signal.deliver` frame in the supervisor-to-child stream,
 * returning the `{ signalName, signalId }` for each.
 */
// The child's answer that it committed the `count`th `signal.deliver` it got.
async function confirmDelivery(
  wired: {
    supervisorToChild: Parameters<typeof waitForUpstreamPayloads>[0];
    childSender: ReturnType<typeof createControlChannelSender>;
  },
  count: number,
): Promise<void> {
  const deliveries = await waitForUpstreamPayloads(
    wired.supervisorToChild,
    "signal.deliver",
    count,
  );
  const requestId = deliveries[count - 1]?.data.requestId;
  if (requestId === undefined) {
    throw new Error("the delivery asked for no confirmation");
  }
  await wired.childSender.send({
    type: "input.taken",
    data: { requestId, committed: true },
  });
}

function parseSignalDelivers(
  lines: readonly string[],
): { signalName: string; signalId: string; payload: unknown }[] {
  const out: { signalName: string; signalId: string; payload: unknown }[] = [];
  for (const line of lines) {
    if (!line.includes("signal.deliver")) continue;
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) continue;
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) continue;
    if (payload.type !== "signal.deliver") continue;
    out.push({
      signalName: payload.data.signalName,
      signalId: payload.data.signalId,
      payload: payload.data.payload,
    });
  }
  return out;
}

/**
 * Parse every `mailbox.notify` frame the supervisor wrote to the child control
 * stream, in write order. Used to assert the eager per-run mailbox commit fires
 * a notify carrying the assigned uid and the arrived message's envelope.
 */
function parseMailboxNotifies(lines: readonly string[]): {
  runId: string;
  mailbox: string;
  uid: number;
  headers: {
    from?: string;
    to: string[];
    messageId?: string;
    subject?: string;
  };
}[] {
  const out: {
    runId: string;
    mailbox: string;
    uid: number;
    headers: {
      from?: string;
      to: string[];
      messageId?: string;
      subject?: string;
    };
  }[] = [];
  for (const line of lines) {
    if (!line.includes("mailbox.notify")) continue;
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) continue;
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) continue;
    if (payload.type !== "mailbox.notify") continue;
    out.push({
      runId: payload.data.runId,
      mailbox: payload.data.mailbox,
      uid: payload.data.uid,
      headers: {
        ...(payload.data.headers.from !== undefined
          ? { from: payload.data.headers.from }
          : {}),
        to: payload.data.headers.to,
        ...(payload.data.headers.messageId !== undefined
          ? { messageId: payload.data.headers.messageId }
          : {}),
        ...(payload.data.headers.subject !== undefined
          ? { subject: payload.data.headers.subject }
          : {}),
      },
    });
  }
  return out;
}

/**
 * Resolve with the `mailbox.mutate.response` frame answering `requestId`.
 *
 * Waits on the write that carries the frame rather than re-reading the
 * buffer on a tick, so nothing here decides the outcome but the frame's
 * arrival; a response that never comes is caught by the lane timeout.
 */
async function awaitMutateResponse(
  stream: UpstreamFrameSource,
  requestId: string,
): Promise<
  Extract<ControlPayload, { type: "mailbox.mutate.response" }>["data"]
> {
  const payload = await waitForUpstreamPayload(
    stream,
    "mailbox.mutate.response",
    (p) => p.data.requestId === requestId,
  );
  return payload.data;
}

/** Resolve with the `mailbox.call.response` frame answering `requestId`. */
async function awaitCallResponse(
  stream: UpstreamFrameSource,
  requestId: string,
): Promise<Extract<ControlPayload, { type: "mailbox.call.response" }>["data"]> {
  const payload = await waitForUpstreamPayload(
    stream,
    "mailbox.call.response",
    (frame) => frame.data.requestId === requestId,
  );
  return payload.data;
}

/**
 * Parse the `Mail` payload of each `trigger.fire` frame, to assert the eager
 * mailbox commit left the step-input trigger payload unchanged.
 */
function parseTriggerFirePayloads(lines: readonly string[]): unknown[] {
  const out: unknown[] = [];
  for (const line of lines) {
    if (!line.includes("trigger.fire")) continue;
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) continue;
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) continue;
    if (payload.type !== "trigger.fire") continue;
    out.push(payload.data.payload);
  }
  return out;
}

/** Build a minimal well-formed RFC 2822 message the supervisor can decode. */
function buildInboundMail(opts: {
  from: string;
  to: string;
  subject: string;
  messageId: string;
  body: string;
  references?: readonly string[];
}): Uint8Array {
  const lines = [
    `From: ${opts.from}`,
    `To: ${opts.to}`,
    `Subject: ${opts.subject}`,
    `Message-ID: ${opts.messageId}`,
    "Date: Tue, 01 Jan 2030 00:00:00 +0000",
    ...(opts.references !== undefined
      ? [`References: ${opts.references.join(" ")}`]
      : []),
    "Content-Type: text/plain; charset=utf-8",
    "",
    opts.body,
  ];
  return new TextEncoder().encode(lines.join("\r\n"));
}

/**
 * A signed conversation with one text body and one attachment. `fetchPart`
 * needs a multipart body, and `fetchFull` only reports attachments on a
 * multipart/signed conversation.
 */
function buildSignedConversation(opts: {
  from: string;
  to: string;
  subject: string;
  messageId: string;
  body: string;
  attachment: { filename: string; body: string };
}): Uint8Array {
  const text = [
    "Content-Type: text/plain; charset=utf-8",
    "Content-Transfer-Encoding: 7bit",
    "",
    opts.body,
  ].join("\r\n");
  const file = [
    "Content-Type: text/plain",
    "Content-Transfer-Encoding: 7bit",
    `Content-Disposition: attachment; filename="${opts.attachment.filename}"`,
    "",
    opts.attachment.body,
  ].join("\r\n");
  const mixed = [
    `Content-Type: multipart/mixed; boundary="inner"`,
    "",
    "--inner",
    text,
    "--inner",
    file,
    "--inner--",
  ].join("\r\n");
  const lines = [
    `From: ${opts.from}`,
    `To: ${opts.to}`,
    `Subject: ${opts.subject}`,
    `Message-ID: ${opts.messageId}`,
    "Date: Tue, 01 Jan 2030 00:00:00 +0000",
    "Interchange-Type: conversation.message",
    `Content-Type: multipart/signed; protocol="application/pgp-signature"; micalg=pgp-sha512; boundary="outer"`,
    "",
    "--outer",
    mixed,
    "--outer",
    "Content-Type: application/pgp-signature",
    "",
    "FAKE",
    "--outer--",
    "",
  ];
  return new TextEncoder().encode(lines.join("\r\n"));
}

/**
 * Shape of a captured `writeTreePreservingPrefix` invocation the mailbox tests
 * inspect through the stub's `onWrite` hook.
 */
type CapturedWrite = {
  preservePrefix: string;
  files: Record<string, string | Uint8Array>;
};

const MailboxIndex = type({
  version: "number",
  uidValidity: "number",
  uidNext: "number",
  highestModSeq: "number",
  messages: type({
    uid: "number",
    modseq: "number",
    flags: "string[]",
    "+": "ignore",
  }).array(),
  "+": "ignore",
});

/**
 * Parse every committed `mailbox/INBOX/index.json` from the captured writes, in
 * write order. The first is the arrival commit (the eager append); a later one
 * carries the on-dispatch flag mark.
 */
function mailboxIndexes(
  writes: readonly CapturedWrite[],
): (typeof MailboxIndex.infer)[] {
  const out: (typeof MailboxIndex.infer)[] = [];
  for (const write of writes) {
    if (write.preservePrefix !== "mailbox/INBOX/") continue;
    const blob = write.files["mailbox/INBOX/index.json"];
    if (blob === undefined) continue;
    const text =
      typeof blob === "string" ? blob : new TextDecoder().decode(blob);
    const parsed: unknown = JSON.parse(text);
    const index = MailboxIndex(parsed);
    if (index instanceof type.errors) {
      throw new Error(`unexpected mailbox index shape: ${index.summary}`);
    }
    out.push(index);
  }
  return out;
}

function createNoopDrainAccumulator(): DrainTimeoutAccumulator {
  return {
    start() {
      // noop
    },
    pause() {
      // noop
    },
    resume() {
      // noop
    },
    stop() {
      // noop
    },
    accumulatedMs() {
      return 0;
    },
    get escalated() {
      return false;
    },
    async disposed() {
      // noop
    },
  };
}

function parseCredentialsUpdatedFrames(lines: readonly string[]) {
  return lines.flatMap((line) => {
    if (!line.includes("credentials-updated")) return [];
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) return [];
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) return [];
    if (payload.type !== "credentials-updated") return [];
    return [payload.data.delivery];
  });
}

// The data of every `authority.set` frame, in send order.
function parseAuthoritySetFrames(lines: readonly string[]) {
  return lines.flatMap((line) => {
    if (!line.includes("authority.set")) return [];
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) return [];
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) return [];
    if (payload.type !== "authority.set") return [];
    return [payload.data];
  });
}

// Like `parseCredentialsUpdatedFrames` but returns the whole frame data
// (delivery plus the optional `revoke` list) so a test can assert removal.
function parseCredentialsUpdatedData(lines: readonly string[]) {
  return lines.flatMap((line) => {
    if (!line.includes("credentials-updated")) return [];
    const raw: unknown = JSON.parse(line);
    const signed = SignedEnvelope(raw);
    if (signed instanceof type.errors) return [];
    const payload = ControlPayload(signed.envelope.payload);
    if (payload instanceof type.errors) return [];
    if (payload.type !== "credentials-updated") return [];
    return [payload.data];
  });
}

const CancelRequestedBlob = type({
  type: "string",
  seq: "number",
  origin: "string",
  reason: "string",
  signature: {
    principalKind: "string",
    sig: "string",
  },
  "+": "ignore",
});

function readCancelRequestedBlob(
  raw: string,
): typeof CancelRequestedBlob.infer {
  const parsed: unknown = JSON.parse(raw);
  const validated = CancelRequestedBlob(parsed);
  if (validated instanceof type.errors) {
    throw new Error(`unexpected blob shape: ${validated.summary}`);
  }
  return validated;
}

const tempDirs: string[] = [];

async function makeTempDir(prefix: string): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

// A mail bus that exposes the durable settlement of a delivery via `settle`
// (the subscribed handler's returned promise), so the ack/withhold mapping can
// be asserted directly. `settle` reads the `handlers` map below, which nothing
// here ever deletes from, so it still reaches the handler after the
// supervisor's shutdown has called the subscription disposer and
// `unregisterAddress`. That is what lets a test drive `onMailMessage`'s own
// phase gate after teardown -- the belt that guards the racy "mail arrives
// while the deployment is stopping" window. The inherited `deliver` is not
// that belt: it reads the base's `subscribers`, which both the base disposer
// and `unregisterAddress` empty, and it discards the handler's promise, so it
// can carry neither a post-teardown delivery nor the rejection such a test
// asserts. Structurally a superset of `createMockMailBus`'s shape so it drops
// into the same spawn fixture.
function createSettleableMailBus(): MockMailBus & {
  settle(address: string, delivery: InboundDelivery): Promise<void>;
} {
  // Composed on the shared double rather than reimplementing it, so the
  // registration waiter and the register/unregister history keep working.
  // The only thing added is a handle on the subscribed handler: `deliver`
  // fires and forgets, while a test asserting on what the enqueue path
  // returned has to await the delivery it triggered.
  const base = createMockMailBus();
  const handlers = new Map<string, (d: InboundDelivery) => Promise<void>>();
  return {
    ...base,
    subscribeMailForAddress(
      address: string,
      handler: (delivery: InboundDelivery) => Promise<void>,
    ) {
      handlers.set(address, handler);
      return base.subscribeMailForAddress(address, handler);
    },
    settle(address: string, delivery: InboundDelivery): Promise<void> {
      const handler = handlers.get(address);
      if (handler === undefined) {
        throw new Error(`no subscriber for ${address}`);
      }
      return handler(delivery);
    },
  };
}

// Wrap the in-memory inbox primitives, replacing only `enqueueInbox` with a
// programmable stub so a test can drive each enqueue outcome (a fresh enqueue,
// an already-present message, a transient failure, a stale refusal) through
// the supervisor's real mail-arrival path.
function inboxPrimitivesWithEnqueue(
  enqueue: InboxPrimitives["enqueueInbox"],
): MemoryInboxPrimitives {
  return { ...createMemoryInboxPrimitives(), enqueueInbox: enqueue };
}

async function enqueuedOutcome(args: {
  address: string;
  messageId: string;
  authenticatedSender: string;
  receivedAt: number;
}): Promise<EnqueueInboxOutcome> {
  const deliveryKey = await deriveDeliveryKey(
    args.authenticatedSender,
    args.messageId,
  );
  return {
    outcome: "enqueued",
    commitSha: "memory",
    inboxKey: `${String(args.receivedAt)}-${deliveryKey}`,
    envelope: {
      messageId: args.messageId,
      authenticatedSender: args.authenticatedSender,
      deliveryKey,
      receivedAt: args.receivedAt,
      address: args.address,
    },
  };
}

// The runs whose terminal event a write puts, as the kind handler reports
// them.
function endedRuns(
  puts: Record<string, string | Uint8Array>,
): NewlyTerminalRun[] {
  const out: NewlyTerminalRun[] = [];
  for (const [blobPath, content] of Object.entries(puts)) {
    const runId = /^runs\/([^/]+)\/events\/[0-9]+\.json$/.exec(blobPath)?.[1];
    if (runId === undefined) continue;
    const json =
      typeof content === "string" ? content : new TextDecoder().decode(content);
    const parsed = type({ type: "string" }).onUndeclaredKey("ignore")(
      JSON.parse(json),
    );
    if (parsed instanceof type.errors) continue;
    const terminal = classifyTerminalEvent(parsed.type);
    if (terminal.terminal) {
      out.push({ runId, status: terminal.status, terminalEventJson: json });
    }
  }
  return out;
}

/**
 * Create a stub `RepoStore` that satisfies only the subset of the
 * interface the supervisor reaches into in this commit. The
 * supervisor calls `getRepoDir` (credentials assembly) and
 * `writeTreePreservingPrefix` (cancel signing). All other methods
 * throw so a test that accidentally triggers an untested code path
 * surfaces a precise failure.
 */
function createStubRepoStore(opts: {
  baseDir: string;
  /** Called on every `getRepoDir`, so a test can count directory reads. */
  onGetRepoDir?: (repoId: RepoId) => void;
  /**
   * Report a delta write's run as newly ended when it puts a terminal
   * event, the way the workflow-run kind handler does. Otherwise no write
   * ends a run.
   */
  reportsRunEnds?: true;
  onWrite?: (args: {
    principal: { kind: string };
    repoId: RepoId;
    ref: string;
    preservePrefix: string;
    message: string;
    files: Record<string, string | Uint8Array>;
  }) => void;
  /**
   * Called at the START of `writeTreePreservingPrefix`, before the merge
   * callback runs. May throw to simulate a substrate write failure (e.g. a
   * lock or read fault) reaching the caller unmerged -- the throw fires
   * before any sentinel-skip logic inside the merge, so it models a genuine
   * failure regardless of the prefix's contents.
   */
  beforeWrite?: (args: {
    preservePrefix: string;
    message: string;
  }) => void | Promise<void>;
  /**
   * When true, the stub carries committed files across
   * `writeTreePreservingPrefix` invocations keyed by (repoId.id, ref,
   * preservePrefix), so a sequence of appends sees the prior commits
   * in its merge callback's `existing` map. Off by default to keep
   * tests that assert per-call shape from racing across calls.
   */
  statefulWrites?: boolean;
  /** History the repo already holds, as a restart finds it. */
  committedFiles?: {
    repoId: RepoId;
    ref: string;
    files: Record<string, string>;
  };
}): RepoStore {
  const committed = new Map<string, Map<string, Uint8Array>>();
  // Tracks the latest commit sha per (repoId, ref) so `resolveRef` answers the
  // tip a `writeTreePreservingPrefix` (e.g. the eager mailbox flush) advanced it
  // to. Distinct from the fixed `commitSha` the write returns, which existing
  // tests assert on. Only maintained under `statefulWrites`.
  const refTip = new Map<string, string>();
  let refTipSeq = 0;
  function repoRefKey(repoId: RepoId, ref: string): string {
    return `${repoId.kind}/${repoId.id}\x00${ref}`;
  }
  function keyFor(repoId: RepoId, ref: string, preservePrefix: string): string {
    return `${repoId.kind}/${repoId.id}\x00${ref}\x00${preservePrefix}`;
  }
  if (opts.committedFiles !== undefined) {
    const { repoId, ref, files } = opts.committedFiles;
    committed.set(
      keyFor(repoId, ref, ""),
      new Map(
        Object.entries(files).map(([filePath, content]) => [
          filePath,
          new TextEncoder().encode(content),
        ]),
      ),
    );
  }
  // Merge every committed submap for a (repoId, ref) across preserve-prefixes
  // into one repo-root-relative path -> bytes map, the coherent tree snapshot
  // `openCommittedReads` serves.
  function mergedTree(repoId: RepoId, ref: string): Map<string, Uint8Array> {
    const prefix = `${repoRefKey(repoId, ref)}\x00`;
    const merged = new Map<string, Uint8Array>();
    for (const [key, files] of committed) {
      if (!key.startsWith(prefix)) continue;
      for (const [path, bytes] of files) merged.set(path, bytes);
    }
    return merged;
  }
  const stub: Partial<RepoStore> = {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(repoId: RepoId): string {
      opts.onGetRepoDir?.(repoId);
      return path.join(opts.baseDir, repoId.kind, repoId.id);
    },
    async writeTreePreservingPrefix(principal, repoId, ref, args) {
      await opts.beforeWrite?.({
        preservePrefix: args.preservePrefix,
        message: args.message,
      });
      const key = keyFor(repoId, ref, args.preservePrefix);
      const existing =
        opts.statefulWrites === true
          ? (committed.get(key) ?? new Map<string, Uint8Array>())
          : new Map<string, Uint8Array>();
      const files = await args.merge(existing);
      opts.onWrite?.({
        principal,
        repoId,
        ref,
        preservePrefix: args.preservePrefix,
        message: args.message,
        files,
      });
      if (opts.statefulWrites === true) {
        const next = new Map<string, Uint8Array>();
        for (const [path, bytes] of Object.entries(files)) {
          if (!path.startsWith(args.preservePrefix)) continue;
          next.set(
            path,
            typeof bytes === "string" ? new TextEncoder().encode(bytes) : bytes,
          );
        }
        committed.set(key, next);
      }
      // Track the tip for every write (even non-stateful) so the eager-mailbox
      // path's post-flush `resolveRef` resolves and does not log a spurious
      // fault in tests that do not opt into stateful reads.
      refTipSeq += 1;
      refTip.set(
        repoRefKey(repoId, ref),
        refTipSeq.toString(16).padStart(40, "0"),
      );
      return { commitSha: "deadbeefcafef00d", newlyTerminalRuns: [] };
    },
    // The eager-mailbox flush commits through `writeTreeDelta`: it puts only
    // the blobs it changed (always `index.json`, plus a `<uid>.eml` for each
    // newly-appended message) and deletes the paths for removed messages;
    // every untouched `.eml` is carried forward by the real substrate. This
    // stub models the same delta against the committed tree, and captures the
    // put set through `onWrite` keyed on the sole changed prefix so the mailbox
    // assertions read `index.json` and the arrival `<uid>.eml` unchanged.
    async writeTreeDelta(principal, repoId, ref, args) {
      const prefixes = [...(args.changedPathPrefixes ?? [])];
      const preservePrefix = prefixes.length === 1 ? (prefixes[0] ?? "") : "";
      await opts.beforeWrite?.({ preservePrefix, message: args.message });
      const parentSha = refTip.get(repoRefKey(repoId, ref)) ?? null;
      const tree = mergedTree(repoId, ref);
      const delta = await args.computeDelta(parentSha, {
        async readBlobByOid(oid: string) {
          const bytes = tree.get(oid);
          if (bytes === undefined) {
            throw new Error(`stub delta prior: no blob for oid ${oid}`);
          }
          return bytes;
        },
        async listDirOids(relPath: string) {
          const base = relPath === "" ? "" : `${relPath}/`;
          const out: { name: string; oid: string }[] = [];
          for (const filePath of tree.keys()) {
            if (base !== "" && !filePath.startsWith(base)) continue;
            const rest = filePath.slice(base.length);
            if (rest.includes("/")) continue;
            out.push({ name: rest, oid: filePath });
          }
          return out;
        },
      });
      opts.onWrite?.({
        principal,
        repoId,
        ref,
        preservePrefix,
        message: args.message,
        files: delta.puts,
      });
      if (opts.statefulWrites === true) {
        const key = keyFor(repoId, ref, preservePrefix);
        const next = new Map(
          committed.get(key) ?? new Map<string, Uint8Array>(),
        );
        for (const d of delta.deletes) {
          if (d.endsWith("/")) {
            for (const p of [...next.keys()]) {
              if (p.startsWith(d)) next.delete(p);
            }
          } else {
            next.delete(d);
          }
        }
        for (const [p, bytes] of Object.entries(delta.puts)) {
          next.set(
            p,
            typeof bytes === "string" ? new TextEncoder().encode(bytes) : bytes,
          );
        }
        committed.set(key, next);
      }
      refTipSeq += 1;
      refTip.set(
        repoRefKey(repoId, ref),
        refTipSeq.toString(16).padStart(40, "0"),
      );
      return {
        commitSha: "deadbeefcafef00d",
        newlyTerminalRuns:
          opts.reportsRunEnds === true ? endedRuns(delta.puts) : [],
      };
    },
    // The eager-mailbox path opens committed reads and resolves the ref tip.
    // Without `statefulWrites` the committed tree is empty, so an open observes
    // an empty INBOX (uid starts at 1) and each flush starts fresh -- enough for
    // the eager commit to run cleanly without persisting across calls.
    async openCommittedReads(_principal, repoId, ref) {
      const tree = mergedTree(repoId, ref);
      if (tree.size === 0) return null;
      return {
        async listDir(relPath: string) {
          const base = relPath === "" ? "" : `${relPath}/`;
          const entries: { name: string; oid: string; type: "blob" }[] = [];
          for (const filePath of tree.keys()) {
            if (base !== "" && !filePath.startsWith(base)) continue;
            const rest = filePath.slice(base.length);
            if (rest.includes("/")) continue;
            entries.push({ name: rest, oid: filePath, type: "blob" });
          }
          return entries;
        },
        async readBlobByOid(oid: string) {
          const bytes = tree.get(oid);
          if (bytes === undefined) {
            throw new Error(`stub committed reads: no blob for oid ${oid}`);
          }
          return bytes;
        },
        async treeOid() {
          return null;
        },
      };
    },
    async resolveRef(_principal, repoId, ref) {
      return refTip.get(repoRefKey(repoId, ref)) ?? null;
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; only the subset the supervisor invokes is implemented and a missing method throws via the proxy below
  return new Proxy(stub as RepoStore, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (value !== undefined) return value;
      return () => {
        throw new Error(
          `stub RepoStore: ${String(prop)} not implemented for this test`,
        );
      };
    },
  });
}

/**
 * Per-address claim-check state for the in-memory inbox stub. Mirrors
 * the substrate's three subdirectories (`inbox`, `processing`,
 * `consumed`) so a sequence of `enqueueInbox` / `dequeueToProcessing`
 * / `markConsumed` / `replayProcessingToInbox` calls is observable
 * without standing up a real git repo.
 */
type MemoryInboxEntry = {
  messageId: string;
  authenticatedSender?: string;
  deliveryKey?: string;
  receivedAt: number;
  rawMessage?: string;
  rejection?: { code: string; message: string };
};

export type MemoryInboxState = {
  inbox: Map<string, MemoryInboxEntry>;
  processing: Map<string, MemoryInboxEntry>;
  consumed: Map<string, MemoryInboxEntry>;
};

export type MemoryInboxPrimitives = InboxPrimitives & {
  /** Snapshot the in-memory state for a given address (testing only). */
  snapshot(address: string): MemoryInboxState;
  /** Resolve once the predicate holds over the snapshots. */
  awaitState(predicate: () => boolean): Promise<void>;
  /**
   * The identities `markConsumed` named that no `processing` entry carries,
   * in call order.
   */
  rejectedConsumes(): string[];
};

/**
 * Resolve once `address` holds `n` consumed entries, then require that the
 * double refused no `markConsumed`. A refused consume leaves the entry in
 * `processing` and the dispatch loop waiting, so the wait also wakes on that
 * refusal and the test fails on the identity the supervisor named.
 */
async function awaitConsumed(
  inbox: MemoryInboxPrimitives,
  address: string,
  n: number,
): Promise<void> {
  await inbox.awaitState(
    () =>
      inbox.snapshot(address).consumed.size >= n ||
      inbox.rejectedConsumes().length > 0,
  );
  expect(inbox.rejectedConsumes()).toEqual([]);
}

function filenameKey(receivedAt: number, identity: string): string {
  return `${String(receivedAt)}-${identity}`;
}

/**
 * Whether `entry` is the message `enqueueInbox` is filing, by the real
 * primitive's two lookups: the sender-scoped form under the delivery key, or
 * the legacy form under the bare Message-ID.
 */
function isSameInboundMessage(
  entry: MemoryInboxEntry,
  messageId: string,
  deliveryKey: string,
): boolean {
  if (entry.deliveryKey !== undefined) return entry.deliveryKey === deliveryKey;
  return entry.messageId === messageId;
}

function createMemoryInboxPrimitives(): MemoryInboxPrimitives {
  // Reports every mutation so a test can wait for the state it needs
  // instead of re-reading the maps on a timer.
  const changes = createChangeNotifier();
  const byAddress = new Map<string, MemoryInboxState>();
  const rejectedConsumes: string[] = [];
  function getOrCreate(address: string): MemoryInboxState {
    let entry = byAddress.get(address);
    if (entry === undefined) {
      entry = {
        inbox: new Map(),
        processing: new Map(),
        consumed: new Map(),
      };
      byAddress.set(address, entry);
    }
    return entry;
  }
  return {
    awaitState: changes.until,
    rejectedConsumes: () => [...rejectedConsumes],
    snapshot(address: string): MemoryInboxState {
      return getOrCreate(address);
    },
    async enqueueInbox(_store, _principal, _repoId, args) {
      const state = getOrCreate(args.address);
      const deliveryKey = await deriveDeliveryKey(
        args.authenticatedSender,
        args.messageId,
      );
      const key = filenameKey(args.receivedAt, deliveryKey);
      const sameMessage = (entry: MemoryInboxEntry) =>
        isSameInboundMessage(entry, args.messageId, deliveryKey);
      // Mirror the real `enqueueInbox` contract: an already-present message
      // is a returned outcome (ack-worthy), not a throw.
      if ([...state.consumed.values()].some(sameMessage)) {
        return { outcome: "already-present", reason: "consumed" };
      }
      if ([...state.inbox.values()].some(sameMessage)) {
        return { outcome: "already-present", reason: "already_inbox" };
      }
      if ([...state.processing.values()].some(sameMessage)) {
        return { outcome: "already-present", reason: "processing" };
      }
      const envelope: MemoryInboxEntry = {
        messageId: args.messageId,
        authenticatedSender: args.authenticatedSender,
        deliveryKey,
        receivedAt: args.receivedAt,
        ...(args.rawMessage !== undefined
          ? { rawMessage: args.rawMessage }
          : {}),
      };
      state.inbox.set(key, envelope);
      changes.notify();
      return {
        outcome: "enqueued",
        commitSha: "memory-inbox",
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
    async dequeueToProcessing(_store, _principal, _repoId, address) {
      const state = getOrCreate(address);
      const entries = [...state.inbox.entries()].sort(([, a], [, b]) => {
        if (a.receivedAt !== b.receivedAt) return a.receivedAt - b.receivedAt;
        const aId = claimCheckIdentity(a);
        const bId = claimCheckIdentity(b);
        if (aId < bId) return -1;
        if (aId > bId) return 1;
        return 0;
      });
      if (entries.length === 0) return null;
      const head = entries[0];
      if (head === undefined) throw new Error("unreachable");
      const [key, envelope] = head;
      state.inbox.delete(key);
      changes.notify();
      state.processing.set(key, envelope);
      changes.notify();
      return {
        commitSha: "memory-inbox",
        key,
        envelope: {
          messageId: envelope.messageId,
          ...(envelope.authenticatedSender !== undefined
            ? { authenticatedSender: envelope.authenticatedSender }
            : {}),
          ...(envelope.deliveryKey !== undefined
            ? { deliveryKey: envelope.deliveryKey }
            : {}),
          receivedAt: envelope.receivedAt,
          address,
          ...(envelope.rawMessage !== undefined
            ? { rawMessage: envelope.rawMessage }
            : {}),
        },
      };
    },
    async markConsumed(_store, _principal, _repoId, args) {
      const state = getOrCreate(args.address);
      let foundKey: string | null = null;
      let envelope: MemoryInboxEntry | null = null;
      for (const [key, value] of state.processing) {
        if (claimCheckIdentity(value) === args.identity) {
          foundKey = key;
          envelope = value;
          break;
        }
      }
      if (foundKey === null || envelope === null) {
        rejectedConsumes.push(args.identity);
        changes.notify();
        throw new Error(
          `claim_check_processing_not_found: ${args.address} ${args.identity}`,
        );
      }
      state.processing.delete(foundKey);
      changes.notify();
      const consumedEntry: MemoryInboxEntry = {
        ...envelope,
        ...(args.rejection !== undefined ? { rejection: args.rejection } : {}),
      };
      state.consumed.set(args.identity, consumedEntry);
      changes.notify();
      return {
        commitSha: "memory-inbox",
        envelope: {
          messageId: envelope.messageId,
          receivedAt: envelope.receivedAt,
          address: args.address,
          runId: args.runId,
          consumedAt: args.consumedAt,
          ...(args.rejection !== undefined
            ? { rejection: args.rejection }
            : {}),
        },
        watermark: 0,
        prunedIdentities: [],
      };
    },
    async hasInboxEntries(_store, _principal, _repoId, address) {
      return getOrCreate(address).inbox.size > 0;
    },
    async replayProcessingToInbox(_store, _principal, _repoId, address) {
      const state = getOrCreate(address);
      const replayedKeys: string[] = [];
      for (const [key, value] of state.processing) {
        if (state.inbox.has(key)) {
          throw new Error(
            `claim_check_replay_collision: inbox already has ${key}`,
          );
        }
        state.inbox.set(key, value);
        changes.notify();
        replayedKeys.push(key);
      }
      state.processing.clear();
      // The per-entry notify above fires while `processing` still holds the
      // entry, and a woken waiter re-reads its predicate only on a microtask,
      // so with no await between that notify and this clear it happens to
      // re-read after the clear. This notify reports the clear itself, so an
      // await landing in between would not strand a waiter on `processing`
      // emptying.
      changes.notify();
      return {
        commitSha: "memory-inbox",
        replayedKeys,
        retainedIdentities: [],
      };
    },
  };
}

async function buildBindings(opts: {
  baseDir: string;
  spawner: SubprocessSpawner;
  signSpy: (kind: string, payload: Uint8Array) => SignedPayload;
  mailBus: MailBusBindings;
  onWrite?: (args: {
    principal: { kind: string };
    repoId: RepoId;
    ref: string;
    preservePrefix: string;
    message: string;
    files: Record<string, string | Uint8Array>;
  }) => void;
  beforeWrite?: (args: {
    preservePrefix: string;
    message: string;
  }) => void | Promise<void>;
  statefulWrites?: boolean;
  // Committed files of the deployment's workflow-run repo.
  committedRunFiles?: Record<string, string>;
  inboxPrimitives?: InboxPrimitives;
  onGetRepoDir?: (repoId: RepoId) => void;
  reportsRunEnds?: true;
}): Promise<WorkflowSupervisorBindings> {
  const repoStore = createStubRepoStore({
    baseDir: opts.baseDir,
    ...(opts.reportsRunEnds === true ? { reportsRunEnds: true } : {}),
    ...(opts.onGetRepoDir !== undefined
      ? { onGetRepoDir: opts.onGetRepoDir }
      : {}),
    ...(opts.onWrite !== undefined ? { onWrite: opts.onWrite } : {}),
    ...(opts.beforeWrite !== undefined
      ? { beforeWrite: opts.beforeWrite }
      : {}),
    ...(opts.statefulWrites === true ? { statefulWrites: true } : {}),
    ...(opts.committedRunFiles !== undefined
      ? {
          committedFiles: {
            repoId: { kind: "workflow-run", id: "run_deployment-x" },
            ref: "refs/heads/main",
            files: opts.committedRunFiles,
          },
        }
      : {}),
  });
  return {
    repoStore,
    signAsPrincipal: async (kind, payload) => opts.signSpy(kind, payload),
    mailBus: opts.mailBus,
    subprocessSpawner: opts.spawner,
    substrateEnv: { DATA_DIR: opts.baseDir },
    workflowRunRepoId: { kind: "workflow-run", id: "run_deployment-x" },
    workflowRunRef: "refs/heads/main",
    anchorRunId: "run_deployment-x",
    deploymentMailAddress: "run_deployment-x@example.com",
    onRunStart: seededOnRunStart(opts.baseDir),
    layoutSteps: () => Promise.resolve(["step-1"]),
    inboxPrimitives: opts.inboxPrimitives ?? createMemoryInboxPrimitives(),
  };
}

const supervisors = createSupervisorReaper();

afterEach(supervisors.reap);

describe("createWorkflowSupervisor", () => {
  test("factory accepts the documented WorkflowSupervisorBindings shape", async () => {
    const baseDir = await makeTempDir("supervisor-bindings-");
    const bindings = await buildBindings({
      baseDir,
      spawner: () => {
        throw new Error("spawner not invoked in this test");
      },
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus: createMockMailBus(),
    });
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));
    expect(typeof supervisor.spawn).toBe("function");
    expect(typeof supervisor.requestCancel).toBe("function");
    expect(typeof supervisor.shutdown).toBe("function");
    expect(typeof supervisor.drain).toBe("function");
    expect(typeof supervisor.recycle).toBe("function");
  });

  test("spawn completes the IPC handshake and registers mail", async () => {
    const baseDir = await makeTempDir("supervisor-spawn-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    // Deterministic IPC keypairs so the test's "child" side can sign
    // a `ready` frame the supervisor accepts. Two keypairs ride per
    // spawn: the supervisor's (downstream signing) and the child's
    // (upstream signing). The supervisor never sees the child's
    // private key; the child publishes its public half in the
    // `ready` frame's payload.
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    let killed = false;

    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 4321,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          killed = true;
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const mailBus = createMockMailBus();
    const inbox = createMemoryInboxPrimitives();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus,
      inboxPrimitives: inbox,
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const eventsObserved: { type: string }[] = [];
    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: (event) => {
        eventsObserved.push({ type: event.type });
      },
    });
    // Drive the synthetic child side: wait until the spawner has
    // been invoked (so we have the channelId), then sign a `ready`
    // frame with the controlled IPC private key and inject it into
    // the child-to-supervisor stream.
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 4321,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    // Wait for the supervisor to register the mail address on the
    // bus so the delivers below land inside the supervisor's
    // subscription handler -- a deliver before subscription is a
    // no-op against the mock bus.
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    // Deliver mail while the supervisor is still in `starting`; the
    // supervisor buffers it and replays it after `ready` lands.
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("m1")),
    );
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("m2")),
    );
    await childSender.send({ type: "ready" });

    const result = await spawnPromise;
    expect(observedEnv).toMatchObject({
      DATA_DIR: baseDir,
      DEPLOYMENT_ID: "run_deployment-x",
      DEFINITION_HASH: TEST_DEFINITION_HASH,
      MAILBOX_ADDRESS: "run_deployment-x@example.com",
    });
    expect(observedEnv.IPC_CHANNEL_ID).toMatch(/^[0-9a-f]{32}$/);
    expect(observedEnv.IPC_HMAC_KEY).toMatch(/^[0-9a-f]{64}$/);
    expect(observedEnv.HOST_PUBKEY).toMatch(/^[0-9a-f]{64}$/);
    expect(observedEnv).not.toHaveProperty("HOST_PRIVATE_KEY");
    expect(result.pid).toBe(4321);
    expect(result.channelId).toBe(channelId);
    expect(mailBus.registered()).toContain("run_deployment-x@example.com");

    // The first buffered mail fires the stable top-level run. The FIFO
    // claim-check pipeline holds the second until that run terminates, then
    // rejects it rather than issuing a second trigger.fire.
    const firstFired = await waitForTriggerFireRunIds(supervisorToChild, 1);
    expect(firstFired.length).toBeGreaterThanOrEqual(1);
    const firstRunId = firstFired[0];
    if (firstRunId === undefined) throw new Error("first runId missing");
    await childSender.send({
      type: "terminal.event",
      data: {
        runId: firstRunId,
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await awaitConsumed(inbox, "run_deployment-x@example.com", 2);
    expect(parseTriggerFireRunIds(supervisorToChild.flushed())).toEqual([
      firstRunId,
    ]);

    await supervisor.shutdown();
    expect(killed).toBe(true);
    expect(mailBus.registered()).not.toContain("run_deployment-x@example.com");
  });

  // Stand up a spawned supervisor against a synthetic child, drive the
  // `ready` handshake, and return the pieces a per-run barrier test needs:
  // the child-side control sender (to inject `ready` / `terminal.event`),
  // the supervisor-to-child stream (to observe the frames the supervisor
  // wrote), the mock mail bus (to deliver inbound mail), and the inbox
  // primitives (to observe claim-check state). `onRunStart` is threaded
  // through the bindings so the dispatch loop runs the per-run barrier.
  async function spawnWithRunStart(opts: {
    baseDir: string;
    onRunStart?: WorkflowSupervisorBindings["onRunStart"];
    credentialDelivery?: WorkflowSupervisorBindings["credentialDelivery"];
    drainTimeoutAccumulatorFactory?: DrainTimeoutAccumulatorFactory;
    onWrite?: (args: {
      principal: { kind: string };
      repoId: RepoId;
      ref: string;
      preservePrefix: string;
      message: string;
      files: Record<string, string | Uint8Array>;
    }) => void;
    beforeWrite?: (args: {
      preservePrefix: string;
      message: string;
    }) => void | Promise<void>;
    inboxPrimitives?: MemoryInboxPrimitives;
    mailBus?: ReturnType<typeof createMockMailBus>;
    statefulWrites?: boolean;
    committedRunFiles?: Record<string, string>;
    failControlWrite?: () => boolean;
    onDispatchTiming?: WorkflowSupervisorBindings["onDispatchTiming"];
    onDispatchLegTiming?: WorkflowSupervisorBindings["onDispatchLegTiming"];
    dispatchDiagnostics?: WorkflowSupervisorBindings["dispatchDiagnostics"];
    onGetRepoDir?: (repoId: RepoId) => void;
    reportsRunEnds?: true;
  }) {
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });

    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      return {
        pid: 7777,
        controlWriter:
          opts.failControlWrite === undefined
            ? supervisorToChild.writer
            : {
                write(line) {
                  if (opts.failControlWrite?.())
                    throw new Error("Child control channel closed");
                  return supervisorToChild.writer.write(line);
                },
              },
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    const mailBus = opts.mailBus ?? createMockMailBus();
    const inboxPrimitives =
      opts.inboxPrimitives ?? createMemoryInboxPrimitives();
    const baseBindings = await buildBindings({
      baseDir: opts.baseDir,
      spawner,
      signSpy: () => ({ sig: new Uint8Array(64), principalKind: "supervisor" }),
      mailBus,
      inboxPrimitives,
      ...(opts.onWrite !== undefined ? { onWrite: opts.onWrite } : {}),
      ...(opts.beforeWrite !== undefined
        ? { beforeWrite: opts.beforeWrite }
        : {}),
      ...(opts.statefulWrites === true ? { statefulWrites: true } : {}),
      ...(opts.committedRunFiles !== undefined
        ? { committedRunFiles: opts.committedRunFiles }
        : {}),
      ...(opts.onGetRepoDir !== undefined
        ? { onGetRepoDir: opts.onGetRepoDir }
        : {}),
      ...(opts.reportsRunEnds === true ? { reportsRunEnds: true } : {}),
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      ...(opts.onRunStart !== undefined ? { onRunStart: opts.onRunStart } : {}),
      ...(opts.credentialDelivery !== undefined
        ? { credentialDelivery: opts.credentialDelivery }
        : {}),
      ...(opts.drainTimeoutAccumulatorFactory !== undefined
        ? {
            drainTimeoutAccumulatorFactory: opts.drainTimeoutAccumulatorFactory,
          }
        : {}),
      ...(opts.onDispatchTiming !== undefined
        ? { onDispatchTiming: opts.onDispatchTiming }
        : {}),
      ...(opts.onDispatchLegTiming !== undefined
        ? { onDispatchLegTiming: opts.onDispatchLegTiming }
        : {}),
      ...(opts.dispatchDiagnostics !== undefined
        ? { dispatchDiagnostics: opts.dispatchDiagnostics }
        : {}),
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));
    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,
      onInferenceEvent: () => undefined,
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 7777,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    await childSender.send({ type: "ready" });
    await spawnPromise;
    return {
      supervisor,
      childSender,
      supervisorToChild,
      mailBus,
      inboxPrimitives,
    };
  }

  const MAILBOX_ADDRESS = "run_deployment-x@example.com";

  test("delivering inbound mail eager-commits an INBOX entry and emits mailbox.notify", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-commit-");
    const writes: CapturedWrite[] = [];
    // The recorded write is the event these tests wait on: the mailbox index
    // they assert against only changes when one lands.
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });

    const raw = buildInboundMail({
      from: "sender@example.com",
      to: MAILBOX_ADDRESS,
      subject: "hello",
      messageId: "<msg-1@example.com>",
      body: "first turn",
    });
    // The authenticated sender differs from the From, so the trigger payload
    // below shows which one the supervisor carries.
    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(raw, "authenticated@example.test"),
    );

    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    const notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies).toHaveLength(1);
    const notify = notifies[0];
    if (notify === undefined) throw new Error("mailbox.notify missing");
    expect(notify.mailbox).toBe("INBOX");
    expect(notify.uid).toBe(1);
    expect(notify.headers.from).toBe("sender@example.com");
    expect(notify.headers.to).toEqual([MAILBOX_ADDRESS]);
    expect(notify.headers.messageId).toBe("<msg-1@example.com>");

    // The arrival commit holds exactly one entry with the assigned uid, and it
    // is unflagged on arrival; the raw bytes are stored verbatim in <uid>.eml.
    const arrival = mailboxIndexes(writes)[0];
    if (arrival === undefined) throw new Error("no mailbox index committed");
    expect(arrival.messages).toHaveLength(1);
    expect(arrival.messages[0]?.uid).toBe(1);
    expect(arrival.messages[0]?.flags).toEqual([]);
    // The `<uid>.eml` is put once, by the arrival flush that appended it; the
    // later flag-mark flush is a delta that touches only `index.json`, so the
    // blob is committed in the arrival write, not necessarily the last.
    const emlWrite = writes.find(
      (w) =>
        w.preservePrefix === "mailbox/INBOX/" &&
        w.files["mailbox/INBOX/1.eml"] !== undefined,
    );
    const eml = emlWrite?.files["mailbox/INBOX/1.eml"];
    if (eml === undefined) throw new Error("no <uid>.eml committed");
    const emlBytes =
      typeof eml === "string" ? new TextEncoder().encode(eml) : eml;
    expect(emlBytes).toEqual(raw);

    // Regression: the step-input trigger.fire is unchanged -- it still carries a
    // Mail payload, and the notify's runId matches the run the trigger fired.
    await waitForUpstreamPayloads(wired.supervisorToChild, "trigger.fire", 1);
    const fireIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    expect(fireIds).toHaveLength(1);
    const firstFireId = fireIds[0];
    if (firstFireId === undefined)
      throw new Error("first trigger runId missing");
    expect(notify.runId).toBe(firstFireId);
    const payloads = parseTriggerFirePayloads(
      wired.supervisorToChild.flushed(),
    );
    expect(payloads).toHaveLength(1);
    const firstPayload = payloads[0];
    if (!isMail(firstPayload)) throw new Error("trigger payload is not Mail");
    expect(firstPayload.authenticatedSender).toBe("authenticated@example.test");
    expect(firstPayload.headers.from).toBe("sender@example.com");

    await wired.supervisor.shutdown();
  });

  test("eager mailbox commit is decoupled from FIFO trigger dispatch", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-fifo-");
    const wired = await spawnWithRunStart({ baseDir, statefulWrites: true });

    const m1 = buildInboundMail({
      from: "a@example.com",
      to: MAILBOX_ADDRESS,
      subject: "one",
      messageId: "<m1@example.com>",
      body: "one",
    });
    const m2 = buildInboundMail({
      from: "b@example.com",
      to: MAILBOX_ADDRESS,
      subject: "two",
      messageId: "<m2@example.com>",
      body: "two",
    });

    // Deliver sequentially so the arrival order (and thus the assigned uids) is
    // deterministic, then confirm each arrival eager-committed on its own.
    wired.mailBus.deliver(MAILBOX_ADDRESS, inboundDelivery(m1));
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    let notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    wired.mailBus.deliver(MAILBOX_ADDRESS, inboundDelivery(m2));
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 2);
    notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    // Both messages committed with fresh, monotonic uids even though FIFO
    // dispatch holds the second until the first run terminates.
    expect(notifies.map((n) => n.uid)).toEqual([1, 2]);
    expect(notifies.map((n) => n.headers.messageId)).toEqual([
      "<m1@example.com>",
      "<m2@example.com>",
    ]);

    // FIFO dispatch is unchanged: exactly one trigger.fire. The second message
    // waits for the run to terminate and is then rejected, never fired.
    //
    // Wait for the first fire before counting. The notify waits above return
    // on the commit, which happens before dispatch forwards anything, so
    // counting straight after them reads zero. The old poll for notifies
    // carried a one-second deadline and incidentally gave dispatch that time.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    const fireIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    expect(fireIds).toHaveLength(1);
    const runId = fireIds[0];
    if (runId === undefined) throw new Error("runId missing");
    await wired.childSender.send({
      type: "terminal.event",
      data: { runId, seq: 0, kind: "RunCompleted", at: "test" },
    });
    await awaitConsumed(wired.inboxPrimitives, MAILBOX_ADDRESS, 2);
    expect(wired.inboxPrimitives.snapshot(MAILBOX_ADDRESS).consumed.size).toBe(
      2,
    );
    expect(parseTriggerFireRunIds(wired.supervisorToChild.flushed())).toEqual([
      runId,
    ]);

    await wired.supervisor.shutdown();
  });

  test("the same mail from two senders gets two eager mailbox entries", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-two-senders-");
    // Hold the first dispatch at its mail-parts commit. The dispatch flags
    // the first entry and then drops its uid from the arrival map, so the
    // second arrival must land while that map still holds the first.
    let releaseParts: () => void = () => undefined;
    const partsGate = new Promise<void>((resolve) => {
      releaseParts = resolve;
    });
    const mailBus = createSettleableMailBus();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      mailBus,
      beforeWrite: async ({ preservePrefix }) => {
        if (preservePrefix.includes("/parts/")) await partsGate;
      },
    });

    const raw = buildInboundMail({
      from: "sender@example.com",
      to: MAILBOX_ADDRESS,
      subject: "same",
      messageId: "<same@example.com>",
      body: "same bytes",
    });
    // Each settle resolves after the arrival's eager mailbox commit.
    await mailBus.settle(
      MAILBOX_ADDRESS,
      inboundDelivery(raw, "alice@example.com"),
    );
    await mailBus.settle(
      MAILBOX_ADDRESS,
      inboundDelivery(raw, "carol@example.com"),
    );

    const notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies.map((n) => n.uid)).toEqual([1, 2]);
    expect(notifies.map((n) => n.headers.messageId)).toEqual([
      "<same@example.com>",
      "<same@example.com>",
    ]);

    releaseParts();
    await wired.supervisor.shutdown();
  });

  test("a dispatched message's mailbox entry is flagged Seen and Processed", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-flags-");
    const writes: CapturedWrite[] = [];
    // The recorded write is the event these tests wait on: the mailbox index
    // they assert against only changes when one lands.
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });

    const raw = buildInboundMail({
      from: "sender@example.com",
      to: MAILBOX_ADDRESS,
      subject: "flag me",
      messageId: "<flag-1@example.com>",
      body: "turn body",
    });
    wired.mailBus.deliver(MAILBOX_ADDRESS, inboundDelivery(raw));

    await waitForUpstreamPayloads(wired.supervisorToChild, "trigger.fire", 1);
    const fireIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    const runId = fireIds[0];
    if (runId === undefined) throw new Error("runId missing");
    await wired.childSender.send({
      type: "terminal.event",
      data: { runId, seq: 0, kind: "RunCompleted", at: "test" },
    });

    // The on-dispatch flag mark (fire-and-forget) flushes the \Seen/$Processed
    // flags onto the entry; poll the committed index until they land.
    const latest = () => {
      const all = mailboxIndexes(writes);
      return all[all.length - 1];
    };
    await writeChanges.until(() =>
      (latest()?.messages[0]?.flags ?? []).includes("$Processed"),
    );
    const index = latest();
    if (index === undefined) throw new Error("no mailbox index committed");
    expect(index.messages).toHaveLength(1);
    const flags = index.messages[0]?.flags ?? [];
    expect(flags).toContain("\\Seen");
    expect(flags).toContain("$Processed");

    await wired.supervisor.shutdown();
  });

  // Drives one mail through dispatch to its terminal frame. Both timing
  // observers key their marks on the mail's Message-ID.
  async function dispatchOneMail(
    wired: Awaited<ReturnType<typeof spawnWithRunStart>>,
    messageId: string,
  ): Promise<void> {
    const raw = buildInboundMail({
      from: "sender@example.com",
      to: MAILBOX_ADDRESS,
      subject: "timed",
      messageId,
      body: "turn body",
    });
    wired.mailBus.deliver(MAILBOX_ADDRESS, inboundDelivery(raw));
    await waitForUpstreamPayloads(wired.supervisorToChild, "trigger.fire", 1);
    const runId = parseTriggerFireRunIds(wired.supervisorToChild.flushed())[0];
    if (runId === undefined) throw new Error("runId missing");
    await wired.childSender.send({
      type: "terminal.event",
      data: { runId, seq: 0, kind: "RunCompleted", at: "test" },
    });
  }

  test("the round-trip observer gets the dispatch-start and reply-produced marks", async () => {
    const baseDir = await makeTempDir("supervisor-roundtrip-timing-");
    const marks: DispatchRoundtripMark[] = [];
    const markChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      onDispatchTiming: (mark) => {
        marks.push(mark);
        markChanges.notify();
      },
    });

    await dispatchOneMail(wired, "<roundtrip-1@example.com>");
    await markChanges.until(() =>
      marks.some((mark) => mark.marker === "reply-produced"),
    );

    expect(marks.map((mark) => mark.marker)).toEqual([
      "dispatch-start",
      "reply-produced",
    ]);
    const [start, stop] = marks;
    if (start === undefined || stop === undefined) {
      throw new Error("round-trip marks missing");
    }
    expect(start.messageId).toBe(stop.messageId);
    expect(stop.atMs).toBeGreaterThanOrEqual(start.atMs);

    await wired.supervisor.shutdown();
  });

  test("the leg observer alone gets the paired leg marks with counters on each end", async () => {
    const baseDir = await makeTempDir("supervisor-leg-timing-");
    const marks: DispatchLegMark[] = [];
    const markChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      dispatchDiagnostics: nodeDispatchDiagnostics,
      onDispatchLegTiming: (mark) => {
        marks.push(mark);
        markChanges.notify();
      },
    });

    await dispatchOneMail(wired, "<leg-1@example.com>");
    await markChanges.until(() =>
      marks.some((mark) => mark.leg === "markconsumed" && mark.phase === "end"),
    );

    for (const leg of ["enqueue", "dequeue", "markconsumed"] as const) {
      const phases = marks
        .filter((mark) => mark.leg === leg)
        .map((mark) => mark.phase);
      expect(phases).toEqual(["start", "end"]);
    }
    for (const mark of marks) {
      expect(mark.counters !== undefined).toBe(mark.phase === "end");
    }

    await wired.supervisor.shutdown();
  });

  test("the round-trip observer alone samples no repo counters", async () => {
    // The leg end mark's counter sample walks the workflow-run repo, and it
    // reaches the repo through `getRepoDir`. One dispatch under each wiring
    // counts those reads: the round-trip observer must add none, and the
    // leg observer must add some, which shows the probe sees the sample.
    async function workflowRunDirReads(
      prefix: string,
      observers: Pick<
        WorkflowSupervisorBindings,
        "onDispatchTiming" | "onDispatchLegTiming"
      >,
    ): Promise<number> {
      let reads = 0;
      const wired = await spawnWithRunStart({
        baseDir: await makeTempDir(prefix),
        ...observers,
        dispatchDiagnostics: nodeDispatchDiagnostics,
        onGetRepoDir: (repoId) => {
          if (repoId.kind === "workflow-run") reads += 1;
        },
      });
      await dispatchOneMail(wired, `<${prefix}@example.com>`);
      await awaitConsumed(wired.inboxPrimitives, MAILBOX_ADDRESS, 1);
      await wired.supervisor.shutdown();
      return reads;
    }

    const unwired = await workflowRunDirReads("supervisor-reads-none-", {});
    const roundtrip = await workflowRunDirReads("supervisor-reads-roundtrip-", {
      onDispatchTiming: () => undefined,
    });
    const legs = await workflowRunDirReads("supervisor-reads-legs-", {
      onDispatchLegTiming: () => undefined,
    });
    expect(roundtrip).toBe(unwired);
    expect(legs).toBeGreaterThan(unwired);
  });

  // The commit order on the real path, where the fold lands after the
  // section's park, is pinned by the deploy test of a mail's commits.
  test("a run that ends during a mail's dispatch is folded once the dispatch consumes its mail", async () => {
    const baseDir = await makeTempDir("supervisor-fold-after-dispatch-");
    const bodyRunId = "run_body-1";
    // The fold reads the ended run's events off the working tree first.
    const eventsDir = path.join(
      baseDir,
      "workflow-run",
      "run_deployment-x",
      "runs",
      bodyRunId,
      "events",
    );
    await fs.mkdir(eventsDir, { recursive: true });
    const ended = JSON.stringify({ seq: 1, type: "RunCompleted" });
    await fs.writeFile(path.join(eventsDir, "1.json"), ended);

    // The mail's consume is held, so its dispatch stays in flight.
    let foldStarted = false;
    let foldStartedBeforeConsume: boolean | undefined;
    const folded = Promise.withResolvers<undefined>();
    const consuming = Promise.withResolvers<undefined>();
    const releaseConsume = Promise.withResolvers<undefined>();
    const memoryInbox = createMemoryInboxPrimitives();
    const inboxPrimitives: MemoryInboxPrimitives = {
      ...memoryInbox,
      async markConsumed(...args) {
        foldStartedBeforeConsume = foldStarted;
        consuming.resolve(undefined);
        await releaseConsume.promise;
        return memoryInbox.markConsumed(...args);
      },
    };
    const wired = await spawnWithRunStart({
      baseDir,
      reportsRunEnds: true,
      inboxPrimitives,
      onWrite: (args) => {
        if (args.message !== `compact run ${bodyRunId} events`) return;
        foldStarted = true;
        folded.resolve(undefined);
      },
    });

    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "fold",
          messageId: "<fold-1@example.com>",
          body: "turn body",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "trigger.fire", 1);
    const runId = parseTriggerFireRunIds(wired.supervisorToChild.flushed())[0];
    if (runId === undefined) throw new Error("runId missing");

    // While the mail's dispatch waits on its run, a run the child spawned
    // ends.
    const requestId = "end-body-1";
    await wired.childSender.send({
      type: "substrate.write-delta.request",
      data: {
        requestId,
        repoId: { kind: "workflow-run", id: "run_deployment-x" },
        ref: "refs/heads/main",
        changedPathPrefixes: [`runs/${bodyRunId}/events/`],
        message: "end the body run",
      },
    });
    await waitForUpstreamPayload(
      wired.supervisorToChild,
      "substrate.delta.request",
      (m) => m.data.requestId === requestId,
    );
    await wired.childSender.send({
      type: "substrate.delta.response",
      data: {
        requestId,
        result: {
          ok: true,
          puts: [
            {
              path: `runs/${bodyRunId}/events/1.json`,
              contentBase64: Buffer.from(ended).toString("base64"),
            },
          ],
          deletes: [],
        },
      },
    });
    await waitForUpstreamPayload(
      wired.supervisorToChild,
      "substrate.write.response",
      (r) => r.data.requestId === requestId,
    );

    await wired.childSender.send({
      type: "terminal.event",
      data: { runId, seq: 0, kind: "RunCompleted", at: "test" },
    });
    await consuming.promise;
    expect(foldStartedBeforeConsume).toBe(false);
    releaseConsume.resolve(undefined);
    await folded.promise;

    await wired.supervisor.shutdown();
  });

  test("a child mailbox mutation flags and expunges the owned INBOX", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-mutate-");
    const writes: CapturedWrite[] = [];
    // The recorded write is the event these tests wait on: the mailbox index
    // they assert against only changes when one lands.
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });

    // Seed the mailbox: deliver a message so the eager commit assigns uid 1.
    const raw = buildInboundMail({
      from: "sender@example.com",
      to: MAILBOX_ADDRESS,
      subject: "consume me",
      messageId: "<mut-1@example.com>",
      body: "body",
    });
    wired.mailBus.deliver(MAILBOX_ADDRESS, inboundDelivery(raw));
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    const notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies[0]?.uid).toBe(1);

    const awaitResponse = (requestId: string) =>
      awaitMutateResponse(wired.supervisorToChild, requestId);

    // A mutation targeting a mailbox the agent does not own is rejected -- the
    // supervisor owns only INBOX and must not silently mutate it under another
    // name.
    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "mm-bad-mailbox",
        runId: "run-x",
        mailbox: "Sent",
        op: "expunge",
      },
    });
    const badMailbox = await awaitResponse("mm-bad-mailbox");
    expect(badMailbox.result.ok).toBe(false);
    if (badMailbox.result.ok) throw new Error("expected rejection");
    expect(badMailbox.result.reason).toMatch(/only INBOX is writable/);
    expect(badMailbox.result.condition).toBe("NONEXISTENT");

    // A flag write on an unknown uid fails loudly rather than silently.
    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "mm-bad-uid",
        runId: "run-x",
        mailbox: "INBOX",
        op: "addFlags",
        uid: 999,
        flags: ["\\Deleted"],
      },
    });
    const badUid = await awaitResponse("mm-bad-uid");
    expect(badUid.result.ok).toBe(false);

    // Flag uid 1 \Deleted; the committed index carries the flag.
    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "mm-flag",
        runId: "run-x",
        mailbox: "INBOX",
        op: "addFlags",
        uid: 1,
        flags: ["\\Deleted"],
      },
    });
    const flagged = await awaitResponse("mm-flag");
    expect(flagged.result.ok).toBe(true);
    const latest = () => {
      const all = mailboxIndexes(writes);
      return all[all.length - 1];
    };
    await writeChanges.until(() =>
      (latest()?.messages[0]?.flags ?? []).includes("\\Deleted"),
    );
    expect(latest()?.messages[0]?.flags ?? []).toContain("\\Deleted");

    // Expunge sweeps every \Deleted message out of the live INBOX and reports
    // the swept uids; the index persists (uidNext stays 2, never reused).
    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "mm-expunge",
        runId: "run-x",
        mailbox: "INBOX",
        op: "expunge",
      },
    });
    const expunged = await awaitResponse("mm-expunge");
    expect(expunged.result.ok).toBe(true);
    if (!expunged.result.ok) throw new Error("expected success");
    expect(expunged.result.expungedUids).toEqual([1]);
    await writeChanges.until(() => (latest()?.messages.length ?? 1) === 0);
    const finalIndex = latest();
    if (finalIndex === undefined) throw new Error("no mailbox index committed");
    expect(finalIndex.messages).toHaveLength(0);
    expect(finalIndex.uidNext).toBe(2);

    await wired.supervisor.shutdown();
  });

  test("a removeFlags mutation clears a flag from the owned INBOX entry", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-removeflags-");
    const writes: CapturedWrite[] = [];
    // The recorded write is the event these tests wait on: the mailbox index
    // they assert against only changes when one lands.
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });

    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "flag me",
          messageId: "<rmf-1@example.com>",
          body: "body",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    const notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies[0]?.uid).toBe(1);

    const latest = () => {
      const all = mailboxIndexes(writes);
      return all[all.length - 1];
    };
    const flagsNow = () => latest()?.messages[0]?.flags ?? [];

    // Add a custom flag, then clear it -- the removeFlags branch.
    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "rmf-add",
        runId: "run-x",
        mailbox: "INBOX",
        op: "addFlags",
        uid: 1,
        flags: ["\\Flagged"],
      },
    });
    expect(
      (await awaitMutateResponse(wired.supervisorToChild, "rmf-add")).result.ok,
    ).toBe(true);
    await writeChanges.until(() => flagsNow().includes("\\Flagged"));
    expect(flagsNow()).toContain("\\Flagged");

    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "rmf-clear",
        runId: "run-x",
        mailbox: "INBOX",
        op: "removeFlags",
        uid: 1,
        flags: ["\\Flagged"],
      },
    });
    expect(
      (await awaitMutateResponse(wired.supervisorToChild, "rmf-clear")).result
        .ok,
    ).toBe(true);
    await writeChanges.until(() => !flagsNow().includes("\\Flagged"));
    expect(flagsNow()).not.toContain("\\Flagged");

    await wired.supervisor.shutdown();
  });

  test("an expunge sweeps every \\Deleted message and reports all their uids", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-multi-expunge-");
    const writes: CapturedWrite[] = [];
    // The recorded write is the event these tests wait on: the mailbox index
    // they assert against only changes when one lands.
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });

    // Deliver two messages so the eager-commit assigns uids 1 and 2.
    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "a@example.com",
          to: MAILBOX_ADDRESS,
          subject: "one",
          messageId: "<mx-1@example.com>",
          body: "one",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    let notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "b@example.com",
          to: MAILBOX_ADDRESS,
          subject: "two",
          messageId: "<mx-2@example.com>",
          body: "two",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 2);
    notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies.map((n) => n.uid)).toEqual([1, 2]);

    // Flag both \Deleted, then expunge: the sweep removes both and reports both.
    for (const uid of [1, 2]) {
      await wired.childSender.send({
        type: "mailbox.mutate.request",
        data: {
          requestId: `mx-flag-${String(uid)}`,
          runId: "run-x",
          mailbox: "INBOX",
          op: "addFlags",
          uid,
          flags: ["\\Deleted"],
        },
      });
      expect(
        (
          await awaitMutateResponse(
            wired.supervisorToChild,
            `mx-flag-${String(uid)}`,
          )
        ).result.ok,
      ).toBe(true);
    }

    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "mx-expunge",
        runId: "run-x",
        mailbox: "INBOX",
        op: "expunge",
      },
    });
    const expunged = await awaitMutateResponse(
      wired.supervisorToChild,
      "mx-expunge",
    );
    expect(expunged.result.ok).toBe(true);
    if (!expunged.result.ok) throw new Error("expected success");
    expect(expunged.result.expungedUids).toEqual([1, 2]);

    const latest = () => {
      const all = mailboxIndexes(writes);
      return all[all.length - 1];
    };
    await writeChanges.until(() => (latest()?.messages.length ?? 2) === 0);
    expect(latest()?.messages ?? []).toHaveLength(0);

    await wired.supervisor.shutdown();
  });

  test("an expunge with no \\Deleted message is a no-op that reports no uids", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-empty-expunge-");
    const writes: CapturedWrite[] = [];
    // The recorded write is the event these tests wait on: the mailbox index
    // they assert against only changes when one lands.
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });

    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "survivor",
          messageId: "<ee-1@example.com>",
          body: "body",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    const notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies[0]?.uid).toBe(1);

    // Nothing is flagged \Deleted, so the sweep removes nothing and the message
    // survives. The dispatch marks it \Seen/$Processed, never \Deleted.
    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "ee-expunge",
        runId: "run-x",
        mailbox: "INBOX",
        op: "expunge",
      },
    });
    const expunged = await awaitMutateResponse(
      wired.supervisorToChild,
      "ee-expunge",
    );
    expect(expunged.result.ok).toBe(true);
    if (!expunged.result.ok) throw new Error("expected success");
    expect(expunged.result.expungedUids).toEqual([]);

    const all = mailboxIndexes(writes);
    const latest = all[all.length - 1];
    expect(latest?.messages.map((m) => m.uid)).toEqual([1]);

    await wired.supervisor.shutdown();
  });

  test("the supervisor answers mailbox reads, part bytes, and refusals", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-call-");
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
    });
    const body = "see attached";
    const attachment = "hello-attach";
    const respond = (requestId: string) =>
      awaitCallResponse(wired.supervisorToChild, requestId);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: { requestId: "mc-list", runId: "run-x", op: "listMailboxes" },
    });
    const listed = await respond("mc-list");
    expect(listed.ok).toBe(true);
    if (!listed.ok || listed.op !== "listMailboxes") {
      throw new Error("expected listMailboxes");
    }
    expect(listed.value).toEqual([{ name: "INBOX" }]);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-create",
        runId: "run-x",
        op: "createMailbox",
        name: "Sent",
      },
    });
    const created = await respond("mc-create");
    expect(created.ok).toBe(false);
    if (created.ok) throw new Error("expected refusal");
    expect(created.condition).toBe("CANNOT");
    expect(created.op).toBe("createMailbox");

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-move",
        runId: "run-x",
        op: "move",
        ref: { uid: 1, mailbox: "INBOX" },
        toMailbox: "INBOX",
      },
    });
    const moved = await respond("mc-move");
    expect(moved.ok).toBe(false);
    if (moved.ok) throw new Error("expected refusal");
    expect(moved.condition).toBe("CANNOT");
    expect(moved.reason).toBe('Cannot move/copy a message within "INBOX"');

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-missing",
        runId: "run-x",
        op: "search",
        mailbox: "Drafts",
        query: {},
      },
    });
    const missing = await respond("mc-missing");
    expect(missing.ok).toBe(false);
    if (missing.ok) throw new Error("expected refusal");
    expect(missing.condition).toBe("NONEXISTENT");
    expect(missing.op).toBe("search");

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-watch",
        runId: "run-x",
        op: "watch",
        mailbox: "INBOX",
      },
    });
    const watched = await respond("mc-watch");
    expect(watched.ok).toBe(true);
    if (!watched.ok || watched.op !== "watch") {
      throw new Error("expected watch");
    }
    expect("value" in watched).toBe(false);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-baddate",
        runId: "run-x",
        op: "search",
        mailbox: "INBOX",
        query: { on: "not-a-date" },
      },
    });
    const badDate = await respond("mc-baddate");
    expect(badDate.ok).toBe(false);
    if (badDate.ok) throw new Error("expected a failed call");
    expect(badDate.condition).toBeUndefined();
    expect(badDate.reason).toContain("not-a-date");

    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildSignedConversation({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "consume me",
          messageId: "<part-1@example.com>",
          body,
          attachment: { filename: "note.txt", body: attachment },
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-search",
        runId: "run-x",
        op: "search",
        mailbox: "INBOX",
        query: {
          and: [
            { from: "sender@example.com" },
            { on: "2030-01-01T00:00:00.000Z" },
          ],
        },
      },
    });
    const found = await respond("mc-search");
    expect(found.ok).toBe(true);
    if (!found.ok || found.op !== "search") throw new Error("expected search");
    expect(found.value).toEqual([{ uid: 1, mailbox: "INBOX" }]);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-part",
        runId: "run-x",
        op: "fetchPart",
        ref: { uid: 1, mailbox: "INBOX" },
        partPath: "1.2",
      },
    });
    const part = await respond("mc-part");
    expect(part.ok).toBe(true);
    if (!part.ok || part.op !== "fetchPart") {
      throw new Error("expected fetchPart");
    }
    expect(part.value.contentType).toBe("text/plain");
    expect(part.value.encoding).toBeUndefined();
    expect(
      new TextDecoder().decode(base64Decode(part.value.contentBase64)),
    ).toBe(attachment);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-full",
        runId: "run-x",
        op: "fetchFull",
        ref: { uid: 1, mailbox: "INBOX" },
      },
    });
    const full = await respond("mc-full");
    expect(full.ok).toBe(true);
    if (!full.ok || full.op !== "fetchFull") {
      throw new Error("expected fetchFull");
    }
    expect(full.value.signatureStatus).toBe("unknown");
    expect(full.value.content).toBe(body);
    expect(full.value.attachments).toEqual([
      {
        name: "note.txt",
        contentType: "text/plain",
        dataBase64: base64Encode(new TextEncoder().encode(attachment)),
        part: "1.2",
      },
    ]);

    await waitForUpstreamPayloads(wired.supervisorToChild, "trigger.fire", 1);
    const payloads = parseTriggerFirePayloads(
      wired.supervisorToChild.flushed(),
    );
    const mail = payloads[0];
    if (!isMail(mail)) throw new Error("trigger payload is not mail");
    const textPart = mail.parts.find((candidate) => candidate.text === body);
    if (textPart === undefined) throw new Error("text part missing");

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-bytes",
        runId: "run-x",
        op: "readMailPart",
        partRef: textPart.ref,
      },
    });
    const bytes = await respond("mc-bytes");
    expect(bytes.ok).toBe(true);
    if (!bytes.ok || bytes.op !== "readMailPart") {
      throw new Error("expected readMailPart");
    }
    expect(
      new TextDecoder().decode(base64Decode(bytes.value.contentBase64)),
    ).toBe(body);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-badref",
        runId: "run-x",
        op: "readMailPart",
        partRef: "not-a-ref",
      },
    });
    const badRef = await respond("mc-badref");
    expect(badRef.ok).toBe(false);
    if (badRef.ok) throw new Error("expected a failed part read");
    expect(badRef.condition).toBeUndefined();

    await wired.supervisor.shutdown();
  });

  test("a mailbox sync reports a new uid and a flag change as arrays", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-sync-");
    const writes: CapturedWrite[] = [];
    const writeChanges = createChangeNotifier();
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      onWrite: (args) => {
        writes.push({ preservePrefix: args.preservePrefix, files: args.files });
        writeChanges.notify();
      },
    });
    const respond = (requestId: string) =>
      awaitCallResponse(wired.supervisorToChild, requestId);

    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "one",
          messageId: "<sync-1@example.com>",
          body: "one",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    const latest = () => {
      const all = mailboxIndexes(writes);
      return all[all.length - 1];
    };
    await writeChanges.until(() =>
      (latest()?.messages[0]?.flags ?? []).includes("$Processed"),
    );

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-status",
        runId: "run-x",
        op: "getMailboxStatus",
        mailbox: "INBOX",
      },
    });
    const status = await respond("mc-status");
    expect(status.ok).toBe(true);
    if (!status.ok || status.op !== "getMailboxStatus") {
      throw new Error("expected status");
    }
    expect(status.value.total).toBe(1);
    expect(status.value.unseen).toBe(0);
    expect(status.value.uidNext).toBe(2);

    await wired.childSender.send({
      type: "mailbox.mutate.request",
      data: {
        requestId: "mc-flag",
        runId: "run-x",
        mailbox: "INBOX",
        op: "addFlags",
        uid: 1,
        flags: ["\\Flagged"],
      },
    });
    expect(
      (await awaitMutateResponse(wired.supervisorToChild, "mc-flag")).result.ok,
    ).toBe(true);

    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "two",
          messageId: "<sync-2@example.com>",
          body: "two",
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 2);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-sync",
        runId: "run-x",
        op: "sync",
        mailbox: "INBOX",
        uidNext: status.value.uidNext,
        uidValidity: status.value.uidValidity,
        highestModSeq: status.value.highestModSeq,
      },
    });
    const synced = await respond("mc-sync");
    expect(synced.ok).toBe(true);
    if (!synced.ok || synced.op !== "sync") throw new Error("expected sync");
    expect(synced.value.fullResyncRequired).toBe(false);
    expect(synced.value.vanished).toEqual([]);
    expect(synced.value.newMessages).toEqual([{ uid: 2, mailbox: "INBOX" }]);
    expect(synced.value.changed).toEqual([
      { uid: 1, flags: ["\\Seen", "$Processed", "\\Flagged"] },
    ]);

    await wired.supervisor.shutdown();
  });

  test("an append with an unparseable date does not wedge the mailbox", async () => {
    const baseDir = await makeTempDir("supervisor-mailbox-append-date-");
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
    });
    const respond = (requestId: string) =>
      awaitCallResponse(wired.supervisorToChild, requestId);

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-bad-append",
        runId: "run-x",
        op: "append",
        mailbox: "INBOX",
        headers: {
          to: [MAILBOX_ADDRESS],
          messageId: "<bad-date@example.com>",
          date: "not-a-date",
        },
      },
    });
    const rejected = await respond("mc-bad-append");
    expect(rejected.ok).toBe(false);
    if (rejected.ok) throw new Error("expected a failed append");
    expect(rejected.condition).toBeUndefined();
    expect(rejected.reason).toContain("not-a-date");

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-good-append",
        runId: "run-x",
        op: "append",
        mailbox: "INBOX",
        headers: {
          from: "sender@example.com",
          to: [MAILBOX_ADDRESS],
          messageId: "<good-date@example.com>",
          date: "Tue, 01 Jan 2030 00:00:00 +0000",
          subject: "kept",
        },
        content: "still here",
      },
    });
    const appended = await respond("mc-good-append");
    expect(appended.ok).toBe(true);
    if (!appended.ok || appended.op !== "append") {
      throw new Error("expected append");
    }
    expect(appended.value).toEqual({ uid: 1, mailbox: "INBOX" });

    await wired.childSender.send({
      type: "mailbox.call.request",
      data: {
        requestId: "mc-headers",
        runId: "run-x",
        op: "fetchHeaders",
        ref: { uid: 1, mailbox: "INBOX" },
      },
    });
    const headers = await respond("mc-headers");
    expect(headers.ok).toBe(true);
    if (!headers.ok || headers.op !== "fetchHeaders") {
      throw new Error("expected fetchHeaders");
    }
    expect(headers.value.messageId).toBe("<good-date@example.com>");

    await wired.supervisor.shutdown();
  });

  const PARENT_ID = "<parent@example.com>";
  const PARENT_REFERENCES = [
    "<root@example.com>",
    "not-an-id",
    "<mid@example.com>",
  ];

  async function recordOutbound(opts: {
    label: string;
    sends: readonly {
      inReplyTo?: string;
      references?: readonly string[];
    }[];
  }): Promise<OutboundMessage[]> {
    const baseDir = await makeTempDir(opts.label);
    const sent: OutboundMessage[] = [];
    const mailBus = createMockMailBus();
    mailBus.sendOutbound = (_sender, message) => {
      sent.push(message);
      return Promise.resolve({
        messageId: "<outbound@example.com>",
        status: "delivered",
      });
    };
    const wired = await spawnWithRunStart({
      baseDir,
      statefulWrites: true,
      mailBus,
    });
    wired.mailBus.deliver(
      MAILBOX_ADDRESS,
      inboundDelivery(
        buildInboundMail({
          from: "sender@example.com",
          to: MAILBOX_ADDRESS,
          subject: "parent",
          messageId: PARENT_ID,
          body: "parent body",
          references: PARENT_REFERENCES,
        }),
      ),
    );
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    for (const [index, send] of opts.sends.entries()) {
      const requestId = `om-refs-${String(index)}`;
      await wired.childSender.send({
        type: "outbound.message",
        data: {
          requestId,
          senderAddress: MAILBOX_ADDRESS,
          message: {
            to: "recipient@example.com",
            type: "conversation.message",
            content: "reply",
            ...(send.inReplyTo !== undefined
              ? { inReplyTo: send.inReplyTo }
              : {}),
            ...(send.references !== undefined
              ? { references: [...send.references] }
              : {}),
          },
        },
      });
      const result = await waitForUpstreamPayload(
        wired.supervisorToChild,
        "outbound.result",
        (payload) => payload.data.requestId === requestId,
      );
      if (!result.data.result.ok) {
        throw new Error(`outbound send failed: ${result.data.result.reason}`);
      }
    }
    await wired.supervisor.shutdown();
    return sent;
  }

  // The child builds every reply's References from the exact message it
  // answers. The supervisor sends the chain the child named and never looks
  // a parent up in the mailbox by Message-ID, even when the parent is there.
  test("an outbound message keeps the References the child named", async () => {
    const sent = await recordOutbound({
      label: "supervisor-reply-references-kept-",
      sends: [
        { inReplyTo: PARENT_ID, references: ["<kept@example.com>", PARENT_ID] },
        { inReplyTo: PARENT_ID },
      ],
    });
    expect(sent[0]?.inReplyTo).toBe(PARENT_ID);
    expect(sent[0]?.references).toEqual(["<kept@example.com>", PARENT_ID]);
    expect(sent[1]?.inReplyTo).toBe(PARENT_ID);
    expect(sent[1]?.references).toBeUndefined();
  });

  test("dispatch pushes a per-run grants-updated before the run's trigger.fire", async () => {
    const baseDir = await makeTempDir("supervisor-barrier-ok-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    // The per-run sink reads the step's grants exactly as `spawn` does, but
    // per run rather than once per spawn. A new child gets its grants in the
    // `authority.set` frame, never in a `grants-updated`, so a
    // `grants-updated` on the child stream can only come from this per-run
    // barrier.
    const runStartCalls: Parameters<
      NonNullable<WorkflowSupervisorBindings["onRunStart"]>
    >[0][] = [];
    const onRunStart: WorkflowSupervisorBindings["onRunStart"] = async (
      args,
    ) => {
      runStartCalls.push(args);
      return seededSnapshot(baseDir, {
        stepOrder: ["step-1"],
      });
    };

    const wired = await spawnWithRunStart({ baseDir, onRunStart });

    // Spawn sends the child its grants in `authority.set`, not in a
    // `grants-updated`.
    expect(
      parseControlFrameTypes(wired.supervisorToChild.flushed()),
    ).not.toContain("grants-updated");

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("barrier-m1")),
    );

    const [firedRunId] = await waitForTriggerFireRunIds(
      wired.supervisorToChild,
      1,
    );
    if (firedRunId === undefined) {
      throw new Error("trigger.fire frame carried no runId");
    }

    // The barrier is load-bearing on ordering: the run's grants-updated
    // must appear on the child stream STRICTLY before its trigger.fire.
    const frameTypes = parseControlFrameTypes(
      wired.supervisorToChild.flushed(),
    );
    const grantsIdx = frameTypes.indexOf("grants-updated");
    const triggerIdx = frameTypes.indexOf("trigger.fire");
    expect(grantsIdx).toBeGreaterThanOrEqual(0);
    expect(triggerIdx).toBeGreaterThanOrEqual(0);
    expect(grantsIdx).toBeLessThan(triggerIdx);

    // The sink was consulted for the spawn's `authority.set` and once for
    // the barrier, both for this run with the supervisor's deployment id
    // stamped on.
    const call = {
      runId: firedRunId,
      anchorRunId: "run_deployment-x",
      stepIds: ["step-1"],
    };
    expect(runStartCalls).toEqual([call, call]);

    await wired.childSender.send({
      type: "terminal.event",
      data: { runId: firedRunId, seq: 0, kind: "RunCompleted", at: "test" },
    });
    await wired.supervisor.shutdown();
  });

  test("spawn sends authority.set as the child's first frame, with the run's grants and the credential mirror", async () => {
    const baseDir = await makeTempDir("supervisor-authority-spawn-");
    const runSnapshot = {
      steps: [
        {
          stepId: "step-1",
          grants: [{ id: "run-grant" }],
          contentHash: "run-hash",
        },
      ],
    };
    const runStartCalls: Parameters<
      NonNullable<WorkflowSupervisorBindings["onRunStart"]>
    >[0][] = [];
    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async (args) => {
        runStartCalls.push(args);
        return runSnapshot;
      },
      credentialDelivery: {
        bindings: [
          { handle: "gh", credentialId: "cred_a", consumer: "tool:@acme/x" },
        ],
        materials: [
          {
            credentialId: "cred_a",
            providerKey: "http",
            origin: "https://api.example.test",
            secret: "sk-a",
          },
        ],
      },
    });

    // The child reads its first frame before it resumes any run.
    const lines = wired.supervisorToChild.flushed();
    expect(parseControlFrameTypes(lines)[0]).toBe("authority.set");
    const [authority] = parseAuthoritySetFrames(lines);
    expect(authority?.snapshot?.steps[0]?.grants).toEqual([
      { id: "run-grant" },
    ]);
    expect(authority?.delivery?.materials.map((m) => m.credentialId)).toEqual([
      "cred_a",
    ]);
    // Read for the deployment's top-level run.
    expect(runStartCalls).toEqual([
      {
        runId: "run_deployment-x",
        anchorRunId: "run_deployment-x",
        stepIds: ["step-1"],
      },
    ]);
    // A new child gets no separate grants or credentials push.
    expect(parseControlFrameTypes(lines)).not.toContain("grants-updated");
    expect(parseControlFrameTypes(lines)).not.toContain("credentials-updated");

    await wired.supervisor.shutdown();
  });

  const noGrantsCases: [
    string,
    NonNullable<WorkflowSupervisorBindings["onRunStart"]>,
  ][] = [
    ["has no grants file yet", () => Promise.resolve(null)],
    [
      "fails its grants read",
      () => Promise.reject(new Error("run grants write failed")),
    ],
  ];
  test.each(noGrantsCases)(
    "a new child gets no grants snapshot when the run %s",
    async (_case, onRunStart) => {
      const baseDir = await makeTempDir("supervisor-authority-no-grants-");
      const wired = await spawnWithRunStart({ baseDir, onRunStart });

      const [authority] = parseAuthoritySetFrames(
        wired.supervisorToChild.flushed(),
      );
      expect(authority).toBeDefined();
      expect(authority?.snapshot).toBeNull();

      await wired.supervisor.shutdown();
    },
  );

  test("deliverSignal refreshes grants immediately before the signal frame", async () => {
    const baseDir = await makeTempDir("supervisor-signal-grants-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const onRunStart: WorkflowSupervisorBindings["onRunStart"] = async () =>
      seededSnapshot(baseDir, {
        stepOrder: ["step-1"],
      });
    const wired = await spawnWithRunStart({ baseDir, onRunStart });

    // A standing ("always") approval resolved for a parked run resumes it via
    // deliverSignal. The run's lowered grant floor must reach the child on the
    // same control FIFO STRICTLY before the resume signal, so the resumed run's
    // later calls to that tool observe the lowered floor rather than re-parking.
    await wired.supervisor.deliverSignal({
      runId: "run_deployment-x",
      signalName: "__signal__:corr-1",
      signalId: "sig_1",
      payload: { outcome: "approved" },
    });

    const frameTypes = parseControlFrameTypes(
      wired.supervisorToChild.flushed(),
    );
    const signalIdx = frameTypes.lastIndexOf("signal.deliver");
    expect(signalIdx).toBeGreaterThanOrEqual(0);
    expect(frameTypes[signalIdx - 1]).toBe("grants-updated");

    await wired.supervisor.shutdown();
  });

  test("deliverGrants skips without throwing when the child is not live", async () => {
    const baseDir = await makeTempDir("supervisor-deliver-grants-skip-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const onRunStart: WorkflowSupervisorBindings["onRunStart"] = async () =>
      seededSnapshot(baseDir, {
        stepOrder: ["step-1"],
      });
    const wired = await spawnWithRunStart({ baseDir, onRunStart });
    await wired.supervisor.shutdown();

    // After shutdown the child is gone. A mid-run grants refresh for a non-live
    // run is normal (the durable file governs the next barrier), so
    // deliverGrants no-ops rather than throwing.
    const result = await wired.supervisor.deliverGrants("run_deployment-x");
    expect(result).toBe("skipped");
  });

  test("the barrier pushes credentials-updated before trigger.fire when the deployment has credentials", async () => {
    const baseDir = await makeTempDir("supervisor-barrier-creds-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const onRunStart: WorkflowSupervisorBindings["onRunStart"] = async () =>
      seededSnapshot(baseDir, {
        stepOrder: ["step-1"],
      });
    const delivery = {
      bindings: [
        { handle: "gh", credentialId: "cred_a", consumer: "tool:@acme/tools" },
      ],
      materials: [
        {
          credentialId: "cred_a",
          providerKey: "http",
          origin: "https://api.example.test",
          secret: "sk-real",
        },
      ],
    };

    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart,
      credentialDelivery: delivery,
    });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("barrier-creds-m1")),
    );

    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);

    // The material lands on the child's control stream STRICTLY before the
    // trigger, so a tool that resolves a credential on the first step already
    // has it in its cell.
    const frameTypes = parseControlFrameTypes(
      wired.supervisorToChild.flushed(),
    );
    const credsIdx = frameTypes.indexOf("credentials-updated");
    const triggerIdx = frameTypes.indexOf("trigger.fire");
    expect(credsIdx).toBeGreaterThanOrEqual(0);
    expect(triggerIdx).toBeGreaterThanOrEqual(0);
    expect(credsIdx).toBeLessThan(triggerIdx);

    // And the delivered material is the deployment's, verbatim.
    const deliveries = parseCredentialsUpdatedFrames(
      wired.supervisorToChild.flushed(),
    );
    expect(deliveries).toContainEqual(delivery);

    await wired.supervisor.shutdown();
  });

  test("a mid-run revoke stays evicted across the pre-trigger barrier", async () => {
    // The durability guarantee: an eviction delivered via deliverCredentials
    // must not be undone by the barrier re-asserting the frozen deploy set. The
    // supervisor mirrors the live delivery, so the barrier re-asserts the
    // post-revoke set, not the deploy-time one.
    const baseDir = await makeTempDir("supervisor-revoke-durable-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const onRunStart: WorkflowSupervisorBindings["onRunStart"] = async () =>
      seededSnapshot(baseDir, {
        stepOrder: ["step-1"],
      });
    // The deploy delivery carries two credentials; cred_a also has a binding.
    const delivery = {
      bindings: [
        { handle: "gh", credentialId: "cred_a", consumer: "tool:@acme/tools" },
      ],
      materials: [
        {
          credentialId: "cred_a",
          providerKey: "http",
          origin: "https://api.example.test",
          secret: "sk-a",
        },
        {
          credentialId: "cred_b",
          providerKey: "http",
          origin: "https://api.example.test",
          secret: "sk-b",
        },
      ],
    };

    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart,
      credentialDelivery: delivery,
    });

    // Revoke cred_a mid-run (as the online DELETE/revoke path does).
    await wired.supervisor.deliverCredentials({
      delivery: { bindings: [], materials: [] },
      revoke: ["cred_a"],
    });

    // Fire a trigger: the pre-trigger barrier re-asserts the credential set.
    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("revoke-durable-m1")),
    );
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);

    // The barrier's re-assertion (the last credentials-updated frame) carries
    // the post-revoke set: cred_a is gone (material AND its binding), cred_b
    // survives. It does NOT re-add cred_a from the frozen deploy delivery.
    const deliveries = parseCredentialsUpdatedFrames(
      wired.supervisorToChild.flushed(),
    );
    const last = deliveries[deliveries.length - 1];
    expect(last).toBeDefined();
    expect(last?.materials.map((m) => m.credentialId)).toEqual(["cred_b"]);
    expect(last?.bindings).toEqual([]);

    await wired.supervisor.shutdown();
  });

  test("a throwing onRunStart fails the run and never fires its trigger", async () => {
    const baseDir = await makeTempDir("supervisor-barrier-fail-");
    // No seedStepGrants: the sink throws regardless, standing in for any
    // barrier failure (a broken read, an unauthorized run). The run must
    // fail LOUDLY -- the trigger is never fired against absent grants.
    const onRunStart: WorkflowSupervisorBindings["onRunStart"] = async () => {
      throw new Error("synthetic grants-barrier failure");
    };

    const wired = await spawnWithRunStart({ baseDir, onRunStart });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("barrier-fail-m1")),
    );

    // The failed run is settled through the claim-check pipeline: the
    // message moves to `consumed`. Wait on that observable settle.
    const address = "run_deployment-x@example.com";
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    // The barrier suppressed the trigger: NO trigger.fire and NO
    // grants-updated ever reached the child for the failed run.
    const frameTypes = parseControlFrameTypes(
      wired.supervisorToChild.flushed(),
    );
    expect(frameTypes).not.toContain("trigger.fire");
    expect(frameTypes).not.toContain("grants-updated");

    await wired.supervisor.shutdown();
  });

  // Inbound-mail ack/withhold mapping. `onMailMessage` returns a promise the
  // host propagates to the wire: resolve => send the durable-receipt ack,
  // reject => withhold it (the hub redelivers). These assert the mapping of
  // every enqueue disposition onto that boundary.
  test("durable receipt resolves for a fresh enqueue and for an already-present message", async () => {
    const baseDir = await makeTempDir("supervisor-ack-present-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    let mode: "enqueued" | "already-present" = "enqueued";
    const inboxPrimitives = inboxPrimitivesWithEnqueue(
      async (_store, _principal, _repoId, args) =>
        mode === "already-present"
          ? { outcome: "already-present", reason: "consumed" }
          : enqueuedOutcome(args),
    );
    const mailBus = createSettleableMailBus();
    const wired = await spawnWithRunStart({
      baseDir,
      inboxPrimitives,
      mailBus,
    });
    const address = "run_deployment-x@example.com";

    // A fresh enqueue is durably accepted -> the receipt resolves (ack).
    await expect(
      mailBus.settle(
        address,
        inboundDelivery(new TextEncoder().encode("m-fresh")),
      ),
    ).resolves.toBeUndefined();

    // An already-present message is also durably accounted for -> ack, and the
    // hub stops retrying (no infinite retry on a message the sidecar holds).
    mode = "already-present";
    await expect(
      mailBus.settle(
        address,
        inboundDelivery(new TextEncoder().encode("m-dup")),
      ),
    ).resolves.toBeUndefined();

    await wired.supervisor.shutdown();
  });

  test("a redelivery that finds its message still in the inbox wakes dispatch", async () => {
    const baseDir = await makeTempDir("supervisor-redelivery-wake-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const memory = createMemoryInboxPrimitives();
    // The first enqueue lands its entry and then fails before it wakes
    // dispatch, as a crash right after the write would.
    let failAfterLanding = true;
    const inboxPrimitives: MemoryInboxPrimitives = {
      ...memory,
      async enqueueInbox(store, principal, repoId, args) {
        const outcome = await memory.enqueueInbox(
          store,
          principal,
          repoId,
          args,
        );
        if (failAfterLanding) {
          failAfterLanding = false;
          throw new Error("ref landed but was not synced");
        }
        return outcome;
      },
    };
    const mailBus = createSettleableMailBus();
    const wired = await spawnWithRunStart({
      baseDir,
      inboxPrimitives,
      mailBus,
    });
    const address = "run_deployment-x@example.com";
    const delivery = () =>
      inboundDelivery(new TextEncoder().encode("m-landed"));

    await expect(mailBus.settle(address, delivery())).rejects.toThrow(
      /not synced/,
    );
    await expect(mailBus.settle(address, delivery())).resolves.toBeUndefined();

    await memory.awaitState(() => memory.snapshot(address).inbox.size === 0);
    await wired.supervisor.shutdown();
  });

  // Its redelivery acks on finding the entry, so a step in `mail_wait`
  // sees the mail only if the failed call committed it to the mailbox.
  test("an enqueue whose ref lands but cannot be synced commits its mail to the mailbox once", async () => {
    const baseDir = await makeTempDir("supervisor-enqueue-not-durable-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const memory = createMemoryInboxPrimitives();
    let failAfterLanding = true;
    const inboxPrimitives: MemoryInboxPrimitives = {
      ...memory,
      async enqueueInbox(store, principal, repoId, args) {
        const outcome = await memory.enqueueInbox(
          store,
          principal,
          repoId,
          args,
        );
        if (failAfterLanding) {
          failAfterLanding = false;
          throw new WriteNotDurableError(
            new RefNotDurableError(
              "refs/heads/events",
              "a".repeat(40),
              new Error("fsync failed"),
            ),
            { commitSha: "a".repeat(40), newlyTerminalRuns: [] },
          );
        }
        return outcome;
      },
    };
    const mailBus = createSettleableMailBus();
    const wired = await spawnWithRunStart({
      baseDir,
      inboxPrimitives,
      mailBus,
      statefulWrites: true,
    });
    const raw = buildInboundMail({
      from: "sender@example.com",
      to: MAILBOX_ADDRESS,
      subject: "hello",
      messageId: "<not-durable@example.com>",
      body: "first turn",
    });

    await expect(
      mailBus.settle(MAILBOX_ADDRESS, inboundDelivery(raw)),
    ).rejects.toThrow(/not durable/);
    await waitForUpstreamPayloads(wired.supervisorToChild, "mailbox.notify", 1);
    await expect(
      mailBus.settle(MAILBOX_ADDRESS, inboundDelivery(raw)),
    ).resolves.toBeUndefined();

    await memory.awaitState(
      () => memory.snapshot(MAILBOX_ADDRESS).inbox.size === 0,
    );
    const notifies = parseMailboxNotifies(wired.supervisorToChild.flushed());
    expect(notifies.map((notify) => notify.headers.messageId)).toEqual([
      "<not-durable@example.com>",
    ]);
    await wired.supervisor.shutdown();
  });

  test("durable receipt rejects for a transient failure and a stale refusal, and self-heals on redelivery", async () => {
    const baseDir = await makeTempDir("supervisor-withhold-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    let onEnqueue: (args: {
      address: string;
      messageId: string;
      authenticatedSender: string;
      receivedAt: number;
    }) => Promise<EnqueueInboxOutcome> = () => {
      throw new Error("disk exploded");
    };
    const inboxPrimitives = inboxPrimitivesWithEnqueue(
      async (_store, _principal, _repoId, args) => onEnqueue(args),
    );
    const mailBus = createSettleableMailBus();
    const wired = await spawnWithRunStart({
      baseDir,
      inboxPrimitives,
      mailBus,
    });
    const address = "run_deployment-x@example.com";

    // (a) A transient failure -> the receipt rejects, so no ack is sent and the
    // hub redelivers.
    await expect(
      mailBus.settle(address, inboundDelivery(new TextEncoder().encode("m-1"))),
    ).rejects.toThrow(/disk exploded/);

    // (b) A stale refusal also withholds, and surfaces as its own loud type
    // rather than blending into generic failure noise.
    onEnqueue = () => {
      throw new StaleInboxEnqueueError("claim_check_stale_enqueue: synthetic");
    };
    let staleCause: unknown;
    try {
      await mailBus.settle(
        address,
        inboundDelivery(new TextEncoder().encode("m-1")),
      );
    } catch (err) {
      staleCause = err;
    }
    expect(staleCause).toBeInstanceOf(StaleInboxEnqueueError);

    // (c) Self-heal: the same message, redelivered once the failure clears,
    // enqueues on a fresh receivedAt and the receipt resolves (ack).
    onEnqueue = (args) => enqueuedOutcome(args);
    await expect(
      mailBus.settle(address, inboundDelivery(new TextEncoder().encode("m-1"))),
    ).resolves.toBeUndefined();

    await wired.supervisor.shutdown();
  });

  test("durable receipt rejects when the supervisor is not accepting mail (phase-drop)", async () => {
    const baseDir = await makeTempDir("supervisor-phase-drop-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    // enqueue would resolve if it were reached; the phase gate must reject
    // first, without touching the inbox.
    const inboxPrimitives = inboxPrimitivesWithEnqueue(
      async (_store, _principal, _repoId, args) => enqueuedOutcome(args),
    );
    const mailBus = createSettleableMailBus();
    const wired = await spawnWithRunStart({
      baseDir,
      inboxPrimitives,
      mailBus,
    });
    await wired.supervisor.shutdown();

    // The bus retained the handler, so this drives onMailMessage's own phase
    // gate: phase is "stopped", so it rejects BEFORE calling enqueue -> the
    // ack is withheld and the hub redelivers into a live generation later.
    await expect(
      mailBus.settle(
        "run_deployment-x@example.com",
        inboundDelivery(new TextEncoder().encode("m-late")),
      ),
    ).rejects.toThrow(/not accepted: supervisor phase/);
  });

  // Harness for the ready-timeout tests: an injected FakeTimer registry
  // (deterministic, per greybeard's ruling against real timers) plus a
  // controllable child whose control reader the test can close to model a
  // child that exits before signalling ready. `createdTimers` retains every
  // timer even after it is cleared, so a test can capture the ready deadline
  // and later assert it was cancelled.
  // Report a fake child's definition, as a real child does once it has
  // loaded, on a fresh sender over the child's control stream.
  type DefinitionResult =
    | { ok: true; projection: unknown }
    | { ok: false; error: string };

  async function reportChildDefinition(
    childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>,
    spawnEnv: Record<string, string>,
    result: DefinitionResult = { ok: true, projection: TEST_DEFINITION },
  ): Promise<void> {
    const channelId = spawnEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childIpcKeyPair = await generateKeyPair();
    await createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    }).send({
      type: "definition",
      data: {
        childPid: 4321,
        childPublicKey: hexEncode(childIpcKeyPair.publicKey),
        result,
      },
    });
  }

  async function makeReadyTimeoutHarness(readyTimeoutMs: number) {
    type FakeTimer = { cb: () => void; ms: number; cancelled: boolean };
    const timers = new Set<FakeTimer>();
    const createdTimers: FakeTimer[] = [];
    // Arming a timer is the event `waitForReadyDeadline` waits on; the
    // registry it reads only grows when `setTimer` is called.
    const timerChanges = createChangeNotifier();

    const baseDir = await makeTempDir("supervisor-ready-timeout-");
    const supervisorIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    const killSignals: string[] = [];

    const spawned = Promise.withResolvers<Record<string, string>>();
    const spawner: SubprocessSpawner = ({ env }) => {
      spawned.resolve(env);
      return {
        pid: 5150,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: (signal) => {
          killSignals.push(
            typeof signal === "string" ? signal : String(signal ?? ""),
          );
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    const mailBus = createMockMailBus();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({ sig: new Uint8Array(64), principalKind: "supervisor" }),
      mailBus,
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      readyTimeoutMs,
      setTimer: (cb, ms) => {
        const t: FakeTimer = { cb, ms, cancelled: false };
        timers.add(t);
        createdTimers.push(t);
        timerChanges.notify();
        return t;
      },
      clearTimer: (handle) => {
        if (handle === null || typeof handle !== "object") return;
        for (const t of timers) {
          if (t === handle) {
            t.cancelled = true;
            timers.delete(t);
            return;
          }
        }
      },
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    // The spawn arms one deadline for the child's definition report and,
    // once that arrives, a second for its `ready`. Resolve once the nth is
    // armed (which happens after the spawner is invoked, so this also
    // confirms the child spawned).
    async function waitForDeadline(nth: number): Promise<FakeTimer> {
      const armed = () =>
        createdTimers.filter((x) => x.ms === readyTimeoutMs)[nth];
      await timerChanges.until(() => armed() !== undefined);
      const deadline = armed();
      if (deadline === undefined) {
        throw new Error("handshake deadline timer missing after it was armed");
      }
      return deadline;
    }

    return {
      supervisor,
      killSignals,
      childToSupervisor,
      reportDefinition: async () => {
        await reportChildDefinition(childToSupervisor, await spawned.promise);
      },
      waitForDefinitionDeadline: () => waitForDeadline(0),
      waitForReadyDeadline: () => waitForDeadline(1),
    };
  }

  const readyTimeoutSpawnOpts = {
    definitionHash: TEST_DEFINITION_HASH,

    onInferenceEvent: () => {
      /* unused in the ready-timeout tests */
    },
  };

  test("spawn times out waiting for the child's definition, kills the child, and clears the deadline", async () => {
    const h = await makeReadyTimeoutHarness(6_666);
    // Never report the definition. Spawn blocks on it until the deadline.
    const spawnPromise = h.supervisor.spawn(readyTimeoutSpawnOpts);
    const definitionDeadline = await h.waitForDefinitionDeadline();
    definitionDeadline.cb();

    await expect(spawnPromise).rejects.toThrow(
      /child did not report its definition within 6666ms; killed/,
    );
    expect(h.killSignals).toContain("SIGTERM");
    expect(definitionDeadline.cancelled).toBe(true);
  });

  test("spawn times out, kills the child, rejects, and clears the ready deadline", async () => {
    const h = await makeReadyTimeoutHarness(7_777);
    // Report the definition but never send `ready`. Spawn blocks on the
    // handshake until the deadline.
    const spawnPromise = h.supervisor.spawn(readyTimeoutSpawnOpts);
    await h.reportDefinition();
    const readyDeadline = await h.waitForReadyDeadline();
    readyDeadline.cb();

    await expect(spawnPromise).rejects.toThrow(
      /child did not emit ready within 7777ms; killed/,
    );
    expect(h.killSignals).toContain("SIGTERM");
    // The unconditional deadline-timer clear ran on the timeout path.
    expect(readyDeadline.cancelled).toBe(true);
  });

  test("spawn clears the ready deadline when the child exits before ready", async () => {
    const h = await makeReadyTimeoutHarness(8_888);
    const spawnPromise = h.supervisor.spawn(readyTimeoutSpawnOpts);
    await h.reportDefinition();
    const readyDeadline = await h.waitForReadyDeadline();

    // The child exits before signalling ready: closing the control reader
    // ends `waitForReady`, rejecting the ready promise. Because the outcomes
    // are folded to values, the race resolves to the failed outcome rather
    // than rejecting, so the unconditional deadline-timer clear still runs.
    // A race that rejected here would skip the clear and leak an armed
    // deadline that keeps the event loop alive for up to readyTimeoutMs.
    h.childToSupervisor.close();

    await expect(spawnPromise).rejects.toThrow(
      /control channel ended before child emitted ready/,
    );
    expect(readyDeadline.cancelled).toBe(true);
  });

  // A spawn that throws AFTER the OS child is running but BEFORE the
  // supervisor reaches the ready handshake must not orphan the child or
  // leave the mail address registered. `shutdownInternal` owns that
  // teardown once the state record enters "starting"; the spawn body
  // routes every post-seam throw through it.
  async function makePreRegistrationFailureHarness(opts: {
    failSubscribe?: boolean;
    failLayoutSteps?: boolean;
    definition?: DefinitionResult;
  }) {
    const baseDir = await makeTempDir("supervisor-spawn-leak-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const supervisorIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    const killSignals: string[] = [];
    const spawned = Promise.withResolvers<Record<string, string>>();
    const spawner: SubprocessSpawner = ({ env }) => {
      spawned.resolve(env);
      return {
        pid: 4321,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: (signal) => {
          killSignals.push(
            typeof signal === "string" ? signal : String(signal ?? ""),
          );
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };
    const mailBus = createMockMailBus();
    const bindingsMailBus: MailBusBindings = {
      ...mailBus,
      subscribeMailForAddress:
        opts.failSubscribe === true
          ? () => {
              throw new Error("injected subscribe failure");
            }
          : mailBus.subscribeMailForAddress,
    };
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({ sig: new Uint8Array(64), principalKind: "supervisor" }),
      mailBus: bindingsMailBus,
    });
    let layoutCalls = 0;
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      layoutSteps: (definition) => {
        layoutCalls += 1;
        return baseBindings.layoutSteps(definition);
      },
      ...(opts.failLayoutSteps === true
        ? {
            layoutSteps: () =>
              Promise.reject(new Error("injected layoutSteps failure")),
          }
        : {}),
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));
    return {
      // Start the spawn and report the child's definition, so it gets as
      // far as the injected failure.
      spawn: async () => {
        const spawning = supervisor.spawn(preRegistrationSpawnOpts);
        spawning.catch(() => undefined);
        await reportChildDefinition(
          childToSupervisor,
          await spawned.promise,
          opts.definition,
        );
        return spawning;
      },
      killSignals,
      registered: mailBus.registered,
      layoutCalls: () => layoutCalls,
      sentToChild: () => supervisorToChild.flushed(),
    };
  }

  const preRegistrationSpawnOpts = {
    definitionHash: TEST_DEFINITION_HASH,

    onInferenceEvent: () => {
      /* unused in the pre-registration failure tests */
    },
  };

  test("a spawn whose mail subscription throws kills the child and releases the address", async () => {
    const h = await makePreRegistrationFailureHarness({ failSubscribe: true });
    await expect(h.spawn()).rejects.toThrow("injected subscribe failure");
    // The address was registered just before subscribe threw; the
    // teardown must unregister it so no orphaned registration survives.
    expect(h.registered()).toHaveLength(0);
    expect(h.killSignals.length).toBeGreaterThan(0);
  });

  test("a spawn whose step layout throws kills the child", async () => {
    const h = await makePreRegistrationFailureHarness({
      failLayoutSteps: true,
    });
    await expect(h.spawn()).rejects.toThrow("injected layoutSteps failure");
    expect(h.registered()).toHaveLength(0);
    expect(h.killSignals.length).toBeGreaterThan(0);
  });

  // The child runs author code, so the supervisor checks its report itself:
  // a bad report fails the spawn before the host lays out any step or the
  // child receives its authority.
  test.each([
    {
      name: "a definition that does not hash to the approved hash",
      definition: {
        ok: true as const,
        projection: { ...TEST_DEFINITION, id: "a-different-workflow" },
      },
      error: /not the approved/,
    },
    {
      name: "a malformed definition",
      definition: { ok: true as const, projection: { id: 42 } },
      error: /reported a malformed definition/,
    },
    {
      name: "its own load failure",
      definition: { ok: false as const, error: "closure blew up" },
      error: /could not load its definition: closure blew up/,
    },
  ])(
    "a spawn whose child reports $name kills the child before any layout or authority",
    async ({ definition, error }) => {
      const h = await makePreRegistrationFailureHarness({ definition });
      await expect(h.spawn()).rejects.toThrow(error);
      expect(h.layoutCalls()).toBe(0);
      expect(h.sentToChild()).toHaveLength(0);
      expect(h.registered()).toHaveLength(0);
      expect(h.killSignals.length).toBeGreaterThan(0);
    },
  );

  test("drain() forwards the `drain` control frame and arms a drainTimeout accumulator per in-flight run", async () => {
    const baseDir = await makeTempDir("supervisor-drain-arm-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();

    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 9999,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    // Mock accumulator factory the supervisor's `drain()` should
    // consult. Each invocation records the opts and returns a
    // controllable stub whose `start`/`stop` calls are visible to the
    // test. The factory shape matches `createDrainTimeoutAccumulator`
    // exactly so the supervisor binds it through the public
    // `WorkflowSupervisorBindings.drainTimeoutAccumulatorFactory`
    // slot.
    type StubAccumulator = DrainTimeoutAccumulator & {
      __opts: DrainTimeoutOpts;
      __startCount: number;
      __stopCount: number;
    };
    const stubs: StubAccumulator[] = [];
    const factory: DrainTimeoutAccumulatorFactory = (opts) => {
      const stub: StubAccumulator = {
        __opts: opts,
        __startCount: 0,
        __stopCount: 0,
        start() {
          this.__startCount += 1;
        },
        pause() {
          /* unused by the supervisor's arming path */
        },
        resume() {
          /* unused by the supervisor's arming path */
        },
        stop() {
          this.__stopCount += 1;
        },
        accumulatedMs() {
          return 0;
        },
        get escalated() {
          return false;
        },
        disposed() {
          return Promise.resolve();
        },
      };
      stubs.push(stub);
      return stub;
    };

    const mailBus = createMockMailBus();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus,
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      drainTimeoutAccumulatorFactory: factory,
      drainTimeoutMs: 7_500,
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: () => {
        /* unused in this test */
      },
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 9999,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    // Two pre-ready messages. The supervisor's FIFO inbox queue
    // serializes dispatch: only one run is in-flight at a time. By
    // the time `drain()` is called below, the second message may
    // still be mid-dispatch behind the first's `markConsumed`. The
    // accumulator count reflects whichever in-flight runIds remain.
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("drain-msg-A")),
    );
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("drain-msg-B")),
    );
    await childSender.send({ type: "ready" });
    await spawnPromise;

    // No accumulators armed yet -- drain has not been called.
    expect(stubs).toHaveLength(0);

    // Wait for the dispatch loop to dequeue the first buffered mail
    // and forward its `trigger.fire`. The H-S1 contract gates the
    // dispatch loop's first iteration on the spawn-time replayDone;
    // without polling for the forwarded frame the test would call
    // `drain()` while the child tracks no run yet and no
    // accumulator would arm.
    await waitForTriggerFireRunIds(supervisorToChild, 1);
    expect(
      parseTriggerFireRunIds(supervisorToChild.flushed()).length,
    ).toBeGreaterThanOrEqual(1);

    await supervisor.drain({ deadlineMs: 7_500 });

    // The supervisor's `drain` control frame landed on the
    // supervisor-to-child stream alongside the buffered-mail
    // `trigger.fire` frames. The FIFO claim-check pipeline keeps the
    // dispatch loop running concurrently with `drain()`, so a fresh
    // `trigger.fire` can land before or after the drain frame; find
    // the drain frame by payload type rather than indexing the tail.
    const forwarded = supervisorToChild.flushed();
    expect(forwarded.length).toBeGreaterThanOrEqual(2);
    const SignedFrame = type({
      envelope: {
        seq: "number",
        channelId: "string",
        payload: {
          type: "string",
          "+": "ignore",
        },
        "+": "ignore",
      },
      "+": "ignore",
    });
    const drainFrame = (() => {
      for (const line of forwarded) {
        const parsed = SignedFrame(JSON.parse(line));
        if (parsed instanceof type.errors) continue;
        if (parsed.envelope.payload.type === "drain") return parsed;
      }
      throw new Error("no drain frame observed on supervisor-to-child stream");
    })();
    expect(drainFrame.envelope.payload).toMatchObject({
      type: "drain",
      data: { deadlineMs: 7_500 },
    });

    // The FIFO inbox queue serializes dispatch: one run is in-flight
    // at a time. The drain() call observes exactly one in-flight run
    // (whichever message was mid-dispatch when the loop awaited
    // `waitForRunTerminal`) and arms one accumulator for it. The
    // second message stays in the inbox until the first completes.
    expect(stubs.length).toBeGreaterThanOrEqual(1);
    for (const stub of stubs) {
      expect(stub.__startCount).toBe(1);
      expect(stub.__stopCount).toBe(0);
      expect(typeof stub.__opts.commitCancel).toBe("function");
      expect(stub.__opts.drainTimeoutMs).toBe(7_500);
      expect(typeof stub.__opts.runId).toBe("string");
      expect(stub.__opts.runId.length).toBeGreaterThan(0);
    }
    const runIds = stubs.map((s) => s.__opts.runId);
    expect(new Set(runIds).size).toBe(stubs.length);

    // Shutdown stops every armed accumulator before tearing the
    // child down.
    await supervisor.shutdown();
    for (const stub of stubs) {
      expect(stub.__stopCount).toBe(1);
    }
  });

  test("drain() escalates via signAsPrincipal when the accumulator's timeout fires", async () => {
    // Production-shaped wiring: bind the real
    // `createDrainTimeoutAccumulator` and observe the
    // `CancelRequested{origin: "supervisor-drain"}` commit landing on
    // the stub RepoStore's write side after the supervisor's fake
    // clock advances past the configured `drainTimeoutMs`. This is
    // the supervisor-equivalent of the in-process round-trip the
    // 13c integration test exercises.
    const baseDir = await makeTempDir("supervisor-drain-escalate-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 8888,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    type FakeTimer = { cb: () => void; ms: number; cancelled: boolean };
    const timers = new Set<FakeTimer>();
    let fakeNow = 1_700_000_000_000;
    const observedWrites: {
      principal: { kind: string };
      repoId: RepoId;
      ref: string;
      files: Record<string, string | Uint8Array>;
    }[] = [];
    // The captured commit is the event the escalation assertion waits on: the
    // accumulator's CancelRequested reaches this test only as a write.
    const writeChanges = createChangeNotifier();

    const mailBus = createMockMailBus();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus,
      onWrite: (args) => {
        observedWrites.push(args);
        writeChanges.notify();
      },
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      drainTimeoutMs: 1_000,
      now: () => fakeNow,
      setTimer: (cb, ms) => {
        const t: FakeTimer = { cb, ms, cancelled: false };
        timers.add(t);
        return t;
      },
      clearTimer: (handle) => {
        if (handle === null || typeof handle !== "object") return;
        for (const t of timers) {
          if (t === handle) {
            t.cancelled = true;
            timers.delete(t);
            return;
          }
        }
      },
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: () => {
        /* unused in this test */
      },
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 8888,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("escalate-msg")),
    );
    await childSender.send({ type: "ready" });
    await spawnPromise;

    // Wait for the dispatch loop to forward the buffered mail's
    // `trigger.fire` so the child tracks the run when `drain()`
    // arms its accumulator. With the H-S1 replayDone gate the first
    // dispatch is no longer synchronous with `await spawnPromise`.
    await waitForTriggerFireRunIds(supervisorToChild, 1);
    expect(
      parseTriggerFireRunIds(supervisorToChild.flushed()).length,
    ).toBeGreaterThanOrEqual(1);

    await supervisor.drain({ deadlineMs: 1_000 });
    // The dispatch's backstop shares the timer host; only the accumulator's
    // timer runs for the drain's deadline.
    const due = [...timers].filter((t) => t.ms === 1_000);
    expect(due.length).toBe(1);
    // Advance the fake clock past the timeout and fire the
    // accumulator's pending timer.
    fakeNow += 1_000;
    for (const t of due) {
      if (t.cancelled) continue;
      timers.delete(t);
      t.cb();
    }
    // The accumulator's escalation committed a CancelRequested event
    // through the supervisor's substrate handle. Filter to the write that
    // carries the event rather than coupling this assertion to other
    // substrate maintenance writes.
    const eventWrites = () =>
      observedWrites.filter((w) =>
        Object.keys(w.files).some((k) => k.includes("/events/")),
      );
    await writeChanges.until(() => eventWrites().length >= 1);
    const writesWithEvents = eventWrites();
    expect(writesWithEvents.length).toBe(1);
    const write = writesWithEvents[0];
    if (write === undefined) {
      throw new Error("no CancelRequested commit captured");
    }
    expect(write.principal.kind).toBe("supervisor");
    expect(write.repoId).toEqual({
      kind: "workflow-run",
      id: "run_deployment-x",
    });
    const eventEntry = Object.entries(write.files).find(([k]) =>
      k.includes("/events/"),
    );
    if (eventEntry === undefined) {
      throw new Error("no event blob captured in the commit");
    }
    const [, blobBytes] = eventEntry;
    const blobJson =
      typeof blobBytes === "string"
        ? blobBytes
        : new TextDecoder().decode(blobBytes);
    const blob = readCancelRequestedBlob(blobJson);
    expect(blob.type).toBe("CancelRequested");
    expect(blob.origin).toBe("supervisor-drain");
    expect(blob.signature.principalKind).toBe("supervisor");

    await supervisor.shutdown();
  });

  test("requestCancel signs CancelRequested via signAsPrincipal for every origin", async () => {
    const baseDir = await makeTempDir("supervisor-cancel-");
    const signSpyCalls: { kind: string; payload: Uint8Array }[] = [];
    const observedWrites: {
      principal: { kind: string };
      repoId: RepoId;
      ref: string;
      files: Record<string, string | Uint8Array>;
    }[] = [];
    const bindings = await buildBindings({
      baseDir,
      spawner: () => {
        throw new Error("spawn not invoked in cancel test");
      },
      signSpy: (kind, payload) => {
        signSpyCalls.push({ kind, payload });
        // Synthetic 64-byte signature with the run id encoded in the
        // first bytes so the test asserts which call produced it.
        const sig = new Uint8Array(64);
        sig[0] = signSpyCalls.length;
        return { sig, principalKind: "supervisor" };
      },
      mailBus: createMockMailBus(),
      onWrite: (args) => observedWrites.push(args),
    });
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const origins = [
      "self",
      "supervisor-drain",
      "supervisor-operator",
      "hub-admin",
    ] as const;
    for (const origin of origins) {
      const result = await supervisor.requestCancel({
        runId: `run-${origin}`,
        origin,
        reason: `reason for ${origin}`,
        at: "2026-01-01T00:00:00.000Z",
      });
      expect(result.commitSha).toBe("deadbeefcafef00d");
    }

    // Every origin flows through the supervisor's signing callback
    // with principal kind `"supervisor"`. The kind-handler-side
    // principal-vs-origin map for hub-admin is enforced when the
    // push is presented; the supervisor's signing path itself does
    // not vary by origin.
    expect(signSpyCalls.length).toBe(origins.length);
    for (const call of signSpyCalls) {
      expect(call.kind).toBe("supervisor");
      expect(call.payload).toBeInstanceOf(Uint8Array);
      const text = new TextDecoder().decode(call.payload);
      expect(text).toContain("CancelRequested");
    }

    expect(observedWrites.length).toBe(origins.length);
    for (const write of observedWrites) {
      expect(write.principal.kind).toBe("supervisor");
      expect(write.repoId).toEqual({
        kind: "workflow-run",
        id: "run_deployment-x",
      });
    }
    const firstWrite = observedWrites[0];
    if (firstWrite === undefined) {
      throw new Error("no observed writes captured");
    }
    const firstEntry = Object.entries(firstWrite.files)[0];
    if (firstEntry === undefined) {
      throw new Error("first write produced no files");
    }
    const [, firstBytes] = firstEntry;
    const firstJson =
      typeof firstBytes === "string"
        ? firstBytes
        : new TextDecoder().decode(firstBytes);
    const onDisk = readCancelRequestedBlob(firstJson);
    expect(onDisk.type).toBe("CancelRequested");
    expect(onDisk.origin).toBe("self");
    expect(onDisk.signature.principalKind).toBe("supervisor");
    expect(onDisk.signature.sig).toMatch(/^01[0-9a-f]+$/);
  });

  test("requestCancel reports a committed cancellation when the child wakeup fails", async () => {
    const baseDir = await makeTempDir("supervisor-cancel-wakeup-");
    let failWakeup = false;
    let committed = 0;
    const wired = await spawnWithRunStart({
      baseDir,
      failControlWrite: () => failWakeup,
      onWrite: (args) => {
        if (args.message.startsWith("append CancelRequested")) committed += 1;
      },
    });

    const cancellation = wired.supervisor.requestCancel({
      runId: "run_deployment-x",
      origin: "supervisor-operator",
      reason: "Stop",
      at: new Date().toISOString(),
    });
    await waitForUpstreamPayloads(wired.supervisorToChild, "cancel.prepare", 1);
    failWakeup = true;
    await wired.childSender.send({
      type: "cancel.prepared",
      data: { requestId: "cancel-1" },
    });

    expect((await cancellation).commitSha).toBe("deadbeefcafef00d");
    expect(committed).toBe(1);
    failWakeup = false;
    await wired.supervisor.shutdown();
  });

  test("drain() threads the per-cohort terminal broadcaster into each accumulator's opts", async () => {
    const baseDir = await makeTempDir("supervisor-drain-terminal-source-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      return {
        pid: 7777,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    type StubAccumulator = DrainTimeoutAccumulator & {
      __opts: DrainTimeoutOpts;
    };
    const stubs: StubAccumulator[] = [];
    const factory: DrainTimeoutAccumulatorFactory = (opts) => {
      const stub: StubAccumulator = {
        __opts: opts,
        start() {
          /* unused */
        },
        pause() {
          /* unused */
        },
        resume() {
          /* unused */
        },
        stop() {
          /* unused */
        },
        accumulatedMs() {
          return 0;
        },
        get escalated() {
          return false;
        },
        disposed() {
          return Promise.resolve();
        },
      };
      stubs.push(stub);
      return stub;
    };

    const mailBus = createMockMailBus();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus,
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      drainTimeoutAccumulatorFactory: factory,
      drainTimeoutMs: 5_000,
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: () => undefined,
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 7777,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("term-msg-A")),
    );
    await childSender.send({ type: "ready" });
    await spawnPromise;
    // Wait for the dispatch loop to forward the buffered mail's
    // `trigger.fire` so the child tracks the run when `drain()`
    // arms its accumulator. The H-S1 replayDone gate moves the first
    // dispatch off the `await spawnPromise` critical path.
    await waitForTriggerFireRunIds(supervisorToChild, 1);
    expect(
      parseTriggerFireRunIds(supervisorToChild.flushed()).length,
    ).toBeGreaterThanOrEqual(1);
    await supervisor.drain({ deadlineMs: 5_000 });

    // The supervisor's per-cohort terminal broadcaster always backs
    // the accumulator's terminal-event source; the accumulator factory
    // sees a non-undefined slot and can mint a per-runId iterator
    // through it.
    expect(stubs).toHaveLength(1);
    const stub = stubs[0];
    if (stub === undefined) throw new Error("expected one stub accumulator");
    expect(stub.__opts.terminalEventSource).toBeDefined();
    const factorySource = stub.__opts.terminalEventSource;
    if (factorySource === undefined) {
      throw new Error(
        "expected accumulator opts to carry a terminalEventSource",
      );
    }
    const iterable = factorySource(stub.__opts.runId);
    const iter = iterable[Symbol.asyncIterator]();
    await iter.return?.(undefined);

    await supervisor.shutdown();
  });

  test("drain() arms the broadcaster-backed accumulator source on the active cohort", async () => {
    const baseDir = await makeTempDir("supervisor-drain-no-term-source-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      return {
        pid: 6666,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    type StubAccumulator = DrainTimeoutAccumulator & {
      __opts: DrainTimeoutOpts;
    };
    const stubs: StubAccumulator[] = [];
    const factory: DrainTimeoutAccumulatorFactory = (opts) => {
      const stub: StubAccumulator = {
        __opts: opts,
        start() {
          /* unused */
        },
        pause() {
          /* unused */
        },
        resume() {
          /* unused */
        },
        stop() {
          /* unused */
        },
        accumulatedMs() {
          return 0;
        },
        get escalated() {
          return false;
        },
        disposed() {
          return Promise.resolve();
        },
      };
      stubs.push(stub);
      return stub;
    };

    const mailBus = createMockMailBus();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus,
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      drainTimeoutAccumulatorFactory: factory,
      drainTimeoutMs: 5_000,
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: () => undefined,
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 6666,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("no-term-msg")),
    );
    await childSender.send({ type: "ready" });
    await spawnPromise;
    // Wait for the dispatch loop to forward the buffered mail's
    // `trigger.fire` so the child tracks the run when `drain()`
    // arms its accumulator. The H-S1 replayDone gate moves the first
    // dispatch off the `await spawnPromise` critical path.
    await waitForTriggerFireRunIds(supervisorToChild, 1);
    expect(
      parseTriggerFireRunIds(supervisorToChild.flushed()).length,
    ).toBeGreaterThanOrEqual(1);
    await supervisor.drain({ deadlineMs: 5_000 });

    expect(stubs).toHaveLength(1);
    const stub = stubs[0];
    if (stub === undefined) throw new Error("expected one stub accumulator");
    // The supervisor owns the per-cohort terminal broadcaster; the
    // accumulator factory always receives a non-undefined terminal
    // source backed by the active cohort's broadcaster. There is no
    // path through the supervisor today that leaves the accumulator
    // on timer-only settlement -- the broadcaster supplants the
    // pre-binding behaviour wholesale.
    expect(stub.__opts.terminalEventSource).toBeDefined();

    await supervisor.shutdown();
  });

  test("drain() is a no-op when the supervisor is idle (no spawn has run)", async () => {
    // Pins the defensive contract for an inbound drain.deliver frame
    // that lands while the supervisor has no in-flight runs to escalate
    // (e.g. the deployment's only run already reached a terminal
    // state). `drain` returns silently in `idle`/`stopping`/`stopped`,
    // does not throw, does not forward a `drain` control frame to a
    // dead child, and does not arm any accumulators. This is the
    // contract higher-level host shutdown sequences depend on -- they
    // call `drain` unconditionally without sniffing the phase.
    const baseDir = await makeTempDir("supervisor-drain-idle-");
    const accumulatorInvocations: DrainTimeoutOpts[] = [];
    const accumulatorFactory: DrainTimeoutAccumulatorFactory = (opts) => {
      accumulatorInvocations.push(opts);
      const stub: DrainTimeoutAccumulator = {
        start() {
          /* unused */
        },
        pause() {
          /* unused */
        },
        resume() {
          /* unused */
        },
        stop() {
          /* unused */
        },
        accumulatedMs() {
          return 0;
        },
        get escalated() {
          return false;
        },
        disposed() {
          return Promise.resolve();
        },
      };
      return stub;
    };
    const bindings = await buildBindings({
      baseDir,
      spawner: () => {
        throw new Error("spawner must not be invoked on the idle drain path");
      },
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus: createMockMailBus(),
    });
    const supervisor = supervisors.track(
      createWorkflowSupervisor({
        ...bindings,
        drainTimeoutAccumulatorFactory: accumulatorFactory,
      }),
    );
    await supervisor.drain({ deadlineMs: 5_000 });
    expect(accumulatorInvocations).toHaveLength(0);
  });

  test("deliverSignal() rejects when the supervisor is idle (no spawn has run)", async () => {
    // Pins the defensive contract for an inbound signal.deliver frame
    // landing against a supervisor that is not in `starting`/`running`/
    // `recycling`. The supervisor throws so the router's
    // `tryRoute` rejection propagates up to the hub-link's
    // `handleSignalDeliver`, which logs and drops without crashing the
    // sidecar or contaminating sibling deployments.
    const baseDir = await makeTempDir("supervisor-deliver-signal-idle-");
    const bindings = await buildBindings({
      baseDir,
      spawner: () => {
        throw new Error("spawner must not be invoked on the idle signal path");
      },
      signSpy: () => ({
        sig: new Uint8Array(64),
        principalKind: "supervisor",
      }),
      mailBus: createMockMailBus(),
    });
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));
    await expect(
      supervisor.deliverSignal({
        runId: "run-stale",
        signalName: "approve",
        signalId: "sig-stale",
        payload: null,
      }),
    ).rejects.toThrow(/deliverSignal called in phase idle/);
  });

  test("deliverCredentials() while not running advances the mirror without sending, so the next spawn seeds the post-revoke set", async () => {
    // A revoke can arrive while the supervisor holds no live child (a crash-loop
    // retry, a recycle transient, or before the first spawn). It must NOT throw
    // or write into an absent child's pipe, but it MUST advance the mirror so
    // the credential stays evicted when the child (re)spawns -- otherwise the
    // frozen deploy delivery would resurrect it.
    const baseDir = await makeTempDir("supervisor-deliver-credentials-idle-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });

    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      return {
        pid: 4321,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({ sig: new Uint8Array(64), principalKind: "supervisor" }),
      mailBus: createMockMailBus(),
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
      // The deploy delivery: cred_a (with a binding) and cred_b.
      credentialDelivery: {
        bindings: [
          { handle: "gh", credentialId: "cred_a", consumer: "tool:@acme/x" },
        ],
        materials: [
          {
            credentialId: "cred_a",
            providerKey: "http",
            origin: "https://api.example.test",
            secret: "sk-a",
          },
          {
            credentialId: "cred_b",
            providerKey: "http",
            origin: "https://api.example.test",
            secret: "sk-b",
          },
        ],
      },
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    // Revoke cred_a while the supervisor is idle (no child spawned yet). It must
    // resolve without throwing and send nothing.
    await supervisor.deliverCredentials({
      delivery: { bindings: [], materials: [] },
      revoke: ["cred_a"],
    });
    expect(observedEnv).toBeUndefined(); // no spawn
    expect(parseCredentialsUpdatedFrames(supervisorToChild.flushed())).toEqual(
      [],
    ); // nothing sent

    // Now spawn: the child's `authority.set` must carry the post-revoke mirror.
    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,
      onInferenceEvent: () => undefined,
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 4321,
      childPublicKey: Buffer.from(childIpcKeyPair.publicKey).toString("hex"),
    });
    await childSender.send({ type: "ready" });
    await spawnPromise;

    const [authority] = parseAuthoritySetFrames(supervisorToChild.flushed());
    expect(authority?.delivery?.materials.map((m) => m.credentialId)).toEqual([
      "cred_b",
    ]);
    expect(authority?.delivery?.bindings).toEqual([]);

    await supervisor.shutdown();
  });

  test("deliverCredentials() sends a credentials-updated frame when running", async () => {
    const baseDir = await makeTempDir(
      "supervisor-deliver-credentials-running-",
    );
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });

    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 4321,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({ sig: new Uint8Array(64), principalKind: "supervisor" }),
      mailBus: createMockMailBus(),
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));

    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,
      onInferenceEvent: () => undefined,
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 4321,
      childPublicKey: Buffer.from(childIpcKeyPair.publicKey).toString("hex"),
    });
    await childSender.send({ type: "ready" });
    await spawnPromise;

    const delivery = {
      bindings: [
        {
          handle: "gh",
          credentialId: "cred_a",
          consumer: "tool:@intx/tools-example",
        },
      ],
      materials: [
        {
          credentialId: "cred_a",
          providerKey: "http",
          origin: "https://api.example.test",
          secret: "sk-real",
        },
      ],
    };
    await supervisor.deliverCredentials({ delivery, revoke: ["cred_gone"] });

    const data = parseCredentialsUpdatedData(supervisorToChild.flushed());
    expect(data).toHaveLength(1);
    expect(data[0]?.delivery).toEqual(delivery);
    // The revoke list rides the same frame so the child drops the named id.
    expect(data[0]?.revoke).toEqual(["cred_gone"]);

    await supervisor.shutdown();
  });
  // ------------------------------------------------------------------
  // Long-lived dispatch path
  // ------------------------------------------------------------------

  test("long-lived: first message fires trigger.fire with stable runId", async () => {
    const baseDir = await makeTempDir("supervisor-long-lived-first-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,

      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // In the unified-dispatch path markConsumed waits for the child to
    // reach terminal or park before consuming the message. Drive the mock
    // child to terminal so the dispatch loop can proceed -- after the
    // forwarded trigger, which is what names the run the event settles and
    // is written while the terminal watcher is already subscribed.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: new Date().toISOString(),
      },
    });

    const address = "run_deployment-x@example.com";
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    const runIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    expect(runIds).toEqual(["run_deployment-x"]);
    await wired.supervisor.shutdown();
  });

  test("long-lived: a trigger.fire run parking on approval releases the dispatch wait", async () => {
    const baseDir = await makeTempDir("supervisor-long-lived-approval-park-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,

      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // The park names a run, so it has to follow the forwarded trigger that
    // starts one. A park landing before the dispatch loop arms its waiter is
    // still observed: the wait compares the park generation against the one
    // its caller captured before forwarding.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);

    // The run's first step parks on an APPROVAL gate -- not an input park and
    // not a terminal. An approval park must release the dispatch wait the same
    // as an input park does; without that, this hangs to the terminal-or-park
    // backstop and the mail is never consumed.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-approval-1",
        parkKind: "approval",
      },
    });

    const address = "run_deployment-x@example.com";
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    // markConsumed only runs once the dispatch wait returns; a wait still
    // hanging on the approval park would leave this at 0 until the backstop.
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    const runIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    expect(runIds).toEqual(["run_deployment-x"]);
    await wired.supervisor.shutdown();
  });

  test("long-lived: subsequent messages fire signal.deliver after park.notify", async () => {
    const baseDir = await makeTempDir("supervisor-long-lived-signal-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const partPrefixes: string[] = [];
    const wired = await spawnWithRunStart({
      baseDir,
      onWrite: ({ preservePrefix }) => {
        if (preservePrefix.includes("/parts/")) {
          partPrefixes.push(preservePrefix);
        }
      },
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // Wait for trigger.fire to land before parking, then send park.notify
    // so the unified-dispatch path can complete markConsumed.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);

    const address = "run_deployment-x@example.com";

    // Child parks on input signal.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-2"), TEST_SENDER),
    );

    // msg-2 lands on the parked run as signal.deliver. Wait for it to be
    // sent (which arms the durable-consume watcher), then complete the
    // resumed run: markConsumed for a signal now holds until the child has
    // durably taken it up (re-parks or terminates), mirroring trigger.fire.
    await waitForUpstreamPayload(wired.supervisorToChild, "signal.deliver");
    await confirmDelivery(wired, 1);
    // The signal is sent but the run has not taken it up, so msg-2's
    // markConsumed is held until it re-parks or terminates. Only msg-1 is
    // consumed.
    //
    // The wait above is the positive barrier this window sits behind: the
    // signal has been written upstream, so the dispatch loop has reached the
    // point where a regressed markConsumed would run. Production emits
    // nothing for the take-up itself -- it parks in
    // `waitForRunTerminalOrPark` -- so there is no later signal to await
    // instead. The forbidden event is a premature consume, and a window is
    // sound in front of it because overshooting only gives that consume more
    // room to land: a slow worker weakens this check, it cannot invert it.
    await new Promise((r) => setTimeout(r, 25));
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });

    await awaitConsumed(wired.inboxPrimitives, address, 2);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(2);

    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBeGreaterThanOrEqual(1);
    const firstSignal = signals[0];
    if (firstSignal === undefined) throw new Error("unreachable");
    expect(firstSignal.signalName).toBe(signalName("corr-input-1"));
    // The signal and the mail parts carry the mail's claim-check identity:
    // the delivery key of its sender and Message-ID.
    const msg2Key = await deriveDeliveryKey(
      TEST_SENDER,
      await deriveMessageId(new TextEncoder().encode("msg-2")),
    );
    expect(firstSignal.signalId).toBe(msg2Key);
    expect(
      partPrefixes.some((prefix) =>
        prefix.endsWith(`/parts/${encodeURIComponent(msg2Key)}/`),
      ),
    ).toBe(true);
    await wired.supervisor.shutdown();
  });

  test("long-lived: messages before park.notify are queued and flushed", async () => {
    const baseDir = await makeTempDir("supervisor-long-lived-queue-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,

      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // In the unified-dispatch path markConsumed waits for the child to park
    // or reach terminal. The trigger has been forwarded, and neither a park
    // nor a terminal has been sent, so nothing is consumed yet and nothing
    // can consume it until the park below.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);

    const address = "run_deployment-x@example.com";
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(0);

    // Deliver second message BEFORE child parks.
    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-2")),
    );

    // Wait for msg-2 to reach the inbox. That enqueue is all that can
    // happen to it while the loop is held on msg-1's terminal-or-park wait,
    // so the state the assertions below read is settled rather than merely
    // not-yet-arrived.
    await wired.inboxPrimitives.awaitState(
      () => wired.inboxPrimitives.snapshot(address).inbox.size >= 1,
    );

    // Still no signal.deliver and still nothing consumed because the
    // channel is unknown and the first run has not parked.
    let signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(0);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(0);

    // Now child parks.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    // Wait for the queued message to reach the child stream.
    await waitForUpstreamPayload(wired.supervisorToChild, "signal.deliver");
    signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBeGreaterThanOrEqual(1);
    const firstSignal = signals[0];
    if (firstSignal === undefined) throw new Error("unreachable");
    expect(firstSignal.signalName).toBe(signalName("corr-input-1"));
    await confirmDelivery(wired, 1);

    // msg-1 is consumed off its park, but msg-2's signal is not yet taken up
    // by the run, so its markConsumed is still held.
    //
    // The wait above is the positive barrier this window sits behind: the
    // signal has been written upstream, so the dispatch loop has reached the
    // point where a regressed markConsumed would run. Production emits
    // nothing for the take-up itself -- it parks in
    // `waitForRunTerminalOrPark` -- so there is no later signal to await
    // instead. The forbidden event is msg-2 consuming early, and a window is
    // sound in front of it because overshooting only gives that consume more
    // room to land: a slow worker weakens this check, it cannot invert it.
    await new Promise((r) => setTimeout(r, 25));
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    // The signal.deliver above is observed, so its durable-consume watcher
    // is armed; complete the resumed run so markConsumed for msg-2 releases.
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });

    // Both messages are consumed.
    await awaitConsumed(wired.inboxPrimitives, address, 2);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(2);
    await wired.supervisor.shutdown();
  });

  test("long-lived: drain() does not arm accumulators", async () => {
    const baseDir = await makeTempDir("supervisor-long-lived-drain-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const armedStubs: { runId: string }[] = [];
    const factory: DrainTimeoutAccumulatorFactory = (opts) => {
      armedStubs.push({ runId: opts.runId });
      return createNoopDrainAccumulator();
    };

    const wired = await spawnWithRunStart({
      baseDir,

      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
      drainTimeoutAccumulatorFactory: factory,
    });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // Park the run so markConsumed can proceed and the run enters the
    // runtime-determined parked state that drain should skip. The park names
    // a run, so it has to follow the trigger that starts one: ten
    // milliseconds was long enough on an idle machine and not on a loaded
    // one, where the notification landed first and the mail was never
    // consumed.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    const address = "run_deployment-x@example.com";
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    await wired.supervisor.drain({ deadlineMs: 5_000 });

    // Drain skips accumulators for runs that have parked (runtime-
    // determined long-lived state).
    expect(armedStubs.length).toBe(0);
    await wired.supervisor.shutdown();
  });

  const barrierFailures: [
    string,
    NonNullable<WorkflowSupervisorBindings["onRunStart"]>,
  ][] = [
    [
      "a failed grants read",
      () => Promise.reject(new Error("synthetic grants-barrier failure")),
    ],
    ["no grants file", () => Promise.resolve(null)],
  ];
  test.each(barrierFailures)(
    "a grants barrier with %s rejects the message without firing the trigger",
    async (_case, onRunStart) => {
      const baseDir = await makeTempDir("supervisor-long-lived-barrier-");

      const wired = await spawnWithRunStart({
        baseDir,

        onRunStart,
      });

      wired.mailBus.deliver(
        "run_deployment-x@example.com",
        inboundDelivery(new TextEncoder().encode("msg-1")),
      );

      // A failed barrier fans out a synthesized RunFailed to the run's own
      // watcher, so the dispatch reaches markConsumed without the child
      // reporting anything: nothing here has to drive the mock child.
      const address = "run_deployment-x@example.com";
      await awaitConsumed(wired.inboxPrimitives, address, 1);
      const { consumed } = wired.inboxPrimitives.snapshot(address);
      expect(consumed.size).toBe(1);
      const [entry] = consumed.values();
      expect(entry?.rejection).toEqual({
        code: "workflow_dispatch_failed",
        message:
          "The supervisor could not prepare or deliver the run's grants or credentials",
      });

      const runIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
      expect(runIds).toEqual([]);
      expect(
        parseControlFrameTypes(wired.supervisorToChild.flushed()),
      ).not.toContain("grants-updated");
      await wired.supervisor.shutdown();
    },
  );

  describe("a grants barrier for a run with no grants file", () => {
    // The barrier's own message is the only record of why it failed the run.
    const logs = createLogCapture();
    beforeAll(() => {
      logs.install();
    });
    afterAll(() => {
      logs.restore();
    });

    test("fails the run as under-authorized", async () => {
      const baseDir = await makeTempDir("supervisor-barrier-no-grants-");
      const wired = await spawnWithRunStart({
        baseDir,
        onRunStart: () => Promise.resolve(null),
      });

      wired.mailBus.deliver(
        "run_deployment-x@example.com",
        inboundDelivery(new TextEncoder().encode("msg-no-grants")),
      );

      const record = await logs.waitForError(
        "run_deployment-x has no grants file; refusing to start the run under-authorized",
      );
      expect(record.message).toContain("onRunStart grants barrier failed");
      expect(parseTriggerFireRunIds(wired.supervisorToChild.flushed())).toEqual(
        [],
      );
      await wired.supervisor.shutdown();
    });
  });

  test("long-lived: mail after terminal is rejected without another trigger.fire", async () => {
    const baseDir = await makeTempDir("supervisor-long-lived-terminal-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,

      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    // First message triggers the run.
    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // Drive the run to terminal so markConsumed can proceed. The terminal
    // event names the run the trigger started, so it follows the forwarded
    // trigger; the watcher is subscribed before that forward, so the frame
    // cannot arrive too early to be seen.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });

    const address = "run_deployment-x@example.com";
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    // Second message arrives after the deployment's one top-level run
    // terminated. It must be durably rejected, not treated as a new run.
    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-2")),
    );

    await awaitConsumed(wired.inboxPrimitives, address, 2);

    const runIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    expect(runIds).toEqual(["run_deployment-x"]);
    expect(
      [...wired.inboxPrimitives.snapshot(address).consumed.values()].some(
        (entry) => entry.rejection?.code === "workflow_run_terminal",
      ),
    ).toBe(true);

    // No signal.deliver because the run never parked.
    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(0);

    await wired.supervisor.shutdown();
  });

  test("a recovery-window mail is rejected when the live run terminates before parking", async () => {
    const baseDir = await makeTempDir("supervisor-recovery-terminal-race-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () =>
        seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        }),
    });
    const address = "run_deployment-x@example.com";

    // Model restart recovery: the child owns the durable live run, but has not
    // yet re-emitted an input park/correlation for it.
    await wired.childSender.send({
      type: "resumed.runs",
      data: { runIds: ["run_deployment-x"] },
    });
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("waiting mail")),
    );
    // The dispatch loop moves the mail to `processing` and then waits for the
    // live run to park or terminate: it forwards neither a trigger nor a
    // signal from that branch, and the entry stays in `processing` until the
    // terminal below, so this is the settled state the assertions describe.
    await wired.inboxPrimitives.awaitState(
      () => wired.inboxPrimitives.snapshot(address).processing.size >= 1,
    );
    expect(parseTriggerFireRunIds(wired.supervisorToChild.flushed())).toEqual(
      [],
    );
    expect(parseSignalDelivers(wired.supervisorToChild.flushed())).toEqual([]);

    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 1,
        kind: "RunCompleted",
        at: "test",
      },
    });

    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(parseTriggerFireRunIds(wired.supervisorToChild.flushed())).toEqual(
      [],
    );
    expect(
      [...wired.inboxPrimitives.snapshot(address).consumed.values()][0]
        ?.rejection?.code,
    ).toBe("workflow_run_terminal");

    await wired.supervisor.shutdown();
  });

  test("a clean deployment with grants but no events fires its top-level run", async () => {
    const baseDir = await makeTempDir("supervisor-clean-run-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    // `grants.json` may be staged before delivery, but without an event log
    // this is still the deployment's one allowed first fire.
    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);

    const runIds = parseTriggerFireRunIds(wired.supervisorToChild.flushed());
    expect(runIds.length).toBe(1);
    expect(runIds[0]).toBe("run_deployment-x");
    await wired.supervisor.shutdown();
  });

  test("a terminal durable log is never cleared or fired after supervisor restart", async () => {
    const baseDir = await makeTempDir("supervisor-terminal-restart-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,
      committedRunFiles: {
        "runs/run_deployment-x/events/0.json": JSON.stringify({
          type: "RunStarted",
          seq: 0,
        }),
        "runs/run_deployment-x/events/1.json": JSON.stringify({
          type: "RunCompleted",
          seq: 1,
        }),
      },
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    const address = "run_deployment-x@example.com";
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(parseTriggerFireRunIds(wired.supervisorToChild.flushed())).toEqual(
      [],
    );
    expect(
      [...wired.inboxPrimitives.snapshot(address).consumed.values()].some(
        (entry) => entry.rejection?.code === "workflow_run_terminal",
      ),
    ).toBe(true);

    await wired.supervisor.shutdown();
  });

  test("a run whose start only the checkout holds is fired, not waited on", async () => {
    const baseDir = await makeTempDir("supervisor-uncommitted-start-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    // A write that failed before it committed left the start in the checkout.
    const runEventsDir = path.join(
      baseDir,
      "workflow-run",
      "run_deployment-x",
      "runs",
      "run_deployment-x",
      "events",
    );
    await fs.mkdir(runEventsDir, { recursive: true });
    await fs.writeFile(
      path.join(runEventsDir, "0.json"),
      JSON.stringify({ type: "RunStarted", seq: 0 }),
    );

    const wired = await spawnWithRunStart({ baseDir });

    wired.mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );
    expect(await waitForTriggerFireRunIds(wired.supervisorToChild, 1)).toEqual([
      "run_deployment-x",
    ]);

    await wired.supervisor.shutdown();
  });

  test("an instant park during the pre-wait window still advances the dispatch loop", async () => {
    const baseDir = await makeTempDir("supervisor-instant-park-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    const address = "run_deployment-x@example.com";
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    // Park as soon as the run exists; the generation check must handle either
    // side of the dispatch loop arming its waiter, and waiting on the
    // forwarded trigger rather than on a duration puts the park in that
    // window instead of betting on where 20ms lands.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    // The loop must proceed and consume msg-1 despite the lost park wake.
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    await wired.supervisor.shutdown();
  });

  test("two mails to a parked run each deliver on the run's fresh correlation", async () => {
    const baseDir = await makeTempDir("supervisor-fresh-corr-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";
    // Both waits used to give up at a deadline and return, so a state that
    // never arrived surfaced as whichever assertion read it next rather than
    // as the wait that failed. Neither carries a deadline now; the lane
    // timeout is the failsafe.
    const waitConsumed = (n: number) =>
      awaitConsumed(wired.inboxPrimitives, address, n);
    const waitSignals = (n: number) =>
      waitForUpstreamPayload(wired.supervisorToChild, "signal.deliver", () => {
        return (
          parseSignalDelivers(wired.supervisorToChild.flushed()).length >= n
        );
      });

    // Trigger msg-1 and park the run on corr-1. The park notification is only
    // meaningful once the run it names exists, so this waits for the
    // forwarded trigger rather than for ten milliseconds -- which under load
    // let the notification arrive first, leaving the mail unconsumed and the
    // assertion below reading zero.
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });
    await waitConsumed(1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    // Two mails arrive at the parked run back-to-back. Both must deliver as
    // signals, each on the correlation the run is CURRENTLY parked on: msg-2
    // on corr-1, then -- after the run re-parks on corr-2 -- msg-3 on corr-2,
    // never the stale corr-1 the cache would hold without invalidation.
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-2")),
    );
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-3")),
    );

    await waitSignals(1);
    await confirmDelivery(wired, 1);
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-2",
        parkKind: "input",
      },
    });
    await waitConsumed(2);

    await waitSignals(2);
    await confirmDelivery(wired, 2);
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await waitConsumed(3);

    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(3);
    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(2);
    expect(signals[0]?.signalName).toBe(signalName("corr-input-1"));
    expect(signals[1]?.signalName).toBe(signalName("corr-input-2"));

    await wired.supervisor.shutdown();
  });

  test("a park-registered run keeps its channel: a mail routes as signal, not a fresh trigger", async () => {
    const baseDir = await makeTempDir("supervisor-resumed-order-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);

    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";

    // Register the run's input channel via park.notify with NO prior local
    // trigger.fire -- the shape the reconnect/resumed path produces, where
    // the run and its channel both come from park discovery, not a
    // fire. The next mail must resume that run, not start a FRESH one.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    await waitForUpstreamPayloads(wired.supervisorToChild, "signal.deliver", 1);
    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(1);
    expect(signals[0]?.signalName).toBe(signalName("corr-input-1"));
    expect(
      parseTriggerFireRunIds(wired.supervisorToChild.flushed()).length,
    ).toBe(0);

    // Release the durable-consume wait so shutdown is clean.
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await wired.supervisor.shutdown();
  });

  test("a mail resumes a parked run with the decoded Mail, not raw MIME", async () => {
    const baseDir = await makeTempDir("supervisor-signal-text-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";

    // Park the run so the next mail routes as signal.deliver.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    // Deliver a real inbound MIME message whose body is "hello turn two".
    const mail = new TextEncoder().encode(
      "Content-Type: text/plain\r\n\r\nhello turn two",
    );
    wired.mailBus.deliver(address, inboundDelivery(mail));

    await waitForUpstreamPayloads(wired.supervisorToChild, "signal.deliver", 1);
    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(1);
    // The frame carries the decoded Mail, resolved at the dispatch site, not
    // the raw base64 MIME envelope. The text/plain part's inline text is the
    // conversation body.
    const payload = signals[0]?.payload;
    if (!isMail(payload)) throw new Error("signal payload is not a Mail");
    expect(payload.parts).toHaveLength(1);
    expect(payload.parts[0]?.contentType).toBe("text/plain");
    expect(payload.parts[0]?.text).toBe("hello turn two");

    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await wired.supervisor.shutdown();
  });

  test("deliverSignal ships its structured payload through unchanged", async () => {
    const baseDir = await makeTempDir("supervisor-deliversignal-passthrough-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    // A hub-originated signal (e.g. awaitSignal) carries a STRUCTURED payload
    // that must reach the child verbatim -- the mail-input extraction is the
    // dispatch loop's concern only, and this contract split is what the
    // signal.deliver frame's uniform "final-form payload" contract guarantees.
    await wired.supervisor.deliverSignal({
      runId: "run_deployment-x",
      signalName: "go",
      signalId: "sig-1",
      payload: { resumed: true, n: 7 },
    });

    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(1);
    expect(signals[0]?.payload).toEqual({ resumed: true, n: 7 });

    await wired.supervisor.shutdown();
  });

  test("the supervisor rejects malformed mail and forwards the next message to the parked run", async () => {
    const baseDir = await makeTempDir("supervisor-poison-mail-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";

    // Park the run so a mail routes as signal.deliver.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    // Invalid base64 fails on every replay, so consume the mail with a rejection.
    const bad = new TextEncoder().encode(
      "Content-Type: text/plain\r\nContent-Transfer-Encoding: base64\r\n\r\n!!! not base64 !!!",
    );
    wired.mailBus.deliver(address, inboundDelivery(bad));

    await awaitConsumed(wired.inboxPrimitives, address, 1);
    const { consumed, processing } = wired.inboxPrimitives.snapshot(address);
    expect(consumed.size).toBe(1);
    const [entry] = consumed.values();
    expect(entry?.rejection?.code).toBe("malformed_mail");
    expect(entry?.rejection?.message).toContain("could not be decoded");
    expect(processing.size).toBe(0);
    // No signal was delivered for the poison mail.
    expect(parseSignalDelivers(wired.supervisorToChild.flushed()).length).toBe(
      0,
    );

    // The rejected message must leave the same input channel open.
    const good = new TextEncoder().encode(
      "Content-Type: text/plain\r\n\r\nhello",
    );
    wired.mailBus.deliver(address, inboundDelivery(good));
    await waitForUpstreamPayloads(wired.supervisorToChild, "signal.deliver", 1);
    const signals = parseSignalDelivers(wired.supervisorToChild.flushed());
    expect(signals.length).toBe(1);
    expect(signals[0]?.signalName).toBe(signalName("corr-input-1"));
    const goodPayload = signals[0]?.payload;
    if (!isMail(goodPayload)) throw new Error("signal payload is not a Mail");
    expect(goodPayload.parts[0]?.text).toBe("hello");

    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await wired.supervisor.shutdown();
  });

  test("a transient commit failure leaves the mail reclaimable and the loop alive", async () => {
    const baseDir = await makeTempDir("supervisor-transient-commit-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    // The injected fault is the event this test waits on: the dispatch
    // iteration it fails is the one the assertions describe.
    const partsFaults = createChangeNotifier();
    let partsFaultCount = 0;
    const wired = await spawnWithRunStart({
      baseDir,
      // Fail ONLY the mail-parts commit -- credential and cancel writes still
      // succeed -- to model a transient substrate fault reaching prepareMail.
      beforeWrite: ({ preservePrefix }) => {
        if (preservePrefix.includes("/parts/")) {
          partsFaultCount += 1;
          partsFaults.notify();
          throw new Error("substrate boom (transient)");
        }
      },
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";

    // Park the run so a mail routes as signal.deliver.
    await wired.childSender.send({
      type: "park.notify",
      data: {
        runId: "run_deployment-x",
        correlationId: "corr-input-1",
        parkKind: "input",
      },
    });

    // A transient write failure leaves valid mail in processing for retry.
    const good = new TextEncoder().encode(
      "Content-Type: text/plain\r\n\r\nhello",
    );
    wired.mailBus.deliver(address, inboundDelivery(good));

    // The commit fault is raised after the dequeue and before the signal is
    // sent, and a faulted iteration parks the loop on the dispatch wake
    // without replaying the entry -- so once the fault has been raised the
    // three states below are settled, not merely not-yet-changed.
    await partsFaults.until(() => partsFaultCount >= 1);

    const snap = wired.inboxPrimitives.snapshot(address);
    expect(snap.consumed.size).toBe(0);
    expect(snap.processing.size).toBe(1);
    expect(parseSignalDelivers(wired.supervisorToChild.flushed()).length).toBe(
      0,
    );

    // The loop survived the throw rather than crashing: shutdown completes.
    await wired.supervisor.shutdown();
  });

  test("a markConsumed failure leaves the mail reclaimable and the loop alive", async () => {
    const baseDir = await makeTempDir("supervisor-markconsumed-fatal-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const memoryInbox = createMemoryInboxPrimitives();
    let failMarkConsumed = true;
    // The injected failure is the event this test waits on: the refusal is
    // what leaves the entry in `processing`, and nothing else reports it.
    const markConsumedFaults = createChangeNotifier();
    let markConsumedFaultCount = 0;
    const failingInbox: MemoryInboxPrimitives = {
      ...memoryInbox,
      markConsumed: async (...args) => {
        if (failMarkConsumed) {
          markConsumedFaultCount += 1;
          markConsumedFaults.notify();
          throw new Error("injected markConsumed failure");
        }
        return memoryInbox.markConsumed(...args);
      },
    };
    const wired = await spawnWithRunStart({
      baseDir,
      inboxPrimitives: failingInbox,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";

    // Drive a run to terminal so dispatch reaches markConsumed, which throws.
    // The terminal event names the run the trigger started, so it follows the
    // forwarded trigger; the watcher is subscribed before that forward, so the
    // frame cannot arrive too early to be seen.
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });

    // The failure propagates into the dispatch fault handler rather than being
    // swallowed: the mail is NOT recorded consumed -- it stays in processing/,
    // reclaimable -- and the dispatch loop survives the throw.
    await markConsumedFaults.until(() => markConsumedFaultCount >= 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(0);
    expect(wired.inboxPrimitives.snapshot(address).processing.size).toBe(1);

    // Loop is alive: a second mail, once markConsumed recovers, is consumed.
    // The run this deployment fires is already terminal, so msg-2 is rejected
    // on that basis rather than firing again -- and the recovered markConsumed
    // records the rejection, which is the survival this asserts.
    failMarkConsumed = false;
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-2")),
    );
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(
      wired.inboxPrimitives.snapshot(address).consumed.size,
    ).toBeGreaterThanOrEqual(1);

    await wired.supervisor.shutdown();
  });

  for (const ending of ["parks", "ends"] as const) {
    test(`a failed consume after the run took its mail and ${ending} still consumes it`, async () => {
      const baseDir = await makeTempDir("supervisor-taken-consume-");
      await seedStepGrants(baseDir, "step-1", [
        { resource: "thing", action: "read" },
      ]);
      const memoryInbox = createMemoryInboxPrimitives();
      let consumeCalls = 0;
      const failingInbox: MemoryInboxPrimitives = {
        ...memoryInbox,
        markConsumed: async (...args) => {
          consumeCalls += 1;
          if (consumeCalls === 1)
            throw new Error("injected markConsumed failure");
          return memoryInbox.markConsumed(...args);
        },
      };
      const wired = await spawnWithRunStart({
        baseDir,
        inboxPrimitives: failingInbox,
      });
      const address = "run_deployment-x@example.com";

      wired.mailBus.deliver(
        address,
        inboundDelivery(new TextEncoder().encode("msg-1")),
      );
      const fire = await waitForUpstreamPayload(
        wired.supervisorToChild,
        "trigger.fire",
      );
      const { requestId, runId } = fire.data;
      if (requestId === undefined)
        throw new Error("trigger.fire asked for no confirmation");
      await wired.childSender.send({
        type: "input.taken",
        data: { requestId, committed: true },
      });
      await wired.childSender.send(
        ending === "parks"
          ? {
              type: "park.notify",
              data: { runId, correlationId: "corr-1", parkKind: "input" },
            }
          : {
              type: "terminal.event",
              data: { runId, seq: 0, kind: "RunCompleted", at: "test" },
            },
      );

      // No later park or end comes, so only the retry can consume it.
      await awaitConsumed(wired.inboxPrimitives, address, 1);
      expect(consumeCalls).toBe(2);
      expect(wired.inboxPrimitives.snapshot(address).processing.size).toBe(0);

      await wired.supervisor.shutdown();
    });
  }

  test("a mail enqueued during a dispatch iteration is picked up, not stranded", async () => {
    const baseDir = await makeTempDir("supervisor-lost-wake-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const address = "run_deployment-x@example.com";
    // The settleable bus hands back the arrival handler's own promise, which
    // is what makes the deliver below land INSIDE this dispatch iteration:
    // the handler wakes the loop as its last step, so awaiting it is awaiting
    // the wake. `deliver` fires and forgets, which is what the sleep it
    // replaces was standing in for.
    const mailBus = createSettleableMailBus();
    const memoryInbox = createMemoryInboxPrimitives();
    let armed = true;
    const racingInbox: MemoryInboxPrimitives = {
      ...memoryInbox,
      dequeueToProcessing: async (...args) => {
        if (armed) {
          armed = false;
          // Model a mail landing DURING this dispatch iteration: deliver it
          // (which fires wakeDispatch and swaps the wake promise) and let that
          // settle, then report the inbox empty so dispatchOne returns false.
          // With the capture-after bug the fired wake is lost and this mail
          // sleeps forever; capture-before catches it on the next loop.
          await mailBus.settle(
            address,
            inboundDelivery(new TextEncoder().encode("msg-1")),
          );
          return null;
        }
        return memoryInbox.dequeueToProcessing(...args);
      },
    };
    const wired = await spawnWithRunStart({
      baseDir,
      mailBus,
      inboxPrimitives: racingInbox,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });

    // The forwarded trigger is the proof the wake was not lost: the loop
    // re-dequeued msg-1 and fired its run. Drive that run to terminal so the
    // mail can be consumed.
    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    await wired.supervisor.shutdown();
  });

  test("a terminal that lands during the trigger's forward window releases the wait", async () => {
    const baseDir = await makeTempDir("supervisor-subscribe-before-fire-");
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const wired = await spawnWithRunStart({
      baseDir,
      onRunStart: async () => {
        return seededSnapshot(baseDir, {
          stepOrder: ["step-1"],
        });
      },
    });
    const address = "run_deployment-x@example.com";
    wired.mailBus.deliver(
      address,
      inboundDelivery(new TextEncoder().encode("msg-1")),
    );

    await waitForTriggerFireRunIds(wired.supervisorToChild, 1);
    // The watcher is subscribed before trigger.fire, so an immediate terminal
    // frame cannot be lost between forwarding the trigger and entering wait.
    await wired.childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });

    // The wait releases and the mail is consumed WITHOUT the (minutes-long)
    // backstop firing.
    await awaitConsumed(wired.inboxPrimitives, address, 1);
    expect(wired.inboxPrimitives.snapshot(address).consumed.size).toBe(1);

    await wired.supervisor.shutdown();
  });
});

describe("commitCancelRequested (low-level)", () => {
  test("attaches the signed payload to the on-disk CancelRequested blob", async () => {
    const baseDir = await makeTempDir("cancel-signing-");
    let observedFiles: Record<string, string | Uint8Array> | undefined;
    const repoStore = createStubRepoStore({
      baseDir,
      onWrite: ({ files }) => {
        observedFiles = files;
      },
    });
    const signed = await commitCancelRequested({
      substrate: repoStore,
      repoId: { kind: "workflow-run", id: "deploy" },
      ref: "refs/heads/main",
      anchorRunId: "deploy",
      runId: "r1",
      origin: "self",
      reason: "tests pass",
      at: "2026-01-01T00:00:00.000Z",
      signAsPrincipal: async (kind, payload) => {
        expect(kind).toBe("supervisor");
        const sig = new Uint8Array(64);
        // Embed the payload length so we can verify it was signed.
        sig[0] = payload.length & 0xff;
        return { sig, principalKind: "supervisor" };
      },
    });
    expect(signed.commitSha).toBe("deadbeefcafef00d");
    expect(signed.seq).toBe(1);
    if (observedFiles === undefined) {
      throw new Error("writeTreePreservingPrefix was not invoked");
    }
    const entry = Object.entries(observedFiles).find(([k]) =>
      k.endsWith("/events/1.json"),
    );
    if (entry === undefined) {
      throw new Error("no events/1.json entry observed in commit");
    }
    const [, blobBytes] = entry;
    const blobJson =
      typeof blobBytes === "string"
        ? blobBytes
        : new TextDecoder().decode(blobBytes);
    const blob = readCancelRequestedBlob(blobJson);
    expect(blob.type).toBe("CancelRequested");
    expect(blob.origin).toBe("self");
    expect(blob.reason).toBe("tests pass");
    expect(blob.signature.principalKind).toBe("supervisor");
    expect(blob.signature.sig.length).toBe(128);
    expect(
      resumeFromLog("r1", [
        {
          kind: "CancelRequested",
          seq: blob.seq,
          origin: "self",
          reason: blob.reason,
          at: "2026-01-01T00:00:00.000Z",
        },
      ]).phase,
    ).toBe("cancelling");
  });
});

describe("IPC integration smoke", () => {
  test("a sender/receiver round-trip on the synthetic streams used by the supervisor tests", async () => {
    // Sanity check that the in-memory stream helpers do not regress
    // the IPC contract -- the supervisor tests rely on these same
    // helpers shaped against the same primitives the production IPC
    // module exposes.
    const upstream = createMemoryNdjsonStream();
    const downstream = createMemoryNdjsonStream();
    const keyPair = await generateKeyPair();
    const channelId = generateChannelId();
    const sender = createControlChannelSender({
      privateKeySeed: keyPair.privateKey,
      channelId,
      writer: upstream.writer,
    });
    await sender.send({ type: "ready" });
    expect(upstream.flushed()).toHaveLength(1);

    const eventStream = createMemoryFrameStream();
    const hmacKey = generateHmacKey();
    const eventSender = createEventChannelSender({
      hmacKey,
      channelId,
      // The sender terminates each frame itself, so its bytes go through the
      // writer verbatim. Routing them through `inject` would append a second
      // terminator.
      writer: eventStream.writer,
    });
    await eventSender.send({
      type: "reactor.turn.started",
      seq: 1,
      data: { turnId: "t", resumed: false, messageId: "m" },
    });
    eventStream.close();

    // Verify the receiver pipeline picks up the framed bytes.
    const crashes: string[] = [];
    const recvIter = receiveControlChannel({
      publicKey: keyPair.publicKey,
      channelId,
      reader: {
        read(): AsyncIterableIterator<string> {
          return upstream.reader.read();
        },
      },
      onCrash: (reason) => crashes.push(reason),
    });
    upstream.close();
    let firstPayload: { type: string } | undefined;
    for await (const payload of recvIter) {
      firstPayload = { type: payload.type };
      break;
    }
    expect(firstPayload?.type).toBe("ready");
    expect(crashes).toHaveLength(0);
    void downstream;
    void hexDecode;
  });
});

describe("supervisor inbox FIFO dispatch loop", () => {
  async function buildFifoTestFixture(opts: {
    label: string;
    inbox: InboxPrimitives;
  }) {
    const baseDir = await makeTempDir(opts.label);
    await seedStepGrants(baseDir, "step-1", [
      { resource: "thing", action: "read" },
    ]);
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const supervisorToChild = createMemoryNdjsonStream();
    const childToSupervisor = createMemoryNdjsonStream();
    const eventChildToSupervisor = createMemoryFrameStream();
    let resolveExit: ((code: number) => void) | undefined;
    const exited = new Promise<number>((resolve) => {
      resolveExit = resolve;
    });
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 11111,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };
    const mailBus = createMockMailBus();
    const baseBindings = await buildBindings({
      baseDir,
      spawner,
      signSpy: () => ({ sig: new Uint8Array(64), principalKind: "supervisor" }),
      mailBus,
      inboxPrimitives: opts.inbox,
    });
    const bindings: WorkflowSupervisorBindings = {
      ...baseBindings,
      ipcKeyPairFactory: () => Promise.resolve(supervisorIpcKeyPair),
    };
    const supervisor = supervisors.track(createWorkflowSupervisor(bindings));
    const spawnPromise = supervisor.spawn({
      definitionHash: TEST_DEFINITION_HASH,

      onInferenceEvent: () => undefined,
    });
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
        },
      },
    });
    await sendDefinition(childSender, {
      childPid: 11111,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await mailBus.awaitRegistered("run_deployment-x@example.com");
    await childSender.send({ type: "ready" });
    await spawnPromise;
    return {
      supervisor,
      mailBus,
      supervisorToChild,
      childSender,
    };
  }

  test("two queued messages fire once, then reject the post-terminal message", async () => {
    const inbox = createMemoryInboxPrimitives();
    // The supervisor's per-cohort terminal broadcaster gates each
    // dispatch on a `terminal.event` upstream control frame the test
    // mints through the child IPC sender. Until the test sends the
    // frame, the dispatch loop sits on `waitForRunTerminal` for the
    // forwarded run.
    const { supervisor, mailBus, supervisorToChild, childSender } =
      await buildFifoTestFixture({
        label: "fifo-serial-",
        inbox,
      });
    // Two messages. The first fires the run; the second waits behind its
    // terminal gate and is then rejected.
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("serial-msg-A")),
    );
    mailBus.deliver(
      "run_deployment-x@example.com",
      inboundDelivery(new TextEncoder().encode("serial-msg-B")),
    );
    // Helper that pulls the runId carried on the first/next
    // trigger.fire frame the supervisor wrote to the child stream.
    function triggerRunIds(): string[] {
      return parseTriggerFireRunIds(supervisorToChild.flushed());
    }
    // Wait for the first trigger.fire to land on the child stream.
    await waitForTriggerFireRunIds(supervisorToChild, 1);
    let firedIds = triggerRunIds();
    expect(firedIds.length).toBe(1);
    // Release the first run's terminal event. The dispatch loop
    // proceeds to markConsumed and pulls the second message.
    const firstRunId = firedIds[0];
    if (firstRunId === undefined) throw new Error("first run not minted");
    await childSender.send({
      type: "terminal.event",
      data: {
        runId: firstRunId,
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await awaitConsumed(inbox, "run_deployment-x@example.com", 2);
    firedIds = triggerRunIds();
    expect(firedIds).toEqual([firstRunId]);
    const consumed = inbox.snapshot("run_deployment-x@example.com").consumed;
    expect(consumed.size).toBe(2);
    expect(
      [...consumed.values()].some(
        (entry) => entry.rejection?.code === "workflow_run_terminal",
      ),
    ).toBe(true);
    await supervisor.shutdown();
  });

  test("spawn-time replayProcessingToInbox moves orphaned processing entries back to inbox", async () => {
    const inbox = createMemoryInboxPrimitives();
    // Seed a `processing/` entry before the supervisor spawns. The
    // entry should be moved back to `inbox/` during `spawn()`.
    const state = inbox.snapshot("run_deployment-x@example.com");
    state.processing.set("1000-msg-orphan", {
      messageId: "msg-orphan",
      receivedAt: 1000,
      // The recovered entry must carry decodable mail bytes: the dispatch loop
      // decodes and commits them before forwarding the trigger.fire.
      rawMessage: base64Encode(
        new TextEncoder().encode("Content-Type: text/plain\r\n\r\norphan body"),
      ),
    });
    // In the unified-dispatch path markConsumed waits for the child to
    // reach terminal or park before consuming the message.
    const { supervisor, supervisorToChild, childSender } =
      await buildFifoTestFixture({
        label: "fifo-replay-spawn-",
        inbox,
      });
    // Wait for the dispatch loop to pull the recovered inbox entry
    // and send the trigger.fire.
    // Decoding the frame rather than substring-matching the line: a
    // "trigger.fire" appearing anywhere in an unrelated payload would have
    // satisfied the filter this replaces.
    await waitForTriggerFireRunIds(supervisorToChild, 1);
    const triggerFires = supervisorToChild
      .flushed()
      .filter((f) => f.includes("trigger.fire"));
    expect(triggerFires.length).toBeGreaterThanOrEqual(1);
    // The seeded entry is legacy (no delivery key), so the trigger names it
    // by its bare Message-ID.
    const fired = await waitForUpstreamPayload(
      supervisorToChild,
      "trigger.fire",
    );
    expect(fired.data.mailIdentity).toEqual({ messageId: "msg-orphan" });

    // Drive the run to terminal so markConsumed can proceed. The wait above
    // already observed the forwarded trigger, and the terminal watcher is
    // subscribed before that forward, so this frame cannot be missed.
    await childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });

    // The processing entry was moved back to inbox during spawn,
    // then dequeued by the dispatch loop and forwarded as trigger.fire.
    // After the child reaches terminal, markConsumed moves it to consumed.
    await awaitConsumed(inbox, "run_deployment-x@example.com", 1);
    const snapshot = inbox.snapshot("run_deployment-x@example.com");
    expect(snapshot.consumed.size).toBe(1);
    const consumedEntry = [...snapshot.consumed.values()][0];
    if (consumedEntry === undefined) throw new Error("unreachable");
    expect(consumedEntry.messageId).toBe("msg-orphan");
    await supervisor.shutdown();
  });

  test("a sender-scoped claim-check entry fires its trigger under its delivery key", async () => {
    const inbox = createMemoryInboxPrimitives();
    const deliveryKey = await deriveDeliveryKey(TEST_SENDER, "msg-scoped");
    const state = inbox.snapshot("run_deployment-x@example.com");
    state.processing.set(`1000-${deliveryKey}`, {
      messageId: "msg-scoped",
      authenticatedSender: TEST_SENDER,
      deliveryKey,
      receivedAt: 1000,
      rawMessage: base64Encode(
        new TextEncoder().encode("Content-Type: text/plain\r\n\r\nscoped body"),
      ),
    });
    const { supervisor, supervisorToChild, childSender } =
      await buildFifoTestFixture({
        label: "fifo-scoped-identity-",
        inbox,
      });
    const fired = await waitForUpstreamPayload(
      supervisorToChild,
      "trigger.fire",
    );
    expect(fired.data.mailIdentity).toEqual({ deliveryKey });
    await childSender.send({
      type: "terminal.event",
      data: {
        runId: "run_deployment-x",
        seq: 0,
        kind: "RunCompleted",
        at: "test",
      },
    });
    await awaitConsumed(inbox, "run_deployment-x@example.com", 1);
    expect([
      ...inbox.snapshot("run_deployment-x@example.com").consumed.keys(),
    ]).toEqual([deliveryKey]);
    await supervisor.shutdown();
  });
});
