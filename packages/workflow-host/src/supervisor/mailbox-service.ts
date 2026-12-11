import { getLogger } from "@intx/log";

import {
  WORKFLOW_RUN_MAILBOX_INBOX_DIR,
  type WorkflowRunSupervisorPrincipal,
} from "@intx/hub-sessions/substrate";
import { inboundMessageToRaw } from "@intx/mail-memory";
import {
  executeSearch,
  executeThread,
  fetchFull,
  fetchHeaders,
  fetchPart,
  fetchStructure,
  type StoredEnvelope,
} from "@intx/mailbox";
import { decodeMail } from "@intx/mime";
import { base64Encode } from "@intx/types/base64";
import {
  isMessageTransportError,
  type InboundMessage,
  type MessageHeaders,
  type MessagePart,
  type MessageTransportCondition,
} from "@intx/types/mail-transport";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";

import { createMailPartReader } from "../adapters/mail-part-store";
import {
  createSubstrateMailboxStore,
  type MailboxSyncResult,
  type SubstrateMailboxStore,
} from "../adapters/substrate-mailbox-store";
import type { ControlPayload } from "../ipc/control-payloads";
import type { ControlChannelSender } from "../ipc/control-sender";
import { reviveSearchDates } from "../ipc/search-query-wire";

import type { WorkflowSupervisorBindings } from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/** IMAP system flag marking a dispatched mailbox entry as read. */
const MAILBOX_FLAG_SEEN = "\\Seen";
/** Keyword flag marking a mailbox entry dispatched as a workflow turn. */
const MAILBOX_FLAG_PROCESSED = "$Processed";
/** IMAP flag a step agent sets via `mail_flag` to have `expunge` remove the entry. */
const MAILBOX_FLAG_DELETED = "\\Deleted";

export type MailboxCallRequest = Extract<
  ControlPayload,
  { type: "mailbox.call.request" }
>["data"];

type MailboxCallResponse = Extract<
  ControlPayload,
  { type: "mailbox.call.response" }
>["data"];

type MailboxCallSuccess = Extract<MailboxCallResponse, { ok: true }>;

function missingMailbox(name: string): string {
  return `Mailbox "${name}" does not exist`;
}

/**
 * The supervisor's mailbox policy. A refusal is the whole answer: the caller
 * does not open the store. Creating any mailbox and deleting INBOX are
 * CANNOT; other names are NONEXISTENT.
 */
function refuseMailboxCall(
  data: MailboxCallRequest,
): { condition: MessageTransportCondition; reason: string } | undefined {
  switch (data.op) {
    case "createMailbox":
      return {
        condition: "CANNOT",
        reason: `Cannot create mailbox "${data.name}"`,
      };
    case "deleteMailbox":
      if (data.name !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
        return { condition: "NONEXISTENT", reason: missingMailbox(data.name) };
      }
      return {
        condition: "CANNOT",
        reason: `Cannot delete mailbox "${data.name}"`,
      };
    case "move":
    case "copy":
      return refuseMoveOrCopy(data.ref.mailbox, data.toMailbox);
    case "createList":
    case "listMembers":
    case "subscribe":
    case "unsubscribe":
      return {
        condition: "CANNOT",
        reason: "Distribution list management is not implemented",
      };
    case "search":
    case "thread":
    case "sync":
    case "getMailboxStatus":
    case "append":
    case "watch":
      if (data.mailbox !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
        return {
          condition: "NONEXISTENT",
          reason: missingMailbox(data.mailbox),
        };
      }
      return undefined;
    case "fetchHeaders":
    case "fetchStructure":
    case "fetchPart":
    case "fetchFull":
      if (data.ref.mailbox !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
        return {
          condition: "NONEXISTENT",
          reason: missingMailbox(data.ref.mailbox),
        };
      }
      return undefined;
    case "listMailboxes":
    case "readMailPart":
      return undefined;
  }
}

function refuseMoveOrCopy(
  fromMailbox: string,
  toMailbox: string,
): { condition: MessageTransportCondition; reason: string } {
  if (fromMailbox !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
    return { condition: "NONEXISTENT", reason: missingMailbox(fromMailbox) };
  }
  if (toMailbox !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
    return { condition: "NONEXISTENT", reason: missingMailbox(toMailbox) };
  }
  return {
    condition: "CANNOT",
    reason: `Cannot move/copy a message within "${WORKFLOW_RUN_MAILBOX_INBOX_DIR}"`,
  };
}

function mailboxCallFailure(
  data: MailboxCallRequest,
  reason: string,
  condition?: MessageTransportCondition,
): Extract<MailboxCallResponse, { ok: false }> {
  if (condition === undefined) {
    return { requestId: data.requestId, ok: false, op: data.op, reason };
  }
  return {
    requestId: data.requestId,
    ok: false,
    op: data.op,
    reason,
    condition,
  };
}

function projectFetchedMessage(
  message: InboundMessage,
): Extract<MailboxCallSuccess, { op: "fetchFull" }>["value"] {
  const value: Extract<MailboxCallSuccess, { op: "fetchFull" }>["value"] = {
    ref: message.ref,
    headers: message.headers,
    flags: message.flags,
    signatureStatus: message.signatureStatus,
  };
  if (message.content !== undefined) value.content = message.content;
  if (message.payload !== undefined) value.payload = message.payload;
  if (message.attachments !== undefined) {
    value.attachments = message.attachments.map((attachment) => {
      const projected: {
        name: string;
        contentType: string;
        dataBase64: string;
        part?: string;
      } = {
        name: attachment.name,
        contentType: attachment.contentType,
        dataBase64: base64Encode(attachment.data),
      };
      if (attachment.part !== undefined) projected.part = attachment.part;
      return projected;
    });
  }
  return value;
}

/**
 * The store reports arrivals and flag changes as one delta: split it on the
 * caller's `uidNext`, and copy flags out of their `Set`, which JSON would
 * encode as `{}`.
 */
function syncResultForCaller(
  mailbox: string,
  uidNext: number,
  result: MailboxSyncResult,
): Extract<MailboxCallSuccess, { op: "sync" }>["value"] {
  if (result.resync) {
    return {
      vanished: [],
      changed: [],
      newMessages: result.messages.map((message) => ({
        uid: message.uid,
        mailbox,
      })),
      fullResyncRequired: true,
    };
  }
  const newMessages: { uid: number; mailbox: string }[] = [];
  const changed: { uid: number; flags: string[] }[] = [];
  for (const message of result.changed) {
    if (message.uid >= uidNext) {
      newMessages.push({ uid: message.uid, mailbox });
    } else {
      changed.push({ uid: message.uid, flags: Array.from(message.flags) });
    }
  }
  return {
    vanished: [...result.vanished],
    changed,
    newMessages,
    fullResyncRequired: false,
  };
}

function projectPart(
  part: MessagePart,
): Extract<MailboxCallSuccess, { op: "fetchPart" }>["value"] {
  const value: Extract<MailboxCallSuccess, { op: "fetchPart" }>["value"] = {
    contentType: part.contentType,
    contentBase64: base64Encode(part.content),
  };
  if (part.encoding !== undefined) value.encoding = part.encoding;
  if (part.filename !== undefined) value.filename = part.filename;
  if (part.disposition !== undefined) value.disposition = part.disposition;
  return value;
}

/**
 * Each arrival is committed to the run's INBOX and announced with
 * `mailbox.notify`, so a step agent's `mail_wait` sees it mid-turn,
 * independent of the claim-check dispatch. The supervisor is the only
 * mailbox writer; the store is its lazily built in-memory mirror.
 */
export function createMailboxService(deps: {
  bindings: Pick<
    WorkflowSupervisorBindings,
    | "repoStore"
    | "workflowRunRepoId"
    | "workflowRunRef"
    | "anchorRunId"
    | "deploymentMailAddress"
  >;
  activeControlSender: () => ControlChannelSender | null;
}) {
  const { bindings, activeControlSender } = deps;
  const mailboxWritePrincipal: WorkflowRunSupervisorPrincipal = {
    kind: "supervisor",
    anchorRunId: bindings.anchorRunId,
  };
  let mailboxStore: SubstrateMailboxStore | null = null;
  // Claim-check identity -> mailbox uid, for the \Seen/$Processed mark on
  // dispatch. In-memory only: a missing entry skips the mark, which is
  // cosmetic, never a delivery guarantee.
  const mailboxUidByIdentity = new Map<string, number>();
  // Serializes every mutation of the shared in-memory mirror.
  let mailboxTail: Promise<void> = Promise.resolve();
  function runMailboxExclusive<T>(fn: () => Promise<T>): Promise<T> {
    const run = mailboxTail.then(fn, fn);
    mailboxTail = run.then(
      () => undefined,
      () => undefined,
    );
    return run;
  }
  async function getMailboxStore(): Promise<SubstrateMailboxStore> {
    if (mailboxStore === null) {
      mailboxStore = await createSubstrateMailboxStore({
        substrate: bindings.repoStore,
        repoId: bindings.workflowRunRepoId,
        principal: mailboxWritePrincipal,
        ref: bindings.workflowRunRef,
      });
    }
    return mailboxStore;
  }

  // The mirror drops raw bytes on flush and its read snapshot is pinned at
  // open, so reads need a fresh store. Flush first so it sees pending writes.
  async function openCommittedMailbox(): Promise<SubstrateMailboxStore> {
    const writer = await getMailboxStore();
    if (writer.pendingWrites) await writer.flush();
    return createSubstrateMailboxStore({
      substrate: bindings.repoStore,
      repoId: bindings.workflowRunRepoId,
      principal: mailboxWritePrincipal,
      ref: bindings.workflowRunRef,
    });
  }

  function storedEnvelopeFromHeaders(
    headers: MessageHeaders,
    messageId: string,
  ): StoredEnvelope {
    // No envelope date for a message that named none: the arrival time is
    // this process's observation, not a date the sender ever claimed.
    const parsed =
      headers.date === undefined ? undefined : new Date(headers.date);
    const date =
      parsed === undefined || Number.isNaN(parsed.getTime())
        ? undefined
        : parsed;
    return {
      // The header's own id, so it and `inReplyTo`/`references` come from
      // one parser; a second parser could split a parent from its reply.
      messageId: headers.messageId ?? messageId,
      from: headers.from,
      to: headers.to,
      subject: headers.subject ?? "",
      date,
      inReplyTo: headers.inReplyTo,
      references: headers.references ?? [],
      interchangeType: headers.interchangeType,
      interchangeCorrelationId: headers.interchangeCorrelationId,
    };
  }

  /**
   * Commit a fresh arrival to the mailbox, then notify the child. Best-effort:
   * the claim-check inbox is the delivery contract, so a fault here is logged
   * and never withholds the ack. Notify follows the flush so the child reads
   * committed state.
   */
  async function commitInboundToMailbox(
    identity: string,
    messageId: string,
    rawMessage: Uint8Array,
  ): Promise<void> {
    try {
      await runMailboxExclusive(async () => {
        // Callers commit only a fresh entry; this still refuses a double append.
        if (mailboxUidByIdentity.has(identity)) return;
        let decoded: ReturnType<typeof decodeMail>;
        try {
          decoded = decodeMail(rawMessage);
        } catch (cause) {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`eager mailbox commit: dropping undecodable inbound mail ${messageId}: ${message}`;
          return;
        }
        const store = await getMailboxStore();
        const uid = store.append(
          rawMessage,
          storedEnvelopeFromHeaders(decoded.headers, messageId),
          [],
        );
        mailboxUidByIdentity.set(identity, uid);
        await store.flush();
        const commit = await bindings.repoStore.resolveRef(
          mailboxWritePrincipal,
          bindings.workflowRunRepoId,
          bindings.workflowRunRef,
        );
        if (commit === null) {
          logger.error`eager mailbox commit: ${bindings.workflowRunRef} did not resolve after flush; skipping mailbox.notify for ${messageId}`;
          return;
        }
        const sender = activeControlSender();
        if (sender === null) {
          logger.info`eager mailbox commit: no active control sender; committed ${messageId} as uid ${String(uid)} without mailbox.notify`;
          return;
        }
        await sender.send({
          type: "mailbox.notify",
          data: {
            runId: deriveWorkflowRunId(bindings.deploymentMailAddress),
            mailbox: WORKFLOW_RUN_MAILBOX_INBOX_DIR,
            uid,
            headers: decoded.headers,
          },
        });
      });
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`eager mailbox commit failed for ${messageId}; mail still delivered via claim-check dispatch: ${message}`;
    }
  }

  /**
   * Flag a dispatched message \Seen/$Processed. Not awaited: the flag is
   * cosmetic, so a fault is logged and never fails the turn.
   */
  function markMailboxProcessed(identity: string): void {
    const uid = mailboxUidByIdentity.get(identity);
    if (uid === undefined) return;
    void runMailboxExclusive(async () => {
      try {
        const store = await getMailboxStore();
        if (store.find(uid) === undefined) return;
        store.addFlags(uid, [MAILBOX_FLAG_SEEN, MAILBOX_FLAG_PROCESSED]);
        await store.flush();
      } finally {
        // Bounds the map; inside the exclusive section so it never interleaves
        // with the arrival path's `has(identity)` check.
        mailboxUidByIdentity.delete(identity);
      }
    }).catch((cause) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`mailbox flag mark failed for ${identity} (uid ${String(uid)}): ${message}`;
    });
  }

  /**
   * Apply a child's flag write or expunge to the mailbox the supervisor alone
   * writes. Flushed before the reply so the child's next read sees it.
   */
  async function mutateMailbox(
    controlSender: ControlChannelSender,
    data: Extract<ControlPayload, { type: "mailbox.mutate.request" }>["data"],
    stillCurrent: () => boolean,
  ): Promise<void> {
    // Any other name would otherwise mutate INBOX and report success.
    if (data.mailbox !== WORKFLOW_RUN_MAILBOX_INBOX_DIR) {
      await controlSender.send({
        type: "mailbox.mutate.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: false,
            reason: `unknown mailbox "${data.mailbox}"; only ${WORKFLOW_RUN_MAILBOX_INBOX_DIR} is writable`,
            condition: "NONEXISTENT",
          },
        },
      });
      return;
    }
    try {
      const applied = await runMailboxExclusive(async () => {
        // The lock can be held long enough for the child to be replaced.
        if (!stillCurrent()) return null;
        const store = await getMailboxStore();
        if (data.op === "expunge") {
          // Copy the uids first: `remove` splices the live array.
          const uids = store.messages
            .filter((m) => m.flags.has(MAILBOX_FLAG_DELETED))
            .map((m) => m.uid);
          for (const uid of uids) {
            store.remove(uid);
            // Only bounds the map; `markMailboxProcessed` checks `find`.
            for (const [identity, mappedUid] of mailboxUidByIdentity) {
              if (mappedUid === uid) mailboxUidByIdentity.delete(identity);
            }
          }
          await store.flush();
          return { expungedUids: uids };
        }
        if (data.op === "addFlags") {
          store.addFlags(data.uid, data.flags);
        } else {
          store.removeFlags(data.uid, data.flags);
        }
        await store.flush();
        return {};
      });
      if (applied === null) {
        logger.warn`mailbox.mutate.request from a child that stopped being active while it waited for the mailbox; requestId=${data.requestId} dropped`;
        return;
      }
      await controlSender.send({
        type: "mailbox.mutate.response",
        data: {
          requestId: data.requestId,
          result:
            applied.expungedUids === undefined
              ? { ok: true }
              : { ok: true, expungedUids: applied.expungedUids },
        },
      });
    } catch (cause) {
      // Also reached when the mutation landed but its reply failed to send, so
      // the child can see an error for a mutation that landed. Applying before
      // replying allows that.
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "mailbox.mutate.response",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    }
  }

  /**
   * Answer one mailbox operation for the child that asked. `fetchFull`
   * verifies with no key, so the signature status stays `unknown`. `append`
   * does not notify.
   */
  async function callMailbox(
    controlSender: ControlChannelSender,
    data: MailboxCallRequest,
    stillCurrent: () => boolean,
  ): Promise<void> {
    const refusal = refuseMailboxCall(data);
    if (refusal !== undefined) {
      await controlSender.send({
        type: "mailbox.call.response",
        data: mailboxCallFailure(data, refusal.reason, refusal.condition),
      });
      return;
    }
    try {
      const answer = await answerMailboxCall(data, stillCurrent);
      if (answer === null) {
        logger.warn`mailbox.call.request from a child that stopped being active while it waited for the mailbox; requestId=${data.requestId} dropped`;
        return;
      }
      await controlSender.send({
        type: "mailbox.call.response",
        data: answer,
      });
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      const condition = isMessageTransportError(cause)
        ? cause.condition
        : undefined;
      await controlSender.send({
        type: "mailbox.call.response",
        data: mailboxCallFailure(data, reason, condition),
      });
    }
  }

  async function answerMailboxCall(
    data: MailboxCallRequest,
    stillCurrent: () => boolean,
  ): Promise<MailboxCallSuccess | null> {
    switch (data.op) {
      case "listMailboxes":
        return {
          requestId: data.requestId,
          ok: true,
          op: "listMailboxes",
          value: [{ name: WORKFLOW_RUN_MAILBOX_INBOX_DIR }],
        };
      case "watch":
        return { requestId: data.requestId, ok: true, op: "watch" };
      case "readMailPart": {
        // The blobs were committed under this principal and ref. A reader
        // opened against any other identity looks at a different tree.
        const reader = createMailPartReader({
          substrate: bindings.repoStore,
          repoId: bindings.workflowRunRepoId,
          principal: mailboxWritePrincipal,
          ref: bindings.workflowRunRef,
        });
        const bytes = await reader.read(data.partRef);
        return {
          requestId: data.requestId,
          ok: true,
          op: "readMailPart",
          value: { contentBase64: base64Encode(bytes) },
        };
      }
      case "search": {
        const query = reviveSearchDates(data.query);
        return runMailboxExclusive(async () => {
          const store = await openCommittedMailbox();
          const value = await executeSearch(data.mailbox, store, query);
          const success: MailboxCallSuccess = {
            requestId: data.requestId,
            ok: true,
            op: "search",
            value,
          };
          return success;
        });
      }
      case "thread": {
        const query =
          data.query === undefined ? undefined : reviveSearchDates(data.query);
        return runMailboxExclusive(async () => {
          const store = await openCommittedMailbox();
          const value =
            query === undefined
              ? await executeThread(data.mailbox, store, data.algorithm)
              : await executeThread(data.mailbox, store, data.algorithm, query);
          const success: MailboxCallSuccess = {
            requestId: data.requestId,
            ok: true,
            op: "thread",
            value,
          };
          return success;
        });
      }
      case "fetchHeaders":
      case "fetchStructure":
      case "fetchFull":
      case "fetchPart": {
        const ref = data.ref;
        return runMailboxExclusive(async () => {
          const store = await openCommittedMailbox();
          if (data.op === "fetchHeaders") {
            const value = await fetchHeaders(ref, store);
            const success: MailboxCallSuccess = {
              requestId: data.requestId,
              ok: true,
              op: "fetchHeaders",
              value,
            };
            return success;
          }
          if (data.op === "fetchStructure") {
            const value = await fetchStructure(ref, store);
            const success: MailboxCallSuccess = {
              requestId: data.requestId,
              ok: true,
              op: "fetchStructure",
              value,
            };
            return success;
          }
          if (data.op === "fetchPart") {
            const value = projectPart(
              await fetchPart(ref, data.partPath, store),
            );
            const success: MailboxCallSuccess = {
              requestId: data.requestId,
              ok: true,
              op: "fetchPart",
              value,
            };
            return success;
          }
          const value = projectFetchedMessage(
            await fetchFull(ref, store, () => undefined),
          );
          const success: MailboxCallSuccess = {
            requestId: data.requestId,
            ok: true,
            op: "fetchFull",
            value,
          };
          return success;
        });
      }
      case "sync":
        return runMailboxExclusive(async () => {
          const store = await getMailboxStore();
          const result = store.sync({
            uidValidity: data.uidValidity,
            highestModSeq: data.highestModSeq,
          });
          const success: MailboxCallSuccess = {
            requestId: data.requestId,
            ok: true,
            op: "sync",
            value: syncResultForCaller(data.mailbox, data.uidNext, result),
          };
          return success;
        });
      case "getMailboxStatus":
        return runMailboxExclusive(async () => {
          const store = await getMailboxStore();
          const unseen = store.messages.filter(
            (message) => !message.flags.has(MAILBOX_FLAG_SEEN),
          ).length;
          const success: MailboxCallSuccess = {
            requestId: data.requestId,
            ok: true,
            op: "getMailboxStatus",
            value: {
              total: store.messages.length,
              unseen,
              recent: 0,
              uidNext: store.uidNext,
              uidValidity: store.uidValidity,
              highestModSeq: store.highestModSeq,
            },
          };
          return success;
        });
      case "append": {
        const appended: {
          headers: MessageHeaders;
          content?: string;
          payload?: InboundMessage["payload"];
        } = { headers: data.headers };
        if (data.content !== undefined) appended.content = data.content;
        if (data.payload !== undefined) appended.payload = data.payload;
        const flags = data.flags === undefined ? [] : data.flags;
        // Encode before the lock so a bad Message-ID or Date throws before
        // the mirror: an Invalid Date there would wedge every later write.
        const stored = inboundMessageToRaw(appended);
        return runMailboxExclusive(async () => {
          // The lock can be held long enough for the child to be replaced.
          if (!stillCurrent()) return null;
          const store = await getMailboxStore();
          const uid = store.append(stored.raw, stored.envelope, flags);
          await store.flush();
          const success: MailboxCallSuccess = {
            requestId: data.requestId,
            ok: true,
            op: "append",
            value: { uid, mailbox: data.mailbox },
          };
          return success;
        });
      }
      case "createMailbox":
      case "deleteMailbox":
      case "move":
      case "copy":
      case "createList":
      case "listMembers":
      case "subscribe":
      case "unsubscribe":
        throw new Error(`mailbox call ${data.op} has no answer`);
    }
  }

  return {
    commitInboundToMailbox,
    markMailboxProcessed,
    mutateMailbox,
    callMailbox,
  };
}
