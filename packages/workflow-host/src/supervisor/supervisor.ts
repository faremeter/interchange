// Per-deployment supervisor: the in-host object that owns one
// workflow-process child for the lifetime of an active deployment.
//
// The child starts only through the injected `bindings.subprocessSpawner`,
// so a host chooses how (a process, an isolate) and tests stub it. Its
// spawn env carries the channel id, the event-channel HMAC key and the
// control-channel IPC public key -- never a private key and never the
// principal-signing key.
//
// Every CancelRequested origin, `self` included, is signed by the
// supervisor via `commitCancelRequested`; the child only forwards its
// reason over the control IPC.

import { type } from "arktype";

import { getLogger } from "@intx/log";

import { generateKeyPair } from "@intx/crypto";
import {
  claimCheckIdentity,
  enqueueInbox as defaultEnqueueInbox,
  dequeueToProcessing as defaultDequeueToProcessing,
  hasInboxEntries as defaultHasInboxEntries,
  markConsumed as defaultMarkConsumed,
  scanRunsForBoot,
  readCommittedWorkflowRunLifecycle,
  replayProcessingToInbox as defaultReplayProcessingToInbox,
  StaleInboxEnqueueError,
  NotInProcessingError,
  DEFAULT_CONSUMED_RETENTION_MS,
  WriteNotDurableError,
  WORKFLOW_RUN_MAILBOX_INBOX_DIR,
  type ClaimCheckEnvelope,
  type Principal,
  type WorkflowRunSupervisorPrincipal,
  type WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions/substrate";
import { validateAttachments } from "@intx/types/attachment-validation";
import { MAX_MAIL_OUTBOUND_BODY_BYTES } from "@intx/types/sidecar";
import { base64Decode, base64Encode } from "@intx/types/base64";
import {
  deriveDeliveryKey,
  deriveMessageId,
  type InboundDelivery,
} from "@intx/types/message-id";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";
import { signalName } from "@intx/types/signals";
import { RepoId } from "@intx/types/repo";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type { WorkflowProjectionDefinition } from "@intx/types/sidecar";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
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
import {
  isMessageTransportError,
  type InboundMessage,
  type Mail,
  type MessageHeaders,
  type MessagePart,
  type MessageTransportCondition,
  type OutboundMessage,
} from "@intx/types/mail-transport";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { CancelOrigin, ConsumedMailIdentity } from "@intx/workflow";
import type { TerminalRunEvent } from "@intx/workflow/state-machine";

import {
  createControlChannelSender,
  type ControlChannelSender,
} from "../ipc/control-sender";
import { generateChannelId, generateHmacKey } from "../ipc/crypto";
import { receiveControlChannel } from "../ipc/control-receiver";
import { receiveEventChannel, type EventPayload } from "../ipc/event-channel";
import { reviveSearchDates } from "../ipc/search-query-wire";
import type {
  AuthoritySetData,
  ControlPayload,
  OutboundMessagePayload,
} from "../ipc/control-payloads";

import {
  type CredentialsSnapshot,
  toCredentialsSnapshotPayload,
} from "./credentials";
import {
  type ChildDefinitionReport,
  waitForDefinition,
  waitForReady,
} from "./child-handshake";
import { commitCancelRequested } from "./cancel-signing";
import { commitRunFailed } from "./terminal-commit";
import { buildChildSpawnEnv } from "./spawn-env";
import { compactRunEvents } from "./run-event-compaction";
import { recoverInterruptedCompactions } from "./run-event-recovery";
import { decodeMail } from "@intx/mime";
import {
  commitMail,
  createMailPartReader,
  InvalidMailError,
} from "../adapters/mail-part-store";
import { mergeCredentialDelivery } from "../child/credential-cell";
import {
  createSubstrateMailboxStore,
  type MailboxSyncResult,
  type SubstrateMailboxStore,
} from "../adapters/substrate-mailbox-store";
import {
  createDrainTimeoutAccumulator,
  DEFAULT_DRAIN_TIMEOUT_MS,
  type DrainTimeoutAccumulator,
} from "./drain-timeout";
import {
  createRecyclePolicy,
  triggerRecycle,
  type ChildWiring,
  type RecycleAttempt,
  type RecycleOrigin,
  type RecyclePolicy,
} from "./recycle";
import type {
  DispatchStructuralCounters,
  DispatchSubstrateLeg,
  InboxPrimitives,
  RecordedStandby,
  SubprocessHandle,
  SuspensionRelease,
  TerminalEventSource,
  WorkflowSupervisorBindings,
} from "./types";
import {
  createTerminalBroadcaster,
  type TerminalBroadcaster,
} from "./terminal-broadcaster";
import { createMailLedger, type LedgerMail } from "./mail-ledger";
import {
  DEFAULT_KILL_TIMEOUT_MS,
  DEFAULT_READY_TIMEOUT_MS,
  defaultClearTimer,
  defaultSetTimer,
  killChildHandle,
  waitDeadline,
} from "./child-termination";
import { raceAbort } from "./race-abort";

const logger = getLogger(["workflow-host", "supervisor"]);

/** IMAP system flag marking a dispatched mailbox entry as read. */
const MAILBOX_FLAG_SEEN = "\\Seen";
/** Keyword flag marking a mailbox entry dispatched as a workflow turn. */
const MAILBOX_FLAG_PROCESSED = "$Processed";
/** IMAP flag a step agent sets via `mail_flag` to have `expunge` remove the entry. */
const MAILBOX_FLAG_DELETED = "\\Deleted";

/**
 * The longest composed message, in base64 characters, that run code can post.
 * The margin leaves room for the JSON wrapper inside the hub's body cap.
 */
const MAX_COMPOSED_MAIL_BASE64_LENGTH = MAX_MAIL_OUTBOUND_BODY_BYTES - 1024;

/** Unexpected child exits within the crash-loop window that latch the deployment. */
export const DEFAULT_CRASH_LOOP_MAX_COUNT = 3;

/** Sliding window (ms) for `DEFAULT_CRASH_LOOP_MAX_COUNT`. */
export const DEFAULT_CRASH_LOOP_WINDOW_MS = 60_000;

/**
 * How long (ms) a child that a crash respawn or a wake started must stay up
 * before the crash counter and the backoff reset, so flapping followed by
 * stability does not latch for good.
 */
export const DEFAULT_CRASH_LOOP_STABLE_RESET_MS = 60_000;

/** Wait (ms) before the first respawn after an unexpected exit. */
export const DEFAULT_RESPAWN_BACKOFF_INITIAL_MS = 1_000;

/**
 * Cap (ms) on the respawn backoff. Below the crash-loop window so a slow
 * flapper's crashes still land inside it and latch.
 */
export const DEFAULT_RESPAWN_BACKOFF_MAX_MS = 30_000;

/**
 * Watchdog for `reEmitParkedCorrelations`' wait on the child, so a
 * wedged-but-alive child cannot hang the reconnect caller.
 */
export const DEFAULT_PARKED_QUERY_WATCHDOG_MS = 30_000;

// The wake reason of a respawn `wake()` asked for.
const REQUESTED_WAKE = "wake";
// The wake reason of a respawn that lets the child apply a cancellation.
const CANCELLATION_WAKE = "cancel";
// What may run a paused child again: the Hub's wake, and a cancellation, which
// the child applies from its log.
const WAKES_A_PAUSED_CHILD: ReadonlySet<string> = new Set([
  REQUESTED_WAKE,
  CANCELLATION_WAKE,
]);

// A standby attempt's final check holds dispatch and signals back, and a signal
// holds its address's frames behind it, a forced stop among them. A check that
// does not finish within this bound counts the child as working and they go on.
const QUIET_CHECK_WATCHDOG_MS = 30_000;

/**
 * Backstop for `waitForRunTerminalOrPark`: a lost park wake or a wedged child
 * would otherwise hang the dispatch loop forever. Far beyond any healthy
 * dispatch; when it fires the dispatch fails loudly and the mail stays
 * reclaimable, never consumed.
 */
export const TERMINAL_OR_PARK_BACKSTOP_MS = 300_000;

// Attempts to consume mail a resumed run took, a second and then four apart.
const OWNED_CONSUME_ATTEMPTS = 3;
const OWNED_CONSUME_BACKOFF_MS = 1_000;
// A mail whose dispatch failed before any run took it goes back to the inbox
// and is tried again, this many times in all, before it is rejected. The wait
// before each new try is four times the one before it.
const DISPATCH_ATTEMPTS = 5;
/** Wait (ms) before the first new try of a mail whose dispatch failed. */
export const DEFAULT_DISPATCH_RETRY_BACKOFF_MS = 1_000;
// The longest wait before a failed write that puts mail back or rejects it is
// tried again.
const DISPATCH_SETTLE_BACKOFF_MAX_MS = 30_000;
// Dequeues that keep failing this long stop the deployment: no mail can leave
// its inbox. Mail that arrives meanwhile ends a retry's wait early, so a count
// of tries alone could stop it within seconds of a passing fault.
const DEQUEUE_FAILURE_LIMIT_MS = 120_000;

/** Public surface returned by `createWorkflowSupervisor`. */
export interface WorkflowSupervisor {
  /**
   * Spawn the child, complete the IPC handshake, register the mail address
   * and start forwarding mail. Resolves once the child is ready and its
   * credentials are pushed.
   */
  spawn(opts: SpawnOpts): Promise<SpawnResult>;
  /**
   * Restore a deployment its host recorded in standby. While the run's history
   * is unchanged it takes mail and re-sends its parks without a child, until an
   * input wakes it; otherwise the child starts as on `spawn`, and the result
   * says why.
   */
  restoreInStandby(
    opts: SpawnOpts,
    standby: RecordedStandby,
  ): Promise<StandbyRestore>;
  /**
   * Sign and commit a CancelRequested event under the named origin. An active
   * child's runtime writer is flushed and paused before the signed append. The
   * caller owns the deadline for an unresponsive child.
   */
  requestCancel(opts: CancelRequestOpts): Promise<CancelCommitInfo>;
  /**
   * Tear the deployment down: unregister the mail address, kill the
   * child, dispose subscriptions, await child exit. Idempotent.
   */
  shutdown(): Promise<void>;
  /**
   * Send `drain` to the child and arm a drainTimeout accumulator for every
   * in-flight run; on expiry the supervisor commits a signed
   * `CancelRequested{origin: "supervisor-drain"}` per run. Resolves once the
   * drain mail is forwarded; the accumulators stop on shutdown or a terminal
   * phase.
   */
  drain(opts: DrainOpts): Promise<void>;
  /** Recycle the child: drain, kill, respawn with a fresh channelId. */
  recycle(opts: RecycleOpts): Promise<RecycleAttempt>;
  /**
   * Deliver a signal to the child as a `signal.deliver` frame. The child
   * commits `SignalReceived` itself so it stays the only writer of the run's
   * events.
   *
   * Throws when the child is not addressable (idle / stopping / stopped); the
   * caller serializes delivery against `spawn`. A standby attempt past its
   * final check settles first, and a child in standby is respawned for it.
   */
  deliverSignal(opts: DeliverSignalOpts): Promise<void>;
  /**
   * Push refreshed credential material to the child. Phase-guarded to
   * starting/running so a frame is never written into a recycling child's
   * closing pipe. A revoked credential is sent without material so the child
   * evicts it.
   */
  deliverCredentials(opts: DeliverCredentialsOpts): Promise<void>;
  /**
   * Re-read a live run's `runs/<runId>/grants.json` and push it as
   * `grants-updated`, so a standing approval takes effect mid-run. A non-live
   * child is normal here, so this returns `skipped` instead of throwing; a send
   * failure is logged but non-fatal since the durable file governs the next
   * barrier or respawn. Only that file is pushed, never caller grants.
   */
  deliverGrants(runId: string): Promise<"pushed" | "skipped">;
  /**
   * Re-emit every correlation the child is parked on through
   * `onSuspensionRegister`, recovering a `park.notify` the hub missed while it
   * was down. In standby it re-sends the stopped child's parks.
   *
   * Safe to call at any time: a non-addressable phase is a no-op (the next
   * spawn re-drives it), and a failed or timed-out query is logged and dropped
   * because the hub co-write is idempotent.
   */
  reEmitParkedCorrelations(): Promise<void>;
  /**
   * The supervisor's merged mirror of every credential delivery: the deploy
   * delivery plus each `deliverCredentials` update, revokes applied. It is
   * what the next child's `authority.set` carries, so the host seals it into
   * the run record. `null` when the deployment has never had any.
   */
  credentialDelivery(): CredentialDelivery | null;
  /**
   * Stop the child once every run only waits on outside input, keeping the
   * mail subscription and address registration. With `minQuietMs`, refuse at
   * once with `StandbyNotIdleError` unless every run has been quiet that long
   * with no timer due within it (or the child is already in standby).
   * Otherwise wait for the child to report quiet, then stop handing it input,
   * ask again, and hold its writes until it stops. A held write means it is
   * working again: before the stop an explicit attempt waits again (a
   * conditional one refuses), after it the child is woken. Rejects with
   * `StandbyAbandonedError` when `wake`, `abandonStandby`, a cancellation,
   * shutdown or (for a conditional attempt) an explicit `enterStandby` calls
   * it off, and with `StandbyRefusedError` when the child restarts, the run
   * ends, or mail waits in the inbox.
   *
   * A child in standby is respawned for mail, a signal, a cancellation, its
   * earliest timer, or `wake`.
   *
   * With `pause`, the standby is recorded paused: inbox mail and mail taken
   * but not yet handed to the child stay for the wake. Unsettled
   * failed-dispatch mail, and work begun after quiet, reject with
   * `StandbyDeferredError`. A pause joining after the stop recorded the
   * standby leaves the mark to `holdStandby`.
   */
  enterStandby(opts?: {
    minQuietMs?: number;
    pause?: boolean;
  }): Promise<StandbyOutcome>;
  /**
   * Whether `enterStandby({ minQuietMs })` would go on to its final check,
   * without starting an attempt: nothing is stopped or held back. Resolves
   * when every run has been quiet for at least `minQuietMs` with no timer due
   * within it, or the child is in standby already, and rejects as that attempt
   * would before its final check, with `StandbyDeferredError` while a standby
   * attempt runs.
   */
  checkIdle(minQuietMs: number): Promise<void>;
  /**
   * Pause the child a standby attempt stopped: from then on only `wake` or a
   * cancellation respawns it, not mail, a signal, its timer, or a restart.
   * Rejects with `StandbyDeferredError` when the child runs again before the
   * pause takes hold, and with `StandbyRefusedError` when the pause could not
   * be recorded, which runs the child again.
   */
  holdStandby(): Promise<void>;
  /**
   * Whether the child is paused, by a pause still being recorded too, and no
   * wake is running it again.
   */
  isPaused(): boolean;
  /** Abandon a standby attempt in progress, or respawn a child in standby. */
  wake(): Promise<void>;
  /**
   * Abandon a standby attempt in progress for `reason`. One whose stop has
   * begun runs the child again; a child an earlier standby attempt stopped
   * stays in standby.
   */
  abandonStandby(reason: string): void;
}

/** A standby attempt that stopped the child. */
export type StandbyOutcome = {
  /** The earliest timer the child had queued: the supervisor wakes for it. */
  wakeAt?: string;
};

/** How `restoreInStandby` restored a deployment. */
export type StandbyRestore =
  | { inStandby: true }
  | {
      inStandby: false;
      /** Why the child started, worded to follow "woken by". */
      reason: string;
    };

/** A standby attempt that was refused or abandoned. */
export class StandbyRefusedError extends Error {
  override name = "StandbyRefusedError";
}

/**
 * A standby attempt or idle check put off: the child is starting or
 * restarting, or another attempt or check is in the way. It can be asked for
 * again.
 */
export class StandbyDeferredError extends StandbyRefusedError {
  override name = "StandbyDeferredError";
}

/**
 * A standby attempt called off by a wake, a cancellation, a shutdown, its
 * caller or, for a conditional attempt, an explicit standby.
 */
export class StandbyAbandonedError extends StandbyRefusedError {
  override name = "StandbyAbandonedError";
}

/**
 * A conditional standby attempt (`minQuietMs`) or idle check refused because
 * the deployment is busy, its runs have not been quiet long enough, a timer is
 * due within `minQuietMs`, input still waits for the child, or the run has
 * ended. `quietForMs` is how long the child had been quiet, 0 in every case
 * but the second.
 */
export class StandbyNotIdleError extends StandbyRefusedError {
  override name = "StandbyNotIdleError";
  constructor(
    readonly quietForMs: number,
    message = "its runs have not waited long enough",
  ) {
    super(message);
  }
}

/** A dispatch gave up waiting for its run to park or end. */
class DispatchWaitTimeoutError extends Error {
  override name = "DispatchWaitTimeoutError";
}

/** The child declined mail a dispatch handed it for a run that is still live. */
class MailDeclinedError extends Error {
  override name = "MailDeclinedError";
}

/** A dispatch could not take mail out of the inbox. */
class DequeueFailedError extends Error {
  override name = "DequeueFailedError";
}

export type SpawnOpts = {
  /**
   * The hub-approved wire hash of the deployment's workflow definition. The
   * child verifies its closure against it, and the supervisor checks every
   * child's reported definition against it too.
   */
  definitionHash: string;
  /** Called for each verified InferenceEvent the child publishes. */
  onInferenceEvent: (event: EventPayload) => void;
};

export type SpawnResult = {
  /** Child process pid. */
  pid: number;
  /** IPC channelId minted for this spawn. */
  channelId: string;
};

export type CancelRequestOpts = {
  runId: string;
  origin: CancelOrigin;
  reason: string;
  /** ISO-8601 commit timestamp. */
  at: string;
};

export type CancelCommitInfo = {
  commitSha: string;
  seq: number;
};

export type DrainOpts = {
  /**
   * Sent on the `drain` frame for the child's logs only. The supervisor's
   * drain timeout is `WorkflowSupervisorBindings.drainTimeoutMs`.
   */
  deadlineMs: number;
};

export type DeliverSignalOpts = {
  /** Run the signal targets. The child rejects a delivery whose runId is unknown. */
  runId: string;
  /** Signal name the run's `awaitSignal` step matches against. */
  signalName: string;
  /** Dedup id; the run rejects a repeat, so mint a fresh one per call. */
  signalId: string;
  /** Opaque signal payload the awaiter resolves with. */
  payload: unknown;
  /**
   * The onTrigger relay park this delivery addresses. Omitted, the
   * delivery is name-FIFO and does not complete a correlated park.
   */
  correlationId?: string;
};

export type DeliverCredentialsOpts = {
  /**
   * The refreshed credential material and per-handle descriptors. The child
   * MERGES this into its cell (materials upsert by credentialId, bindings by
   * consumer-and-handle); it does not evict by omission.
   */
  delivery: CredentialDelivery;
  /**
   * CredentialIds to drop from the child's cell (a deletion or a deliberate
   * revocation). The child removes each id's material and any binding that
   * references it. A pure revocation pairs an empty `delivery` with these ids.
   */
  revoke?: string[];
};

export type RecycleOpts = {
  reason: string;
  /**
   * Defaults to `"operator"`; the policy timer passes `"policy"` and the
   * child's `recycle.request` frame passes `"self"`.
   */
  origin?: RecycleOrigin;
};

type MailboxCallRequest = Extract<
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
 * A grants snapshot for a child, and the authority revision it was read at.
 * `failed` marks a read that threw: a new child then gets no snapshot, and a
 * resend keeps the child's current one.
 */
type ReadAuthority = {
  snapshot: CredentialsSnapshot | null;
  revision: number;
  failed: boolean;
};

/**
 * A spawn that has not yet published `state`. A shutdown in that window marks
 * it cancelled and waits for `done`; the spawn then kills any child it started
 * instead of publishing. `cancel` resolves with the mark so a wait on the
 * child ends at the shutdown, not at its own deadline.
 */
type PendingSpawn = {
  cancelled: boolean;
  cancel: PromiseWithResolvers<undefined>;
  done: PromiseWithResolvers<undefined>;
};

/** Construct a per-deployment supervisor; every host dependency comes through `bindings`. */
export function createWorkflowSupervisor(
  bindings: WorkflowSupervisorBindings,
): WorkflowSupervisor {
  let state: SupervisorState = { phase: "idle" };
  let shutdownPromise: Promise<void> | null = null;
  // Replacement processes belong to shutdown before their ready handshake
  // transfers ownership to the active state.
  const uninstalledChildren = new Set<SubprocessHandle>();
  // Seeds every spawn and pre-trigger barrier. `deliverCredentials` mutates it,
  // so re-assertion must read this and not the frozen
  // `bindings.credentialDelivery`, which would re-add evicted credentials and
  // drop runtime updates. Normalized with the child's merge so it matches the
  // child's cell. Outside `state` so it survives phase transitions.
  let currentCredentialDelivery: CredentialDelivery | null =
    bindings.credentialDelivery !== undefined
      ? mergeCredentialDelivery(null, bindings.credentialDelivery, undefined)
      : null;
  // Bumped by every grants refresh and every mirror change, also one that
  // reaches no child. A new child whose `authority.set` was built at an older
  // revision gets the frame again once it is the live target, so an update
  // that arrived while it was starting or recycling is not lost.
  let authorityRevision = 0;
  let pendingSpawn: PendingSpawn | null = null;
  /**
   * Runs observed terminal in this process. Holding the observation covers the
   * window before the working tree shows the terminal commit. Membership is
   * permanent: the top-level run is never fired again.
   */
  const terminalRunIds = new Set<string>();
  // Measurement only: the message the dispatch loop is servicing. Dispatch is
  // serial, so a child-proxied `substrate.write.request` belongs to it; the
  // step-state and run-event legs take their per-message key from here
  // because their paths do not name the message.
  let currentDispatchMessageId: string | null = null;
  /** Armed by `drain()`; held so `shutdown()` stops them before they fire on a disposed supervisor. */
  const drainAccumulators = new Map<string, DrainTimeoutAccumulator>();
  // Each stop is guarded, so one that throws does not leave the rest armed.
  function stopDrainAccumulators(during: string): void {
    for (const accumulator of drainAccumulators.values()) {
      try {
        accumulator.stop();
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`drain accumulator stop threw during ${during}: ${message}`;
      }
    }
    drainAccumulators.clear();
  }
  const accumulatorFactory =
    bindings.drainTimeoutAccumulatorFactory ?? createDrainTimeoutAccumulator;
  const drainNow = bindings.now ?? Date.now;
  const drainSetTimer =
    bindings.setTimer ?? ((cb: () => void, ms: number) => setTimeout(cb, ms));
  const drainClearTimer =
    bindings.clearTimer ??
    ((h: unknown) => {
      // The default `drainSetTimer` hands out `setTimeout` handles.
      if (h !== null && typeof h === "object") {
        // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- handle round-trip: the matching `drainSetTimer` returns `ReturnType<typeof setTimeout>`; the accumulator preserves opaqueness, which forces a re-assertion here
        clearTimeout(h as ReturnType<typeof setTimeout>);
      }
    });
  const drainTimeoutMs = bindings.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;
  const parkedQueryWatchdogMs =
    bindings.parkedQueryWatchdogMs ?? DEFAULT_PARKED_QUERY_WATCHDOG_MS;

  // A throwing observer is logged and swallowed so a benchmark hook cannot
  // wedge dispatch.
  function emitDispatchTiming(
    messageId: string,
    marker: "dispatch-start" | "reply-produced",
    atMs: number,
  ): void {
    const observer = bindings.onDispatchTiming;
    if (observer === undefined) return;
    try {
      observer({ messageId, marker, atMs });
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`onDispatchTiming observer threw for ${messageId} (${marker}): ${message}`;
    }
  }

  // Measurement only: start/end marks around one substrate leg. `end` carries
  // the structural counters so a leg's per-message cost can be tied to what
  // grows. A throwing observer is logged and swallowed, and nothing is
  // sampled when the observer is unwired.
  function legMarkStart(messageId: string, leg: DispatchSubstrateLeg): number {
    if (bindings.onDispatchLegTiming === undefined) return 0;
    const atMs = performance.now();
    try {
      bindings.onDispatchLegTiming({
        messageId,
        leg,
        phase: "start",
        atMs,
      });
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`onDispatchLegTiming observer threw for ${messageId} (${leg} start): ${message}`;
    }
    return atMs;
  }

  function legMarkEnd(messageId: string, leg: DispatchSubstrateLeg): void {
    const observer = bindings.onDispatchLegTiming;
    if (observer === undefined) return;
    const atMs = performance.now();
    let counters: DispatchStructuralCounters | undefined;
    try {
      counters = bindings.dispatchDiagnostics?.sampleStructuralCounters(
        bindings.repoStore.getRepoDir(bindings.workflowRunRepoId),
      );
    } catch (cause) {
      // A failed counter read must not lose the leg's timing.
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`structural-counter sample failed for ${messageId} (${leg}): ${message}`;
    }
    try {
      observer({
        messageId,
        leg,
        phase: "end",
        atMs,
        ...(counters !== undefined ? { counters } : {}),
      });
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`onDispatchLegTiming observer threw for ${messageId} (${leg} end): ${message}`;
    }
  }

  // Measurement only: every `repackEveryMessages`-th dispatched message forces
  // a repack after `markConsumed`. The dispatch loop is the only writer and
  // blocks on the gc, so no commit interleaves.
  const diagnostics = bindings.dispatchDiagnostics;
  const repackEvery = diagnostics?.repackEveryMessages;
  if (
    repackEvery !== undefined &&
    !(Number.isInteger(repackEvery) && repackEvery > 0)
  ) {
    throw new Error(
      `createWorkflowSupervisor: dispatchDiagnostics.repackEveryMessages must be a positive integer, got ${String(repackEvery)}`,
    );
  }
  let dispatchedSinceRepack = 0;
  function maybeRepack(runId: string): void {
    if (diagnostics === undefined || repackEvery === undefined) return;
    dispatchedSinceRepack += 1;
    if (dispatchedSinceRepack < repackEvery) return;
    dispatchedSinceRepack = 0;
    const repoDir = bindings.repoStore.getRepoDir(bindings.workflowRunRepoId);
    const result = diagnostics.forceRepack(repoDir);
    if (!result.ok) {
      logger.warn`forced repack failed after ${runId}: ${result.detail}`;
      return;
    }
    // Logged, not emitted as a leg, so it does not pollute any leg's
    // per-message series.
    const after = diagnostics.sampleStructuralCounters(repoDir);
    logger.info`forced repack after ${runId}: ${result.durationMs.toFixed(1)}ms; looseObjects now ${String(after.looseObjects)}, gitBytes now ${String(after.gitBytes)}`;
  }

  /**
   * Classify a child-proxied write as a measured leg by the prefixes it
   * changes. Neither the run-event nor the step-state prefix names the message,
   * so both go to the dispatch loop's current message. `null` when no leg
   * observer is wired, no message is in flight, or no prefix is a leg.
   */
  function classifyProxiedWriteLeg(
    changedPrefixes: readonly string[],
  ): { leg: DispatchSubstrateLeg; messageId: string } | null {
    if (bindings.onDispatchLegTiming === undefined) return null;
    if (currentDispatchMessageId === null) return null;
    for (const prefix of changedPrefixes) {
      if (/^runs\/[^/]+\/events\/$/.test(prefix)) {
        return { leg: "runevent", messageId: currentDispatchMessageId };
      }
      if (/^runs\/[^/]+\/steps\//.test(prefix)) {
        return { leg: "wal", messageId: currentDispatchMessageId };
      }
    }
    return null;
  }

  // Skip the clock when no observer is wired. Otherwise dispatch samples it
  // before `dequeueToProcessing` so the claim-check read is inside the
  // measured interval.
  function dispatchTimingEnabled(): boolean {
    return (
      bindings.onDispatchTiming !== undefined ||
      bindings.onDispatchLegTiming !== undefined
    );
  }
  const inboxPrimitives: InboxPrimitives = bindings.inboxPrimitives ?? {
    enqueueInbox: defaultEnqueueInbox,
    dequeueToProcessing: defaultDequeueToProcessing,
    markConsumed: defaultMarkConsumed,
    replayProcessingToInbox: defaultReplayProcessingToInbox,
    hasInboxEntries: defaultHasInboxEntries,
  };
  const supervisorPrincipal: WorkflowRunSupervisorPrincipal = {
    kind: "supervisor",
    anchorRunId: bindings.anchorRunId,
  };
  const inboxWritePrincipal: Principal =
    bindings.inboxWritePrincipal ?? supervisorPrincipal;
  const consumedRetentionMs =
    bindings.consumedRetentionMs ?? DEFAULT_CONSUMED_RETENTION_MS;
  const readyTimeoutMs = bindings.readyTimeoutMs ?? DEFAULT_READY_TIMEOUT_MS;
  const readySetTimer = bindings.setTimer ?? defaultSetTimer;
  const readyClearTimer = bindings.clearTimer ?? defaultClearTimer;
  const crashLoopMaxCount =
    bindings.crashLoopMaxCount ?? DEFAULT_CRASH_LOOP_MAX_COUNT;
  const crashLoopWindowMs =
    bindings.crashLoopWindowMs ?? DEFAULT_CRASH_LOOP_WINDOW_MS;
  const crashLoopStableResetMs =
    bindings.crashLoopStableResetMs ?? DEFAULT_CRASH_LOOP_STABLE_RESET_MS;
  const respawnBackoffInitialMs =
    bindings.respawnBackoffInitialMs ?? DEFAULT_RESPAWN_BACKOFF_INITIAL_MS;
  const dispatchRetryBackoffMs =
    bindings.dispatchRetryBackoffMs ?? DEFAULT_DISPATCH_RETRY_BACKOFF_MS;
  const dispatchWaitBackstopMs =
    bindings.dispatchWaitBackstopMs ?? TERMINAL_OR_PARK_BACKSTOP_MS;
  const respawnBackoffMaxMs =
    bindings.respawnBackoffMaxMs ?? DEFAULT_RESPAWN_BACKOFF_MAX_MS;
  const crashNow = bindings.recyclePolicyNow ?? defaultNow;
  /**
   * Resolved on every `enqueueInbox` so an idle dispatch loop resumes the
   * moment an entry lands; replaced on every wake.
   */
  let dispatchWake: { promise: Promise<void>; resolve: () => void } =
    makeDispatchWake();
  function makeDispatchWake(): {
    promise: Promise<void>;
    resolve: () => void;
  } {
    let resolver: () => void = () => undefined;
    const promise = new Promise<void>((resolve) => {
      resolver = resolve;
    });
    return { promise, resolve: resolver };
  }
  function wakeDispatch(): void {
    const prev = dispatchWake;
    dispatchWake = makeDispatchWake();
    prev.resolve();
  }
  /**
   * What a respawn reuses. `definitionHash` never changes: a different
   * definition is a new deployment with its own supervisor.
   */
  let spawnContext: SpawnContext | null = null;
  /**
   * Step ids from the first child's verified definition, kept for the
   * deployment's life: every later child reports the same approved hash.
   */
  let stepIds: readonly string[] | null = null;
  // Recorded with a standby, so a restart can lay the steps out without a
  // child.
  let verifiedDefinition: WorkflowProjectionDefinition | null = null;
  function requireStepIds(): readonly string[] {
    if (stepIds === null) {
      throw new Error(
        "workflow-host supervisor: no step ids before the first child reported its definition",
      );
    }
    return stepIds;
  }
  let recyclePolicy: RecyclePolicy | null = null;
  // Shared by every respawn path. `runRespawn` sets and clears it; callers
  // check it themselves because recycle throws on contention and crash-respawn
  // declines.
  let respawnInProgress = false;
  // A standby attempt in progress. Dispatch and signals go on until the child
  // reports it is quiet; `frozen` then holds them back for the final check,
  // and `fence` queues the child's repository writes until the child is
  // stopped, so the log the child reported quiet on is the log it leaves.
  type StandbyAttempt = {
    readonly child: Child;
    readonly abandon: AbortController;
    readonly outcome: Promise<StandbyOutcome>;
    readonly settled: Promise<void>;
    progress: PromiseWithResolvers<undefined>;
    frozen: PromiseWithResolvers<undefined> | null;
    fence: ProxiedWriteRequest[] | null;
    // Set when the host abandons the standby attempt, which leaves nobody else
    // to run a child it already stopped.
    wakeIfStopped: boolean;
    // What the child reported it is parked on, before the stop. A hub
    // re-establishment while the child stops re-registers these.
    correlations: ParkedCorrelations | null;
    // Set for a conditional attempt: refuse with `StandbyNotIdleError` unless
    // every run has been quiet for at least this many milliseconds.
    readonly minQuietMs?: number;
    // Set when a pause asks for the attempt: the stop records the standby
    // paused, so the input it finds waits for the wake.
    pause: boolean;
  };
  let standbyAttempt: StandbyAttempt | null = null;
  // What asking the child whether it is quiet needs of who asks.
  type QuietCheck = Pick<StandbyAttempt, "child" | "abandon" | "minQuietMs">;
  // An idle check in progress. The child answers only its latest quiet check,
  // so one is out at a time and a standby attempt calls it off.
  let idleCheck: {
    readonly abandon: AbortController;
    readonly minQuietMs: number;
    readonly done: Promise<void>;
  } | null = null;
  // While in standby: the correlations the stopped child was parked on, re-sent
  // on a hub re-establishment, and the timer for its earliest pending timer.
  let inStandby: {
    correlations: ParkedCorrelations;
    outcome: StandbyOutcome;
    wakeTimer: unknown;
    // What the host recorded for this standby, rewritten when it is paused.
    recorded: RecordedStandby | null;
    paused: boolean;
    // The write of the pause's mark, which a repeated pause waits for.
    pausing: Promise<void> | null;
  } | null = null;
  let waking: Promise<void> | null = null;
  let deliveringSignals = 0;
  // The cohort whose dispatch loop is delivering mail.
  let dispatching: Child | null = null;
  // The child that last became `running`, set with that transition and kept
  // through standby. An exit watcher whose child is no longer current is stale.
  let currentChild: Child | null = null;
  // An exit seen while a respawn was in flight, handled once `runRespawn`
  // clears the latch.
  let pendingChildExit: { child: Child; reason: string } | null = null;
  // Recent unexpected exits (ms, from `crashNow`), pruned to the window.
  const crashTimestamps: number[] = [];
  // Armed after a crash respawn, or a wake while the backoff is raised.
  let stableRunResetTimer: unknown = null;
  // Doubles per crash respawn up to the cap; resets when the child a crash
  // respawn or a wake started stays up.
  let respawnBackoffMs = respawnBackoffInitialMs;
  // Every armed backoff wait, so shutdown can cancel them all. A set: a
  // recycle can install a live child during one crash's backoff, and that
  // child crashing parks a second wait.
  const respawnBackoffWaits = new Set<{
    timer: unknown;
    resolve: () => void;
  }>();

  // A frame-level protocol violation on a channel. On the live cohort, kill
  // the child so the crash takes the same respawn/crash-loop path as a clean
  // death; in any other phase the owning lifecycle path tears down.
  function onChildCrash(handle: SubprocessHandle, reason: string): void {
    if (retiredChild(handle)) {
      // A replaced or stopped child's pipe can end mid-frame once it is killed.
      logger.info`workflow-process channel of a child that is no longer active ended: ${reason}`;
      return;
    }
    if (state.phase === "standby" && !respawning()) {
      logger.info`workflow-process channel ended after the child was put in standby: ${reason}`;
      return;
    }
    if (
      state.phase === "stopping" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    ) {
      // Shutdown owns every child's kill, and a killed child's pipe can end
      // mid-frame.
      logger.info`workflow-process channel ended during shutdown: ${reason}`;
      return;
    }
    if (state.phase === "running") {
      logger.error`workflow-process channel crash on live cohort; forcing child down to respawn: ${reason}`;
      state.child.handle.kill();
      return;
    }
    logger.error`workflow-process channel crash: ${reason}`;
    // Only a crash during a respawn is a self-termination the host must
    // reclaim: `running` took the kill branch above, and its exit reaches the
    // crash-loop latch; the deploy unwind owns a failed `starting`. An
    // allowlist, so a new phase defaults to no self-termination.
    const selfTerminated = respawning();
    void shutdownInternal({ reason, selfTerminated });
  }

  // Whether `handle` is a child the supervisor no longer drives: one another
  // took over from, or whose cohort was aborted. A child being started is not.
  function retiredChild(handle: SubprocessHandle): boolean {
    const current = stateChild();
    if (current === null) return false;
    if (current.handle === handle) return current.cohortAbort.signal.aborted;
    return !uninstalledChildren.has(handle);
  }

  function pruneCrashTimestamps(nowMs: number): void {
    const cutoff = nowMs - crashLoopWindowMs;
    while (true) {
      const oldest = crashTimestamps[0];
      if (oldest === undefined || oldest > cutoff) break;
      crashTimestamps.shift();
    }
  }

  function clearStableRunResetTimer(): void {
    if (stableRunResetTimer !== null) {
      readyClearTimer(stableRunResetTimer);
      stableRunResetTimer = null;
    }
  }

  // Reset the crash counter and backoff once the current cohort stays live
  // (or in standby) for `crashLoopStableResetMs`.
  function armStableRunResetTimer(): void {
    clearStableRunResetTimer();
    const child = currentChild;
    stableRunResetTimer = readySetTimer(() => {
      stableRunResetTimer = null;
      if (
        child === currentChild &&
        (state.phase === "running" || state.phase === "standby")
      ) {
        crashTimestamps.length = 0;
        respawnBackoffMs = respawnBackoffInitialMs;
      }
    }, crashLoopStableResetMs);
  }

  // Cancellable so shutdown unblocks the parked respawn instead of letting it
  // sleep out the backoff against a torn-down supervisor.
  function waitRespawnBackoff(ms: number): Promise<void> {
    return new Promise<void>((resolve) => {
      const entry: { timer: unknown; resolve: () => void } = {
        timer: null,
        resolve,
      };
      entry.timer = readySetTimer(() => {
        respawnBackoffWaits.delete(entry);
        resolve();
      }, ms);
      respawnBackoffWaits.add(entry);
    });
  }

  function cancelRespawnBackoffWaits(): void {
    for (const entry of respawnBackoffWaits) {
      readyClearTimer(entry.timer);
      entry.resolve();
    }
    respawnBackoffWaits.clear();
  }

  // Called with no await after the swap to `running`. Only a crash respawn and
  // a wake arm the stable-run timer, after they swap a child in.
  function armChildForRunning(child: Child): void {
    currentChild = child;
    void child.handle.exited
      .then(() => {
        onChildExited(child, "workflow-process child exited");
      })
      .catch(() => {
        onChildExited(
          child,
          "workflow-process child exited (exit promise rejected)",
        );
      });
  }

  function onChildExited(child: Child, reason: string): void {
    if (child !== currentChild) return;
    child.exited = true;
    if (standbyAttempt?.child === child) noteStandbyProgress();
    pendingChildExit = { child, reason };
    maybeHandleChildExit();
  }

  // Declines while a respawn is in flight; `runRespawn`'s `finally` calls this
  // again so the exit is not lost. Outside `running`, shutdown or recycle owns
  // the teardown.
  function maybeHandleChildExit(): void {
    if (respawnInProgress) return;
    const pending = pendingChildExit;
    if (pending === null) return;
    if (pending.child !== currentChild) {
      pendingChildExit = null;
      return;
    }
    if (state.phase !== "running") return;
    pendingChildExit = null;
    void handleUnexpectedChildExit(pending.child, pending.reason).catch(
      (cause) => {
        // `runRespawn` already tore down to a terminal state before rethrowing.
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`crash-respawn handling failed; deployment torn down: ${message}`;
      },
    );
  }

  // The RunFailed tombstone of a deployment that stopped itself.
  async function commitDeploymentRunFailed(
    atMs: number,
    message: string,
  ): Promise<void> {
    // Not `anchorRunId`: that is the repo slug the principal's authz keys on,
    // which can carry a domain suffix. The tombstone belongs on the top-level
    // run the dispatch loop writes under, or no reader finds it.
    const runId = deriveWorkflowRunId(bindings.deploymentMailAddress);
    // The supervisor writes this end itself, so it releases the run's
    // registers as the child does before a write that ends a run.
    releaseSuspensions({ runId });
    await commitRunFailed({
      substrate: bindings.repoStore,
      repoId: bindings.workflowRunRepoId,
      ref: bindings.workflowRunRef,
      anchorRunId: bindings.anchorRunId,
      runId,
      at: new Date(atMs).toISOString(),
      message,
    });
  }

  // Reached through `handle.exited`, the only universal death signal: a clean
  // process death ends the channel readers without a crash callback.
  // Policy: `packages/workflow-host/README.md` "Respawn policy".
  async function handleUnexpectedChildExit(
    child: Child,
    reason: string,
  ): Promise<void> {
    if (state.phase !== "running" || spawnContext === null) {
      // Raced a shutdown or recycle, which owns teardown.
      return;
    }
    // During the backoff below the phase is still `running` with this dead
    // child current, which the timer would read as stable.
    clearStableRunResetTimer();
    const nowMs = crashNow();
    crashTimestamps.push(nowMs);
    pruneCrashTimestamps(nowMs);
    if (crashTimestamps.length >= crashLoopMaxCount) {
      const crashCount = crashTimestamps.length;
      logger.error`workflow-process crash-looped: ${String(crashCount)} unexpected exits within ${String(crashLoopWindowMs)}ms; stopping the deployment (${reason})`;
      // The tombstone is the only durable signal of the crash-loop. Shutdown
      // commits it after quiescing the drain accumulators, so no escalation
      // races it, and before reporting the self-termination, so the host
      // finds it in the history.
      await shutdownInternal({
        reason: `crash-loop: ${reason}`,
        terminalPhase: "crash-looping",
        selfTerminated: true,
        terminalCommit: () =>
          commitDeploymentRunFailed(
            nowMs,
            `workflow-process crash-looped: ${String(crashCount)} unexpected exits within ${String(crashLoopWindowMs)}ms`,
          ),
      });
      return;
    }
    const thisBackoffMs = respawnBackoffMs;
    logger.warn`workflow-process exited unexpectedly; respawning after ${String(thisBackoffMs)}ms backoff (${reason})`;
    await waitRespawnBackoff(thisBackoffMs);
    // A recycle or shutdown may have run during the backoff. No await
    // separates this re-check from `runRespawn`'s synchronous
    // `respawnInProgress` set, so nothing can interleave.
    if (
      currentChild !== child ||
      state.phase !== "running" ||
      spawnContext === null
    ) {
      // The backoff log promised a respawn; say why none came.
      logger.info`respawn backoff elapsed but the crashed cohort is no longer the running one; skipping respawn (phase=${state.phase}, crashed pid ${String(child.handle.pid)}, current pid ${String(currentChild?.handle.pid)}): ${reason}`;
      return;
    }
    const priorRunning = state;
    const priorContext = spawnContext;
    // Only now, so a bail above does not inflate the next wait.
    respawnBackoffMs = Math.min(respawnBackoffMs * 2, respawnBackoffMaxMs);
    await runRespawn({
      origin: "crash",
      reason,
      prior: priorRunning,
      priorContext,
      // The child is already dead, so there's nothing to drain.
      drain: async () => undefined,
    });
    armStableRunResetTimer();
  }

  // Each arrival is committed to the run's INBOX and announced with
  // `mailbox.notify`, so a step agent's `mail_wait` sees it mid-turn,
  // independent of the claim-check dispatch. The supervisor is the only
  // mailbox writer; the store is its lazily built in-memory mirror.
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

  // Resolves once the mail is durably accepted and rejects otherwise. The host
  // acks on resolve and withholds on reject, so the hub redelivers.
  async function onMailMessage(delivery: InboundDelivery): Promise<void> {
    if (
      state.phase === "idle" ||
      state.phase === "stopping" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    ) {
      // Reject rather than drop so the hub redelivers to the next child; a
      // torn-down address exhausts the hub's bounded retries instead.
      throw new Error(
        `inbound mail not accepted: supervisor phase is "${state.phase}"`,
      );
    }
    let waiting: boolean;
    try {
      waiting = await enqueueInboundMail(delivery);
    } catch (cause) {
      // Both withhold; the split only gives a stale refusal its own log line.
      if (cause instanceof StaleInboxEnqueueError) {
        logger.error`inbound mail refused as stale, withholding ack (hub will redeliver): ${cause.message}`;
      } else {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`enqueueInbox failed, withholding ack (hub will redeliver): ${message}`;
      }
      throw cause;
    }
    // The mail is durable in the inbox; the respawned child dispatches it. A
    // redelivery of mail a run already took leaves nothing to wake for.
    if (waiting && state.phase === "standby") {
      void wakeFromStandby("mail").catch((cause: unknown) => {
        logger.error`waking a child in standby for mail failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    }
  }

  // Resolves whether the mail waits in the inbox for dispatch.
  async function enqueueInboundMail(
    delivery: InboundDelivery,
  ): Promise<boolean> {
    const messageId = await deriveMessageId(delivery.rawMessage);
    const receivedAt = Date.now();
    // The envelope carries the raw bytes because the child has no other
    // durable store to read its step input from; `markConsumed` drops them.
    const rawMessageBase64 = base64Encode(delivery.rawMessage);
    // Enqueue runs outside the dispatch timing window, so it gets its own
    // leg keyed by the same messageId.
    legMarkStart(messageId, "enqueue");
    const outcome = await inboxPrimitives
      .enqueueInbox(
        bindings.repoStore,
        inboxWritePrincipal,
        bindings.workflowRunRepoId,
        {
          address: bindings.deploymentMailAddress,
          messageId,
          authenticatedSender: delivery.authenticatedSender,
          receivedAt,
          rawMessage: rawMessageBase64,
        },
      )
      .catch(async (cause: unknown) => {
        // The entry landed though its ref could not be synced. Its
        // redelivery finds it and acks without these steps, so they run
        // now, as for a fresh entry.
        if (cause instanceof WriteNotDurableError) {
          await commitInboundToMailbox(
            await deriveDeliveryKey(delivery.authenticatedSender, messageId),
            messageId,
            delivery.rawMessage,
          );
          wakeDispatch();
        }
        throw cause;
      });
    legMarkEnd(messageId, "enqueue");
    // Both outcomes mean the bytes are durably accounted for, so both ack.
    if (outcome.outcome === "enqueued") {
      // Before waking dispatch, so `mail_wait` sees it committed. Never
      // withholds the ack: the enqueue already made the delivery durable.
      await commitInboundToMailbox(
        claimCheckIdentity(outcome.envelope),
        messageId,
        delivery.rawMessage,
      );
      wakeDispatch();
      return true;
    }
    logger.info`inbound mail ${messageId} already durably present (${outcome.reason}); acknowledging without enqueuing it again`;
    const inInbox =
      outcome.reason === "duplicate" || outcome.reason === "already_inbox";
    // The earlier delivery can have landed the entry and then failed before
    // it woke dispatch.
    if (inInbox) wakeDispatch();
    return inInbox;
  }

  /** Handle the child's upstream control frames after `ready`. */
  async function pumpUpstreamControl(
    iter: AsyncGenerator<ControlPayload, void, void>,
    child: Child,
  ): Promise<void> {
    for await (const payload of iter) {
      if (payload.type === "input.taken") {
        const input = child.inputCommits.get(payload.data.requestId);
        child.inputCommits.delete(payload.data.requestId);
        // A declined delivery leaves the run waiting on that input.
        if (input !== undefined && input !== null && !payload.data.committed)
          releaseTakenInput(input);
        const answered = mailLedger.answered(
          payload.data.requestId,
          payload.data.committed,
        );
        if (answered?.kind === "dispatch") {
          answered.answer?.(payload.data.committed);
        } else if (answered?.kind === "declined") {
          logger.info`the workflow child declined mail ${answered.mail.messageId} for run ${answered.mail.runId} after its dispatch failed`;
          askParkedAfterDecline(answered.mail);
          wakeDispatch();
        }
        noteStandbyProgress();
        continue;
      }
      if (payload.type === "cancel.prepared") {
        child.pendingCancellations.get(payload.data.requestId)?.(
          payload.data.error,
        );
        continue;
      }
      if (payload.type === "recycle.request") {
        if (!isCurrentChild(child)) {
          // It would recycle the child that took over, or one already going.
          logger.warn`recycle.request from a child that is no longer active dropped: ${payload.data.reason}`;
          continue;
        }
        logger.info`workflow-process self-initiated recycle.request: ${payload.data.reason}`;
        // The pump reads nothing more from this child. The recycle kills it,
        // and the respawn's replay settles the runs whose later frames,
        // terminal events included, go unread.
        void recycle({
          reason: `self-initiated: ${payload.data.reason}`,
          origin: "self",
        }).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`self-initiated recycle failed: ${message}`;
        });
        return;
      }
      if (payload.type === "substrate.write.request") {
        child.writes += 1;
        if (standbyAttempt?.child === child && standbyAttempt.fence !== null) {
          standbyAttempt.fence.push({ kind: "prefix", data: payload.data });
          continue;
        }
        // Not awaited: the write waits on a `substrate.merge.response` this
        // loop must still drain, or it deadlocks.
        ownDetachedWrite(
          handleSubstrateWriteRequest(child, {
            kind: "prefix",
            data: payload.data,
          }).catch((cause) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`substrate.write.request handler crashed: ${message}`;
          }),
        );
        continue;
      }
      if (payload.type === "substrate.write-delta.request") {
        child.writes += 1;
        if (standbyAttempt?.child === child && standbyAttempt.fence !== null) {
          standbyAttempt.fence.push({ kind: "delta", data: payload.data });
          continue;
        }
        // Not awaited: the delta response must still drain.
        ownDetachedWrite(
          handleSubstrateWriteRequest(child, {
            kind: "delta",
            data: payload.data,
          }).catch((cause) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`substrate.write-delta.request handler crashed: ${message}`;
          }),
        );
        continue;
      }
      if (
        payload.type === "substrate.merge.response" ||
        payload.type === "substrate.delta.response"
      ) {
        resolveChildWriteResponse(child, payload);
        continue;
      }
      if (payload.type === "outbound.message") {
        // The supervisor owns mail and does the signed send. Not awaited, so
        // the pump keeps draining; the handler sends `outbound.result`.
        void handleOutboundMessage(child, payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`outbound.message handler crashed: ${message}`;
        });
        continue;
      }
      if (payload.type === "mail.compose.request") {
        // Run code asked for a signed message to post to the hub itself. Not
        // awaited; the handler sends `mail.compose.response`.
        void handleMailCompose(child, payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`mail.compose.request handler crashed: ${message}`;
        });
        continue;
      }
      if (payload.type === "mailbox.mutate.request") {
        // The supervisor is the only mailbox writer. Not awaited, so the pump
        // keeps draining; the handler sends `mailbox.mutate.response`.
        ownDetachedWrite(
          handleMailboxMutation(child, payload.data).catch((cause) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`mailbox.mutate.request handler crashed: ${message}`;
          }),
        );
        continue;
      }
      if (payload.type === "mailbox.call.request") {
        // Not awaited; the handler sends `mailbox.call.response`.
        const handled = handleMailboxCall(child, payload.data).catch(
          (cause) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`mailbox.call.request handler crashed: ${message}`;
          },
        );
        // An append writes the mailbox, so it is owned like a mutation.
        if (payload.data.op === "append") ownDetachedWrite(handled);
        continue;
      }
      if (payload.type === "terminal.event") {
        // This pump's own cohort's broadcaster, never `state`'s: old and new
        // cohorts share the stable runId, so a stale frame from a killed
        // child would settle the new cohort's wait and consume mail for a
        // run still in flight.
        const event = terminalEventFromPayload(payload.data);
        child.broadcaster.notify(payload.data.runId, event);
        terminalRunIds.add(payload.data.runId);
        consumeOwnedMessages(payload.data.runId);
        child.runs.delete(payload.data.runId);
        takenInputs.delete(payload.data.runId);
        continue;
      }
      if (
        (payload.type === "park.release" || payload.type === "park.notify") &&
        cohortReplaced(child)
      ) {
        // The replacement speaks for these runs' waits now: it registers what
        // is still parked and releases what it retires. A late release would
        // stop the resends for a wait that is still open, since its write
        // cannot land without the child that sent it. A late park would
        // register a wait the replacement has retired.
        continue;
      }
      if (payload.type === "park.release") {
        // Handled before the pump takes the next payload, so the write the
        // child sent after this release cannot commit first.
        releaseSuspensions({
          runId: payload.data.runId,
          ...(payload.data.correlationId !== undefined
            ? { correlationId: payload.data.correlationId }
            : {}),
        });
        continue;
      }
      if (payload.type === "park.notify") {
        if (payload.data.parkKind === "input") {
          // Input parks are the supervisor's, not the hub's. Cached so
          // dispatch can deliver later mail without a substrate round-trip.
          trackRun(child, payload.data.runId).inputCorrelationId =
            payload.data.correlationId;
          // A drain arms no accumulator for a run that holds an input channel.
          const accumulator = drainAccumulators.get(payload.data.runId);
          if (accumulator !== undefined) {
            accumulator.stop();
            drainAccumulators.delete(payload.data.runId);
          }
        } else if (payload.data.parkKind === "approval") {
          registerSuspension({
            runId: payload.data.runId,
            correlationId: payload.data.correlationId,
            parkKind: "approval",
            ...(payload.data.snapshot !== undefined
              ? { snapshot: payload.data.snapshot }
              : {}),
          });
        } else {
          // A `signal-relay` park never rides `park.notify`; drop rather than
          // register it as an approval.
          logger.error`park.notify for run ${payload.data.runId} carried parkKind=${payload.data.parkKind}, which is not a hub-registered kind; dropping`;
        }
        // A park of any kind releases a dispatch waiting on the run. The count
        // goes up before the waiter resolves, so the dispatch sees the park
        // whether the waiter wakes it or its own check after registering the
        // waiter finds it.
        child.parkGenerations.set(
          payload.data.runId,
          (child.parkGenerations.get(payload.data.runId) ?? 0) + 1,
        );
        resolveParkNotifyWaiter(child, payload.data.runId);
        consumeOwnedMessages(payload.data.runId);
        continue;
      }
      if (payload.type === "quiet.response") {
        // A response for a query the standby attempt already gave up on is
        // dropped.
        const settle = child.pendingQuietQueries.get(payload.data.requestId);
        child.pendingQuietQueries.delete(payload.data.requestId);
        settle?.({ ...payload.data, writes: child.writes });
        continue;
      }
      if (payload.type === "parked-correlations.response") {
        resolveParkedResponse(child, payload.data);
        continue;
      }
      if (payload.type === "resumed.runs") {
        // Runs the child found after a reconnect or recycle, which this
        // supervisor did not fire.
        for (const runId of payload.data.runIds) trackRun(child, runId);
        continue;
      }
      logger.warn`workflow-process upstream control payload ignored: type=${payload.type}`;
    }
  }

  let cancellationSeq = 0;
  const cancellationCommits = new Set<Promise<CancelCommitInfo>>();
  // Drain deadlines' cancellations, which outlive the accumulator a standby
  // stop or a recycle drops.
  const drainCancellations = new Set<Promise<void>>();
  // The input of each run that mail was last delivered to. History the child
  // read before it committed that input still shows the run waiting on it, so
  // a re-registration must not register it again.
  const takenInputs = new Map<string, string>();
  // A spawn's replay of `processing/` still running: mail it moves to the
  // inbox after a standby attempt stopped the child would reach no child.
  let processingReplayPending = false;
  let inputSeq = 0;
  // Every mail held in processing/, or whose dispatch failed. A standby
  // attempt is refused while any of it is neither committed by the child nor
  // back in the inbox: the stop reads only the inbox, so nothing would wake
  // the child for it. A pause keeps it; its wake's respawn requeues it.
  const mailLedger = createMailLedger();
  let settleWriteFailures = 0;
  // A failed replay can leave mail in processing/ until the next respawn. A
  // standby stop would end those respawns, so standby is refused until then;
  // a pause is allowed since its wake is such a respawn.
  let replayLeftMail = false;
  // The cohort whose dispatch is waiting on its run or on a standby attempt,
  // neither of which a standby attempt has to wait out.
  let dispatchWaiting: Child | null = null;
  // Retries of a failed consume, which a run that has ended would not
  // trigger again.
  const ownedConsumeRetries = new Set<unknown>();
  // The boot replay, and whether it went through. It read history from
  // before any respawn, so a respawn waits for it.
  let bootReplay: Promise<boolean> | null = null;
  // Repository writes started off the control pump. Each promise settles
  // without rejecting; its handler logs any failure.
  const detachedWrites = new Set<Promise<unknown>>();
  // Set once shutdown has waited for the last of them. A write started after
  // that would land after the host may have removed the run's repository.
  let detachedWritesClosed = false;
  // A respawn's replay of `processing/`, which shutdown waits for.
  const respawnReplays = new Set<Promise<void>>();

  function ownDetachedWrite(write: Promise<unknown>): void {
    detachedWrites.add(write);
    void write.then(() => {
      detachedWrites.delete(write);
      noteStandbyProgress();
    });
  }

  // Folds of ended runs. A fold commits under the repository lock, so one that
  // arrives while a dispatch is in flight waits for it rather than delay the
  // dispatch's own writes. A standby attempt runs them in its final check so
  // its recorded tip holds them. One queued after the writes close is left to
  // the boot sweep.
  const queuedFolds: Parameters<typeof compactRunEvents>[0][] = [];

  function foldEndedRun(fold: Parameters<typeof compactRunEvents>[0]): void {
    queuedFolds.push(fold);
    if (dispatching === null) startQueuedFolds();
  }

  function startQueuedFolds(): void {
    if (detachedWritesClosed) return;
    for (const fold of queuedFolds.splice(0)) {
      ownDetachedWrite(
        compactRunEvents(fold).catch((cause: unknown) => {
          logger.warn`compaction of run ${fold.runId} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        }),
      );
    }
  }

  // No message is in dispatch, or the dispatch waits on its run.
  function dispatchIdle(): boolean {
    return dispatching === null || dispatchWaiting === dispatching;
  }

  // Every dispatch loop still running. A recycle drops the retired loop from
  // `state` before that loop has ended.
  const dispatchLoops = new Set<Promise<void>>();

  function ownDispatchLoop(loop: Promise<void>): void {
    dispatchLoops.add(loop);
    const release = () => {
      dispatchLoops.delete(loop);
    };
    void loop.then(release, release);
  }

  /** Settle everything waiting on `child`, whose dying channel will never answer. */
  function settleChildAwaiters(reason: string, child: Child): void {
    const aborted = `cohort aborted: ${reason}`;
    for (const resolve of child.pendingCancellations.values()) resolve(aborted);
    child.pendingCancellations.clear();
    // A replaced child commits nothing more, and the next one reports a run
    // input it did not commit as one the run still waits on.
    for (const input of child.inputCommits.values())
      if (input !== null) releaseTakenInput(input);
    child.inputCommits.clear();
    for (const entry of child.pendingMerges.values())
      entry.resolve({ ok: false, reason: aborted });
    child.pendingMerges.clear();
    for (const entry of child.pendingParkedQueries.values()) entry.settle(null);
    child.pendingParkedQueries.clear();
    for (const settle of child.pendingQuietQueries.values()) settle(null);
    child.pendingQuietQueries.clear();
    for (const resolve of child.parkNotifyWaiters.values()) resolve();
    child.parkNotifyWaiters.clear();
    noteStandbyProgress();
  }

  function resolveChildWriteResponse(
    child: Child,
    payload: Extract<
      ControlPayload,
      { type: "substrate.merge.response" | "substrate.delta.response" }
    >,
  ): void {
    const { data } = payload;
    const entry = child.pendingMerges.get(data.requestId);
    if (entry === undefined) {
      logger.warn`${payload.type} landed with no pending entry; requestId=${data.requestId} dropped`;
      return;
    }
    child.pendingMerges.delete(data.requestId);
    if (!data.result.ok) {
      entry.resolve({ ok: false, reason: data.result.reason });
      return;
    }
    const wireFiles =
      "files" in data.result ? data.result.files : data.result.puts;
    const deletes = "deletes" in data.result ? data.result.deletes : [];
    const files: Record<string, string | Uint8Array> = {};
    try {
      for (const file of wireFiles) {
        files[file.path] = base64ToBytes(file.contentBase64);
      }
    } catch (cause) {
      // Runs inside the pump's loop, so a throw would stop the pump. Fail the
      // round-trip instead.
      const reason = cause instanceof Error ? cause.message : String(cause);
      entry.resolve({
        ok: false,
        reason: `supervisor ${payload.type}: decode failed: ${reason}`,
      });
      return;
    }
    entry.resolve({ ok: true, files, deletes });
  }

  // Stamp the deployment identity onto a child's park and hand it to the
  // host's sink. A throwing sink is logged, not rethrown, so it cannot stop
  // the pump or abort a re-emit partway through.
  function registerSuspension(park: {
    runId: string;
    correlationId: string;
    parkKind: "approval";
    snapshot?: ApprovalSnapshot;
  }): void {
    if (bindings.onSuspensionRegister === undefined) {
      logger.warn`suspension register for runId=${park.runId} but no onSuspensionRegister sink is wired; correlation ${park.correlationId} not registered`;
      return;
    }
    try {
      bindings.onSuspensionRegister({
        runId: park.runId,
        correlationId: park.correlationId,
        kind: park.parkKind,
        anchorRunId: bindings.anchorRunId,
        agentAddress: bindings.deploymentMailAddress,
        ...(park.snapshot !== undefined
          ? { approvalSnapshot: park.snapshot }
          : {}),
      });
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`onSuspensionRegister sink threw for runId=${park.runId} correlationId=${park.correlationId}: ${message}`;
    }
  }

  function releaseSuspensions(
    release: Omit<SuspensionRelease, "agentAddress">,
  ): void {
    try {
      bindings.onSuspensionRelease?.({
        ...release,
        agentAddress: bindings.deploymentMailAddress,
      });
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`onSuspensionRelease sink threw for runId=${release.runId}: ${message}`;
    }
  }

  let parkedQuerySeq = 0;
  let quietQuerySeq = 0;

  function resolveParkedResponse(
    child: Child,
    data: Extract<
      ControlPayload,
      { type: "parked-correlations.response" }
    >["data"],
  ): void {
    const entry = child.pendingParkedQueries.get(data.requestId);
    if (entry === undefined) {
      logger.warn`parked-correlations.response landed with no pending entry; requestId=${data.requestId} dropped`;
      return;
    }
    child.pendingParkedQueries.delete(data.requestId);
    entry.onParked?.(data.parked);
    entry.settle(data.parked);
  }

  async function reEmitParkedCorrelations(): Promise<void> {
    // A child in standby, or one being stopped for it, cannot be asked;
    // re-send what it was parked on.
    if (state.phase === "standby") {
      const parked = inStandby?.correlations ?? standbyAttempt?.correlations;
      if (parked !== null && parked !== undefined)
        registerParkedCorrelations(parked);
      return;
    }
    // Unlike `deliverSignal`, skip rather than throw: the next spawn's
    // re-emit covers it.
    if (state.phase !== "running" && state.phase !== "starting") {
      logger.info`reEmitParkedCorrelations: child not addressable (phase=${state.phase}); skipping`;
      return;
    }
    // Registered from the pump as the answer lands, before it reads the
    // child's next payload: a `park.release` the child sent after its answer
    // then finds these registers to cancel. A failed query is re-driven by
    // the next re-establishment.
    await queryParkedCorrelations(state.child, registerParkedCorrelations);
  }

  // `unreachable` when the send fails or the cohort is torn down first.
  async function queryParkedCorrelations(
    child: Child,
    onParked?: (parked: ParkedCorrelations) => void,
  ): Promise<ParkedCorrelations | "timeout" | "unreachable"> {
    const requestId = `pc-${String((parkedQuerySeq += 1))}`;
    const responded = new Promise<ParkedCorrelations | null>((resolve) => {
      child.pendingParkedQueries.set(requestId, { settle: resolve, onParked });
    });
    // A wedged-but-alive child never tears its cohort down, so the abort
    // settle would never fire.
    let timeoutHandle: unknown;
    const watchdog = new Promise<"timeout">((resolve) => {
      timeoutHandle = readySetTimer(() => {
        if (child.pendingParkedQueries.delete(requestId)) {
          logger.warn`reEmitParkedCorrelations: requestId=${requestId} did not respond within ${String(parkedQueryWatchdogMs)}ms; re-registration retries on the next re-establishment`;
        }
        resolve("timeout");
      }, parkedQueryWatchdogMs);
    });
    let outcome: ParkedCorrelations | null | "timeout";
    try {
      // A wedged child can block the send too, so the watchdog bounds it.
      outcome = await Promise.race([
        child.controlSender
          .send({
            type: "parked-correlations.request",
            data: { requestId },
          })
          .then(() => responded),
        watchdog,
      ]);
    } catch (cause) {
      child.pendingParkedQueries.delete(requestId);
      readyClearTimer(timeoutHandle);
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`reEmitParkedCorrelations query failed: ${message}; re-registration retries on the next re-establishment`;
      return "unreachable";
    }
    readyClearTimer(timeoutHandle);
    return outcome ?? "unreachable";
  }

  function registerParkedCorrelations(outcome: ParkedCorrelations): void {
    for (const entry of outcome) {
      if (entry.parkKind === "input") {
        // A supervisor in standby has no cohort to route input to; the
        // respawned child's own re-emit registers the channel.
        if (state.phase === "standby") continue;
        const child = stateChild();
        if (child === null) continue;
        if (takenInputs.get(entry.runId) === entry.correlationId) continue;
        trackRun(child, entry.runId).inputCorrelationId = entry.correlationId;
        inputChannelWaiters.get(entry.runId)?.();
      } else {
        registerSuspension({ ...entry, parkKind: "approval" });
      }
    }
  }

  // Mail waiting for a live run to show its input channel, by run. A
  // re-registration can show it: a run parked before its child started sends no
  // park notice.
  const inputChannelWaiters = new Map<string, () => void>();

  function resolveParkNotifyWaiter(child: Child, runId: string): void {
    const resolve = child.parkNotifyWaiters.get(runId);
    if (resolve === undefined) return;
    child.parkNotifyWaiters.delete(runId);
    resolve();
  }

  /**
   * Send the child's outbound mail through the host transport, which signs
   * as the agent; the child never holds the signing key. A failure goes back
   * as `{ ok: false, reason }` so the mail tool fails loudly.
   *
   * The transport may hold keys for other deployments on this host, so any
   * sender but this deployment's address is refused before it signs.
   */
  async function handleOutboundMessage(
    child: Child,
    data: Extract<ControlPayload, { type: "outbound.message" }>["data"],
  ): Promise<void> {
    if (!isCurrentChild(child)) {
      // The mail must not go out for a child that is gone or going.
      logger.warn`outbound.message from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    const { controlSender } = child;
    try {
      if (data.senderAddress !== bindings.deploymentMailAddress) {
        logger.warn`outbound.message requestId=${data.requestId} named sender ${data.senderAddress}; refused, the child sends only as ${bindings.deploymentMailAddress}`;
        throw new Error(
          `the child sends mail only as ${bindings.deploymentMailAddress}, not ${data.senderAddress}`,
        );
      }
      const message = outboundMessageFromPayload(data.message);
      const receipt = await bindings.mailBus.sendOutbound(
        data.senderAddress,
        message,
      );
      await controlSender.send({
        type: "outbound.result",
        data: {
          requestId: data.requestId,
          result: {
            ok: true,
            messageId: receipt.messageId,
            status: receipt.status,
          },
        },
      });
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "outbound.result",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    }
  }

  /**
   * Sign a conversation message for the child without sending it, as the
   * deployment's address and with the hub's attachment checks. A message too
   * big for a REST mail request is refused here, not by the hub after signing.
   */
  async function handleMailCompose(
    child: Child,
    data: Extract<ControlPayload, { type: "mail.compose.request" }>["data"],
  ): Promise<void> {
    if (!isCurrentChild(child)) {
      logger.warn`mail.compose.request from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    const { controlSender } = child;
    if (child.composing) {
      await controlSender.send({
        type: "mail.compose.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: false,
            reason: "another mail compose is in flight for this child",
          },
        },
      });
      return;
    }
    child.composing = true;
    try {
      const attachments = validateAttachments(
        (data.message.attachments ?? []).map((a) => ({
          mimeType: a.contentType,
          data: a.dataBase64,
          ...(a.name !== undefined ? { name: a.name } : {}),
        })),
      );
      if (!attachments.ok) {
        await controlSender.send({
          type: "mail.compose.response",
          data: {
            requestId: data.requestId,
            result: {
              ok: false,
              reason: attachments.error.message,
              attachmentError: attachments.error,
            },
          },
        });
        return;
      }
      const message: OutboundMessage = {
        to: data.message.to,
        type: "conversation.message",
        content: data.message.content,
      };
      if (attachments.attachments.length > 0) {
        message.attachments = attachments.attachments;
      }
      const composed = await bindings.mailBus.composeSigned(
        bindings.deploymentMailAddress,
        message,
      );
      const rawMessageBase64 = bytesToBase64(composed.rawBytes);
      if (rawMessageBase64.length > MAX_COMPOSED_MAIL_BASE64_LENGTH) {
        await controlSender.send({
          type: "mail.compose.response",
          data: {
            requestId: data.requestId,
            result: {
              ok: false,
              reason: `the composed message is ${String(rawMessageBase64.length)} characters of base64, over the ${String(MAX_COMPOSED_MAIL_BASE64_LENGTH)}-character limit of a mail request`,
            },
          },
        });
        return;
      }
      await controlSender.send({
        type: "mail.compose.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: true,
            messageId: composed.messageId,
            rawMessageBase64,
          },
        },
      });
    } catch (cause) {
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "mail.compose.response",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    } finally {
      child.composing = false;
    }
  }

  /**
   * Apply a child's flag write or expunge to the mailbox the supervisor alone
   * writes. Flushed before the reply so the child's next read sees it.
   */
  async function handleMailboxMutation(
    child: Child,
    data: Extract<ControlPayload, { type: "mailbox.mutate.request" }>["data"],
  ): Promise<void> {
    if (!isCurrentChild(child)) {
      // The mutation must not land for a child that is gone or going.
      logger.warn`mailbox.mutate.request from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    const { controlSender } = child;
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
        if (!isCurrentChild(child)) return null;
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
  async function handleMailboxCall(
    child: Child,
    data: MailboxCallRequest,
  ): Promise<void> {
    if (!isCurrentChild(child)) {
      logger.warn`mailbox.call.request from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    const { controlSender } = child;
    const refusal = refuseMailboxCall(data);
    if (refusal !== undefined) {
      await controlSender.send({
        type: "mailbox.call.response",
        data: mailboxCallFailure(data, refusal.reason, refusal.condition),
      });
      return;
    }
    try {
      const answer = await answerMailboxCall(child, data);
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
    child: Child,
    data: MailboxCallRequest,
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
          if (!isCurrentChild(child)) return null;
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

  type ProxiedWriteRequest =
    | {
        kind: "prefix";
        data: Extract<
          ControlPayload,
          { type: "substrate.write.request" }
        >["data"];
      }
    | {
        kind: "delta";
        data: Extract<
          ControlPayload,
          { type: "substrate.write-delta.request" }
        >["data"];
      };

  // Only the child that asked for the write can answer, and a send to a dead
  // child's pipe succeeds with no answer coming. The wait holds the repo lock,
  // so it also ends when the child exits.
  async function childRoundTrip(
    child: Child,
    requestId: string,
    frame: ControlPayload,
  ): Promise<ChildWriteContent> {
    const childGone = `supervisor ${frame.type}: the workflow child that asked for this write is gone`;
    if (!isCurrentChild(child)) throw new Error(childGone);
    const answered = new Promise<
      ({ ok: true } & ChildWriteContent) | { ok: false; reason: string }
    >((resolve) => {
      child.pendingMerges.set(requestId, { resolve });
      void child.controlSender.send(frame).catch((cause) => {
        const reason = cause instanceof Error ? cause.message : String(cause);
        resolve({
          ok: false,
          reason: `supervisor ${frame.type} send failed: ${reason}`,
        });
      });
    });
    let result: Awaited<typeof answered> | undefined;
    try {
      result = await raceAbort(child.exitSignal, answered);
    } finally {
      child.pendingMerges.delete(requestId);
    }
    if (result === undefined) throw new Error(childGone);
    if (!result.ok) {
      throw new Error(
        `supervisor ${frame.type}: child failed: ${result.reason}`,
      );
    }
    return { files: result.files, deletes: result.deletes };
  }

  async function handleSubstrateWriteRequest(
    child: Child,
    request: ProxiedWriteRequest,
  ): Promise<void> {
    const { data } = request;
    const frameType =
      request.kind === "prefix"
        ? "substrate.write.request"
        : "substrate.write-delta.request";
    if (!isCurrentChild(child)) {
      // The write must not land for a child that is gone or going.
      logger.warn`${frameType} from a child that is no longer active; requestId=${data.requestId} dropped (child waiter will fail on pipe close)`;
      return;
    }
    const controlSender = child.controlSender;
    const validatedRepoId = RepoId(data.repoId);
    if (validatedRepoId instanceof type.errors) {
      onChildCrash(
        child.handle,
        `${frameType} repoId failed validation: ${validatedRepoId.summary}`,
      );
      return;
    }
    if (validatedRepoId.kind !== "workflow-run") {
      await controlSender.send({
        type: "substrate.write.response",
        data: {
          requestId: data.requestId,
          result: {
            ok: false,
            reason: `supervisor ${frameType}: repoId.kind must be "workflow-run", got ${JSON.stringify(validatedRepoId.kind)}`,
          },
        },
      });
      return;
    }
    // The workflow-run kind handler authorizes `runs/<runId>/` writes, and
    // pins a `self` CancelRequested, to the `workflow-process` principal.
    const writePrincipal: WorkflowRunWorkflowProcessPrincipal = {
      kind: "workflow-process",
      anchorRunId: bindings.anchorRunId,
    };
    const legClassification = classifyProxiedWriteLeg(
      request.kind === "prefix"
        ? [request.data.preservePrefix]
        : (request.data.changedPathPrefixes ?? []),
    );
    if (legClassification !== null) {
      legMarkStart(legClassification.messageId, legClassification.leg);
    }
    // Fold each run the commit ended into one events.jsonl. A failed fold
    // leaves the per-event form, which readers handle, and the boot sweep
    // seals a run whose fold was cut off. The fold adds no terminal event, so
    // it does not seal again.
    const sealTerminalRuns = (runs: readonly { runId: string }[]): void => {
      for (const { runId } of runs) {
        foldEndedRun({
          substrate: bindings.repoStore,
          repoId: validatedRepoId,
          ref: data.ref,
          anchorRunId: bindings.anchorRunId,
          runId,
        });
      }
    };
    try {
      const { commitSha, newlyTerminalRuns } =
        request.kind === "prefix"
          ? await bindings.repoStore.writeTreePreservingPrefix(
              writePrincipal,
              validatedRepoId,
              request.data.ref,
              {
                preservePrefix: request.data.preservePrefix,
                message: request.data.message,
                merge: async (existing) => {
                  const wireExisting: {
                    path: string;
                    contentBase64: string;
                  }[] = [];
                  for (const [path, bytes] of existing) {
                    wireExisting.push({
                      path,
                      contentBase64: bytesToBase64(bytes),
                    });
                  }
                  const { files } = await childRoundTrip(
                    child,
                    data.requestId,
                    {
                      type: "substrate.merge.request",
                      data: {
                        requestId: data.requestId,
                        existing: wireExisting,
                      },
                    },
                  );
                  return files;
                },
              },
            )
          : await bindings.repoStore.writeTreeDelta(
              writePrincipal,
              validatedRepoId,
              request.data.ref,
              {
                changedPathPrefixes:
                  request.data.changedPathPrefixes === null
                    ? undefined
                    : new Set(request.data.changedPathPrefixes),
                message: request.data.message,
                computeDelta: async (parentCommitSha) => {
                  const { files, deletes } = await childRoundTrip(
                    child,
                    data.requestId,
                    {
                      type: "substrate.delta.request",
                      data: { requestId: data.requestId, parentCommitSha },
                    },
                  );
                  return { puts: files, deletes };
                },
              },
            );
      // Before the response, so the leg excludes the dispatch's markConsumed.
      if (legClassification !== null) {
        legMarkEnd(legClassification.messageId, legClassification.leg);
      }
      await controlSender.send({
        type: "substrate.write.response",
        data: {
          requestId: data.requestId,
          result: { ok: true, commitSha },
        },
      });
      sealTerminalRuns(newlyTerminalRuns);
    } catch (cause) {
      // The commit landed, so the runs it ended are sealed though the write
      // fails.
      if (cause instanceof WriteNotDurableError)
        sealTerminalRuns(cause.result.newlyTerminalRuns);
      const reason = cause instanceof Error ? cause.message : String(cause);
      await controlSender.send({
        type: "substrate.write.response",
        data: {
          requestId: data.requestId,
          result: { ok: false, reason },
        },
      });
    }
  }

  // The child the state holds, whether it is starting, running, recycling, or
  // stopped for standby.
  function stateChild(): Child | null {
    return "child" in state ? state.child : null;
  }

  function activeCohort(): Extract<
    SupervisorState,
    { phase: "starting" | "running" | "recycling" }
  > | null {
    if (
      state.phase === "starting" ||
      state.phase === "running" ||
      state.phase === "recycling"
    ) {
      return state;
    }
    return null;
  }

  function activeControlSender(): ControlChannelSender | null {
    return activeCohort()?.child.controlSender ?? null;
  }

  // A child stops speaking for its runs once another takes over or its cohort
  // is aborted for a stop: the runs resume on the next child, which redoes
  // whatever a late request would have done.
  function isCurrentChild(child: Child): boolean {
    return !child.cohortAbort.signal.aborted && activeCohort()?.child === child;
  }

  // Whether another child has taken over from `child`. A cohort that was only
  // shut down has no successor.
  function cohortReplaced(child: Child): boolean {
    const live = activeCohort();
    return live !== null && live.child !== child;
  }

  async function wireChild(args: {
    channelId: string;
    hmacKey: Uint8Array;
    ipcKeypair: { privateKey: Uint8Array; publicKey: Uint8Array };
    handle: SubprocessHandle;
    definitionHash: string;
    onInferenceEvent: (event: EventPayload) => void;
  }): Promise<{
    wiring: ChildWiring;
    definitionPromise: Promise<ChildDefinitionReport>;
    readyPromise: Promise<void>;
    controlIncoming: AsyncGenerator<ControlPayload, void, void>;
  }> {
    const controlSender = createControlChannelSender({
      privateKeySeed: args.ipcKeypair.privateKey,
      channelId: args.channelId,
      writer: args.handle.controlWriter,
    });

    const controlIncoming = receiveControlChannel({
      publicKey: { bootstrapFromDefinition: true },
      channelId: args.channelId,
      reader: args.handle.controlReader,
      onCrash: (reason) => {
        onChildCrash(args.handle, reason);
      },
    });

    const definitionPromise = waitForDefinition(
      controlIncoming,
      args.definitionHash,
    );
    const readyPromise = definitionPromise.then(() =>
      waitForReady(controlIncoming),
    );

    const eventIter = receiveEventChannel({
      hmacKey: args.hmacKey,
      channelId: args.channelId,
      reader: args.handle.eventReader,
      onCrash: (reason) => {
        onChildCrash(args.handle, reason);
      },
    });
    const eventPump = pumpEvents(eventIter, args.onInferenceEvent);

    return {
      wiring: {
        handle: args.handle,
        controlSender,
        channelId: args.channelId,
        eventPump,
      },
      definitionPromise,
      readyPromise,
      controlIncoming,
    };
  }

  async function spawn(opts: SpawnOpts): Promise<SpawnResult> {
    if (state.phase !== "idle") {
      throw new Error(
        `supervisor: spawn called in phase ${state.phase}; expected idle`,
      );
    }
    // Until this spawn publishes `state`, the supervisor still reads as
    // idle, so a shutdown cancels this pending spawn and waits for it. The
    // spawn checks the mark before it starts its child and again before it
    // publishes, and settles the record on every exit before the publish.
    const pending: PendingSpawn = {
      cancelled: false,
      cancel: Promise.withResolvers<undefined>(),
      done: Promise.withResolvers<undefined>(),
    };
    pendingSpawn = pending;
    const settlePending = () => {
      pendingSpawn = null;
      pending.done.resolve(undefined);
    };
    const channelId = generateChannelId();
    const hmacKey = generateHmacKey();
    let ipcKeypair: Awaited<ReturnType<typeof generateKeyPair>>;
    try {
      ipcKeypair = await (bindings.ipcKeyPairFactory ?? generateKeyPair)();
    } catch (cause) {
      settlePending();
      throw cause;
    }
    if (pending.cancelled) {
      settlePending();
      throw new Error(
        "workflow-host supervisor: shut down before the spawn started its child",
      );
    }
    let handle: SubprocessHandle;
    try {
      const env = buildChildSpawnEnv({
        substrateEnv: bindings.substrateEnv,
        channelId,
        hmacKey,
        hostPublicKey: ipcKeypair.publicKey,
        anchorRunId: bindings.anchorRunId,
        deploymentMailAddress: bindings.deploymentMailAddress,
        definitionHash: opts.definitionHash,
      });

      // The spawner throws synchronously when it cannot start the child.
      handle = bindings.subprocessSpawner({ env });
    } catch (cause) {
      settlePending();
      throw cause;
    }

    let wired: Awaited<ReturnType<typeof wireChild>>;
    try {
      wired = await wireChild({
        channelId,
        hmacKey,
        ipcKeypair,
        handle,
        definitionHash: opts.definitionHash,
        onInferenceEvent: opts.onInferenceEvent,
      });
    } catch (cause) {
      // No state record owns the handle yet, so shutdownInternal would not
      // kill it.
      await killChildHandle(handle, DEFAULT_KILL_TIMEOUT_MS, {
        setTimer: readySetTimer,
        clearTimer: readyClearTimer,
        logger,
      });
      settlePending();
      throw cause;
    }

    // A teardown before a handshake kills the child, which rejects both
    // promises; keep those rejections from going unhandled.
    void wired.definitionPromise.catch(() => {
      /* handled by the definition-handshake fold below */
    });
    void wired.readyPromise.catch(() => {
      /* handled by the ready-handshake fold when the handshake runs */
    });

    // Read the definition and authority before the child becomes the live
    // target: `authority.set` must be its first frame, and once `state` names
    // it, `deliverGrants` and `deliverCredentials` send to it. With no state
    // record yet, a failure here kills it. No await separates the cancel check
    // below from the publish.
    const killUnpublishedChild = () =>
      killChildHandle(handle, DEFAULT_KILL_TIMEOUT_MS, {
        setTimer: readySetTimer,
        clearTimer: readyClearTimer,
        logger,
      });
    let childPid: number;
    let authority: ReadAuthority;
    try {
      try {
        // Bounded: a child that neither reports nor exits must not park the
        // spawn, or a shutdown waiting on it.
        const definitionOutcome = wired.definitionPromise.then(
          (report) => ({ kind: "reported" as const, report }),
          (err: unknown) => ({ kind: "failed" as const, err }),
        );
        const definitionDeadline = waitDeadline(readySetTimer, readyTimeoutMs);
        const definitionRace = await Promise.race([
          definitionOutcome,
          definitionDeadline.promise.then(() => ({ kind: "timeout" as const })),
          pending.cancel.promise.then(() => ({ kind: "cancelled" as const })),
        ]);
        readyClearTimer(definitionDeadline.handle);
        if (definitionRace.kind === "timeout") {
          throw new Error(
            `workflow-host supervisor: child did not report its definition within ${readyTimeoutMs}ms; killed`,
          );
        }
        if (definitionRace.kind === "cancelled") {
          throw new Error(
            "workflow-host supervisor: shut down while the spawn waited for the child's definition; killed the new child",
          );
        }
        if (definitionRace.kind === "failed") throw definitionRace.err;
        childPid = definitionRace.report.childPid;
        stepIds = await bindings.layoutSteps(definitionRace.report.projection);
        verifiedDefinition = definitionRace.report.projection;
        authority = await readAuthority();
      } catch (cause) {
        await killUnpublishedChild();
        throw cause;
      }
      if (pending.cancelled) {
        await killUnpublishedChild();
        throw new Error(
          "workflow-host supervisor: shut down while the spawn read the run's authority; killed the new child",
        );
      }
    } finally {
      settlePending();
    }

    const child = createChild(wired.wiring);
    state = {
      phase: "starting",
      child,
      onInferenceEvent: opts.onInferenceEvent,
      mailUnsubscribe: null,
      dispatchLoop: null,
      replayDone: null,
      sweepDone: null,
    };
    // Queued in the same synchronous turn that publishes `state`, so it takes
    // the first downstream seq. The child resumes no run until it has applied
    // this frame. A large frame can wait on the child reading its stdin, so
    // the send is folded into the bounded ready handshake below instead of
    // being awaited here.
    const authoritySent = sendAuthority(
      wired.wiring.controlSender,
      authority.snapshot,
    );
    void authoritySent.catch(() => {
      /* handled by the ready-handshake fold when the handshake runs */
    });
    if (authorityRevision !== authority.revision) {
      void resendAuthority().catch((cause: unknown) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`authority.set resend to the starting child failed: ${message}`;
      });
    }

    // A throw from here on goes through shutdownInternal, which owns
    // starting/running teardown: it kills the handle and releases the mail
    // subscription and address registration.
    try {
      const { replayed, sweepDone } = recoverAtBoot({ childRunning: true });
      const replayDone = replayed.then(() => undefined);
      // So shutdown waits for the replay's write before tearing down.
      state.replayDone = replayDone;
      state.sweepDone = sweepDone;

      bindings.mailBus.registerAddress(bindings.deploymentMailAddress);
      const mailUnsubscribe = bindings.mailBus.subscribeMailForAddress(
        bindings.deploymentMailAddress,
        onMailMessage,
      );
      state.mailUnsubscribe = mailUnsubscribe;

      // Bounded: a child that neither readies nor exits would block forever.
      // Outcomes are folded into values so the timer is cleared on every path;
      // a race that could reject would leak the deadline on child exit.
      const readyOutcome = Promise.all([
        wired.readyPromise,
        authoritySent,
      ]).then(
        () => ({ kind: "ready" as const }),
        (err: unknown) => ({ kind: "failed" as const, err }),
      );
      const readyDeadline = waitDeadline(readySetTimer, readyTimeoutMs);
      const readyRace = await Promise.race([
        readyOutcome,
        readyDeadline.promise.then(() => ({ kind: "timeout" as const })),
      ]);
      readyClearTimer(readyDeadline.handle);
      if (readyRace.kind === "timeout") {
        await killChildHandle(wired.wiring.handle, DEFAULT_KILL_TIMEOUT_MS, {
          setTimer: readySetTimer,
          clearTimer: readyClearTimer,
          logger,
        });
        // Escalates to SIGKILL, since a wedged child may ignore the plain
        // kill shutdownInternal sends.
        throw new Error(
          `workflow-host supervisor: child did not emit ready within ${readyTimeoutMs}ms; killed`,
        );
      }
      if (readyRace.kind === "failed") {
        // The child exited during the handshake; the outer catch releases
        // the subscription and registration via shutdownInternal.
        throw readyRace.err;
      }

      const dispatchLoop = runDispatchLoop(child, replayDone);
      ownDispatchLoop(dispatchLoop);
      // The loop catches per-iteration faults; only a structural one lands here.
      void dispatchLoop.catch((cause) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`dispatch loop terminated with error: ${message}`;
      });
      state = {
        phase: "running",
        child,
        onInferenceEvent: opts.onInferenceEvent,
        mailUnsubscribe,
        dispatchLoop,
        replayDone,
        sweepDone,
      };
      // No await since the swap above, so an exit is classified against it.
      armChildForRunning(child);
      // Mail may have landed before the loop first waits.
      wakeDispatch();

      const now = bindings.recyclePolicyNow ?? defaultNow;
      spawnContext = {
        definitionHash: opts.definitionHash,
        onInferenceEvent: opts.onInferenceEvent,
        spawnedAt: now(),
      };

      void pumpUpstreamControl(wired.controlIncoming, child).catch((cause) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`upstream control pump failed: ${message}`;
      });

      // A resumed parked run re-parks without a `park.notify`, and the hub may
      // have missed the original one while down. After the pump starts, which
      // routes the answer.
      void reEmitParkedCorrelations().catch((cause) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`re-emit of parked correlations on re-establishment failed: ${message}`;
      });

      armRecyclePolicy(spawnContext.spawnedAt);
      return {
        pid: childPid,
        channelId,
      };
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      // Keep the startup `cause` if teardown throws too.
      await shutdownInternal({
        reason: `spawn failed during startup: ${message}`,
      }).catch((shutdownCause) => {
        const inner =
          shutdownCause instanceof Error
            ? shutdownCause.message
            : String(shutdownCause);
        logger.error`shutdown after spawn failure also threw: ${inner}`;
      });
      throw cause;
    }
  }

  async function restoreInStandby(
    opts: SpawnOpts,
    standby: RecordedStandby,
  ): Promise<StandbyRestore> {
    if (state.phase !== "idle") {
      throw new Error(
        `supervisor: restoreInStandby called in phase ${state.phase}; expected idle`,
      );
    }
    // Until the restore publishes `state`, the supervisor still reads as
    // idle, so a shutdown cancels it before it publishes, as it does a spawn.
    const pending: PendingSpawn = {
      cancelled: false,
      cancel: Promise.withResolvers<undefined>(),
      done: Promise.withResolvers<undefined>(),
    };
    pendingSpawn = pending;
    let startedBy: string | null;
    try {
      // A paused child starts only for the wake that ends the pause, so
      // history written since its record does not start it. With no child to
      // verify another definition, one that is not the approved one fails the
      // restore.
      if (standby.paused === true) {
        if (!(await isApprovedDefinition(opts, standby))) {
          throw new Error(
            "workflow-host supervisor: the recorded definition of a paused deployment is not the approved one",
          );
        }
        startedBy = null;
      } else {
        startedBy = await whyRestoreStartsChild(opts, standby);
      }
      // No child reports the definition, so the recorded one lays the steps
      // out.
      if (startedBy === null) {
        stepIds = await bindings.layoutSteps(standby.definition);
        verifiedDefinition = standby.definition;
      }
    } finally {
      pendingSpawn = null;
      pending.done.resolve(undefined);
    }
    if (pending.cancelled) {
      throw new Error(
        "workflow-host supervisor: shut down before the restore in standby finished",
      );
    }
    if (startedBy !== null) {
      await spawn(opts);
      return { inStandby: false, reason: startedBy };
    }
    const now = bindings.recyclePolicyNow ?? defaultNow;
    spawnContext = {
      definitionHash: opts.definitionHash,
      onInferenceEvent: opts.onInferenceEvent,
      spawnedAt: now(),
    };
    const { replayed, sweepDone } = recoverAtBoot({ childRunning: false });
    const restored: RestoredState = {
      mailUnsubscribe: null,
      replayDone: replayed.then(() => undefined),
      sweepDone,
    };
    state = { phase: "standby", restored: true, ...restored };
    const paused = standby.paused === true;
    inStandby = {
      correlations: standby.parked,
      outcome: standby.wakeAt === undefined ? {} : { wakeAt: standby.wakeAt },
      wakeTimer:
        standby.wakeAt === undefined || paused
          ? null
          : armStandbyWakeTimer(standby.wakeAt),
      recorded: standby,
      paused,
      pausing: null,
    };
    try {
      bindings.mailBus.registerAddress(bindings.deploymentMailAddress);
      state.mailUnsubscribe = bindings.mailBus.subscribeMailForAddress(
        bindings.deploymentMailAddress,
        onMailMessage,
      );
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      await shutdownInternal({
        reason: `restoring in standby failed: ${message}`,
      }).catch((shutdownCause: unknown) => {
        logger.error`shutdown after a failed restore in standby also threw: ${shutdownCause instanceof Error ? shutdownCause.message : String(shutdownCause)}`;
      });
      throw cause;
    }
    // Mail the replay put back or that already waited wakes the child, and so
    // does a replay that failed, which can leave mail behind.
    void replayed
      .then(async (ok) => {
        // A shutdown during the replay leaves nothing to wake.
        if (state.phase !== "standby") return;
        const mailWaiting =
          !ok ||
          (await inboxHoldsMail().catch((cause: unknown) => {
            if (state.phase !== "standby") return false;
            logger.error`reading the inbox of a deployment restored in standby failed; waking it in case mail waits there: ${cause instanceof Error ? cause.message : String(cause)}`;
            return true;
          }));
        if (!mailWaiting) return;
        await wakeFromStandby(
          ok ? "mail" : "its restart, which could not recover its mail",
        );
      })
      .catch((cause: unknown) => {
        logger.error`waking a deployment restored in standby for its mail failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    return { inStandby: true };
  }

  // Why a restored standby must start its child, or null while its record
  // holds. History written since the recorded tip, by a child that ran again
  // or a cancellation, can make the recorded parks stale; the child reads its
  // own. The recorded definition gets the check a child's report gets.
  async function whyRestoreStartsChild(
    opts: SpawnOpts,
    standby: RecordedStandby,
  ): Promise<string | null> {
    try {
      if ((await readHistoryTip()) !== standby.tip) {
        return "its restart, which found history written after it stopped";
      }
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      return `its restart, which could not read its history: ${message}`;
    }
    if (!(await isApprovedDefinition(opts, standby))) {
      return "its restart, which found a recorded definition that is not the approved one";
    }
    return null;
  }

  async function isApprovedDefinition(
    opts: SpawnOpts,
    standby: RecordedStandby,
  ): Promise<boolean> {
    return (
      (await computeWireDefinitionHash(standby.definition)) ===
      opts.definitionHash
    );
  }

  // The run's history ref, where its steps record what they are parked on and
  // the timers they wait for.
  function readHistoryTip(): Promise<string | null> {
    return bindings.repoStore.resolveRef(
      supervisorPrincipal,
      bindings.workflowRunRepoId,
      bindings.workflowRunRef,
    );
  }

  // Move `processing/` entries a crashed incarnation left without an owner back
  // to `inbox/` in arrival order. The write can wait on a slow Hub, so it runs
  // in the background, and dispatch awaits it before its first dequeue so new
  // mail cannot overtake them. The compaction sweep shares its scan of `runs/`.
  function recoverAtBoot(opts: { childRunning: boolean }): {
    replayed: Promise<boolean>;
    sweepDone: Promise<void>;
  } {
    const scanDone = scanRunsForBoot(
      bindings.repoStore,
      supervisorPrincipal,
      bindings.workflowRunRepoId,
      bindings.workflowRunRef,
    );
    processingReplayPending = true;
    const replayed = scanDone
      .then(({ ownedIdentities }) =>
        inboxPrimitives.replayProcessingToInbox(
          bindings.repoStore,
          inboxWritePrincipal,
          bindings.workflowRunRepoId,
          bindings.deploymentMailAddress,
          { ownedIdentities },
        ),
      )
      .then(({ retainedIdentities }) => {
        keepOwnedMessages(retainedIdentities, opts);
        wakeDispatch();
        return true;
      })
      .catch((cause: unknown) => {
        // Not fatal: a first spawn has no `processing/` directory, which fails
        // the replay. Entries left there lose their place to newer mail, and
        // only a respawn brings them back, so standby waits for one.
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`boot recovery scan or processing replay failed: ${message}`;
        replayLeftMail = true;
        return false;
      })
      .finally(() => {
        processingReplayPending = false;
        noteStandbyProgress();
      });
    bootReplay = replayed;

    // Re-seal terminal runs whose fold a crash interrupted. Housekeeping, so
    // unlike the replay it does not gate dispatch; shutdown still awaits it.
    const sweepDone = scanDone
      .then(({ pendingSealRunIds }) =>
        recoverInterruptedCompactions({
          substrate: bindings.repoStore,
          repoId: bindings.workflowRunRepoId,
          ref: bindings.workflowRunRef,
          anchorRunId: bindings.anchorRunId,
          pendingSealRunIds,
        }),
      )
      .then(({ sealed, failed }) => {
        if (sealed > 0) {
          logger.info`recovery sweep sealed ${String(sealed)} interrupted run(s)`;
        }
        if (failed.length > 0) {
          const detail = failed
            .map((f) => `${f.runId} (${f.message})`)
            .join("; ");
          logger.warn`recovery sweep left ${String(failed.length)} run(s) unsealed: ${detail}`;
        }
      })
      .catch((cause: unknown) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`boot recovery scan or compaction sweep failed: ${message}`;
      });
    return { replayed, sweepDone };
  }

  // Replaces the previous child's policy so its bounds measure this child.
  function armRecyclePolicy(spawnedAt: number): void {
    stopRecyclePolicy();
    if (bindings.recyclePolicy === undefined) return;
    const setTimer = bindings.recyclePolicySetTimer ?? defaultSetTimer;
    const clearTimer = bindings.recyclePolicyClearTimer ?? defaultClearTimer;
    recyclePolicy = createRecyclePolicy({
      bounds: bindings.recyclePolicy,
      now: bindings.recyclePolicyNow ?? defaultNow,
      spawnedAt,
      ...(bindings.readRssBytes !== undefined
        ? { readRssBytes: bindings.readRssBytes }
        : {}),
      ...(bindings.readGrantsAgeMs !== undefined
        ? { readGrantsAgeMs: bindings.readGrantsAgeMs }
        : {}),
      setTimer,
      clearTimer,
      trigger: async (reason) => {
        await recycle({ reason, origin: "policy" });
      },
    });
  }

  function stopRecyclePolicy(): void {
    recyclePolicy?.stop();
    recyclePolicy = null;
  }

  /**
   * The cohort's broadcaster as a `TerminalEventSource` whose iterators end on
   * cohort abort, so an accumulator does not block on an aborted cohort.
   */
  function perCohortTerminalSource(
    cohortAbort: AbortController | null,
    broadcaster: TerminalBroadcaster | null,
  ): TerminalEventSource | null {
    if (cohortAbort === null) return null;
    if (broadcaster === null) return null;
    const signal = cohortAbort.signal;
    return (runId: string) => ({
      [Symbol.asyncIterator](): AsyncIterator<TerminalRunEvent> {
        if (signal.aborted) {
          return {
            next: () => Promise.resolve({ value: undefined, done: true }),
            return: (value?: unknown) => Promise.resolve({ value, done: true }),
          };
        }
        const inner = broadcaster.source(runId)[Symbol.asyncIterator]();
        let onAbort: (() => void) | null = null;
        const abortPromise = new Promise<{
          value: TerminalRunEvent | undefined;
          done: true;
        }>((resolve) => {
          onAbort = () => resolve({ value: undefined, done: true });
          signal.addEventListener("abort", onAbort, { once: true });
        });
        function detach(): void {
          if (onAbort !== null) {
            signal.removeEventListener("abort", onAbort);
            onAbort = null;
          }
        }
        return {
          async next(): Promise<IteratorResult<TerminalRunEvent>> {
            if (signal.aborted) {
              detach();
              if (typeof inner.return === "function") {
                await inner.return(undefined).catch(() => {
                  /* swallowed: best-effort finalisation. */
                });
              }
              return { value: undefined, done: true };
            }
            const result = await Promise.race([inner.next(), abortPromise]);
            if (result.done === true) {
              detach();
              if (signal.aborted && typeof inner.return === "function") {
                await inner.return(undefined).catch(() => {
                  /* swallowed: best-effort finalisation. */
                });
              }
            }
            return result;
          },
          async return(): Promise<IteratorResult<TerminalRunEvent>> {
            detach();
            if (typeof inner.return === "function") {
              await inner.return(undefined).catch(() => {
                /* swallowed: best-effort finalisation. */
              });
            }
            return { value: undefined, done: true };
          },
        };
      },
    });
  }

  /** Forward one dequeued entry to the child as `trigger.fire` and track the run. */
  async function forwardDispatchedEntry(
    child: Child,
    mailIdentity: ConsumedMailIdentity,
    receivedAt: number,
    runId: string,
    payload: Mail,
  ): Promise<string> {
    const requestId = nextInputRequest(child, null);
    mailLedger.sent(child, requestId, null);
    try {
      await child.controlSender.send({
        type: "trigger.fire",
        data: {
          runId,
          mailIdentity,
          receivedAt,
          requestId,
          payload,
        },
      });
    } catch (cause) {
      // A send that throws is taken as not delivered: the child acts on whole
      // lines only. So no answer is outstanding.
      child.inputCommits.delete(requestId);
      mailLedger.sendFailed(child, requestId);
      throw cause;
    }
    trackRun(child, runId);
    return runId;
  }

  /**
   * Decode a dequeued mail and commit its parts, giving the run's `Mail`
   * input. The supervisor writes here directly: the child's control loop
   * cannot do a synchronous proxied write without deadlock.
   *
   * A bad input returns `{ ok: false }` so the caller drops the mail, since a
   * replay would fail the same way. A substrate write failure throws so the
   * mail stays reclaimable.
   */
  async function prepareMail(
    envelope: ClaimCheckEnvelope,
    runId: string,
  ): Promise<
    | { ok: true; mail: Mail }
    | { ok: false; rejection: { code: string; message: string } }
  > {
    if (envelope.rawMessage === undefined) {
      return {
        ok: false,
        rejection: {
          code: "malformed_mail",
          message: `inbound mail ${envelope.messageId} carries no rawMessage bytes`,
        },
      };
    }
    let decoded: ReturnType<typeof decodeMail>;
    try {
      decoded = decodeMail(base64Decode(envelope.rawMessage));
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      return {
        ok: false,
        rejection: {
          code: "malformed_mail",
          message: `inbound mail ${envelope.messageId} could not be decoded: ${message}`,
        },
      };
    }
    const writePrincipal: WorkflowRunSupervisorPrincipal = {
      kind: "supervisor",
      anchorRunId: bindings.anchorRunId,
    };
    try {
      const mail = await commitMail(
        {
          substrate: bindings.repoStore,
          repoId: bindings.workflowRunRepoId,
          principal: writePrincipal,
          runId,
          ref: bindings.workflowRunRef,
        },
        claimCheckIdentity(envelope),
        decoded,
      );
      // A legacy envelope carries no authenticated sender, so its mail
      // carries none either.
      return {
        ok: true,
        mail: {
          ...mail,
          ...(envelope.authenticatedSender !== undefined
            ? { authenticatedSender: envelope.authenticatedSender }
            : {}),
        },
      };
    } catch (cause) {
      if (cause instanceof InvalidMailError) {
        return {
          ok: false,
          rejection: { code: "malformed_mail", message: cause.message },
        };
      }
      throw cause;
    }
  }

  /**
   * Push the run's grants and credentials to the child before its
   * `trigger.fire`. Returns `true` if this failed; the run is then settled as
   * `RunFailed` rather than letting the child authorize against a stale or
   * missing snapshot.
   */
  async function pushRunGrants(
    sender: ControlChannelSender,
    runId: string,
    broadcaster: TerminalBroadcaster,
  ): Promise<boolean> {
    try {
      const snapshot = await bindings.onRunStart({
        runId,
        anchorRunId: bindings.anchorRunId,
        stepIds: requireStepIds(),
      });
      if (snapshot === null) {
        throw new Error(
          `run ${runId} has no grants file; refusing to start the run under-authorized`,
        );
      }
      await sender.send({
        type: "grants-updated",
        data: { snapshot: toCredentialsSnapshotPayload(snapshot) },
      });
      if (currentCredentialDelivery !== null) {
        await sender.send({
          type: "credentials-updated",
          data: { delivery: currentCredentialDelivery },
        });
      }
      return false;
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`onRunStart grants barrier failed for run ${runId}; failing the run: ${message}`;
      broadcaster.notify(runId, {
        kind: "RunFailed",
        seq: 0,
        at: new Date().toISOString(),
        error: {
          message: `workflow-host supervisor: run ${runId} not authorized; grants barrier failed before trigger.fire: ${message}`,
        },
      });
      return true;
    }
  }

  /**
   * Dequeue the oldest inbox entry, deliver it as a signal or a trigger, and
   * `markConsumed` once the child has taken it up -- for a trigger, once the
   * run ends or parks, since the child reads the claim-check entry until
   * then. Returns `false` when the inbox was empty.
   */
  async function dispatchOne(child: Child): Promise<boolean> {
    const { controlSender: sender, cohortAbort, broadcaster } = child;
    if (cohortAbort.signal.aborted) return false;
    const beforeDequeueMs = dispatchTimingEnabled() ? performance.now() : 0;
    const dequeued = await inboxPrimitives
      .dequeueToProcessing(
        bindings.repoStore,
        inboxWritePrincipal,
        bindings.workflowRunRepoId,
        bindings.deploymentMailAddress,
      )
      .catch((cause: unknown) => {
        throw new DequeueFailedError(
          cause instanceof Error ? cause.message : String(cause),
          { cause },
        );
      });
    if (dequeued === null) return false;
    const envelope = dequeued.envelope;
    const runId = deriveWorkflowRunId(bindings.deploymentMailAddress);
    const messageId = envelope.messageId;
    const mail = { messageId, identity: claimCheckIdentity(envelope), runId };
    mailLedger.dequeued(mail, child);
    let gaveWay = false;
    let rejection:
      | {
          code: string;
          message: string;
        }
      | undefined;
    const rejectTerminalRun = () => {
      if (rejection !== undefined) return;
      rejection = {
        code: "workflow_run_terminal",
        message: `Workflow run ${runId} is terminal and cannot be fired again`,
      };
      logger.warn`rejecting inbound mail ${messageId}: workflow run ${runId} is terminal`;
    };
    currentDispatchMessageId = messageId;
    emitDispatchTiming(messageId, "dispatch-start", beforeDequeueMs);
    // The dequeue leg starts at the pre-dequeue sample, emitted only now
    // because the messageId is known only after the dequeue.
    if (bindings.onDispatchLegTiming !== undefined) {
      try {
        bindings.onDispatchLegTiming({
          messageId,
          leg: "dequeue",
          phase: "start",
          atMs: beforeDequeueMs,
        });
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`onDispatchLegTiming observer threw for ${messageId} (dequeue start): ${message}`;
      }
    }
    legMarkEnd(messageId, "dequeue");
    // The child's in-memory runs are not the lifecycle authority: they are
    // empty for a new run, after a terminal frame, and while a restarted child
    // rediscovers a live run. Read the committed log, as boot recovery and the
    // child do; a failed write can leave a run's start in the checkout alone.
    if (!child.runs.has(runId)) {
      const lifecycle = terminalRunIds.has(runId)
        ? "terminal"
        : await readRunLifecycle(runId);
      if (lifecycle === "terminal") {
        rejectTerminalRun();
      } else if (lifecycle === "live") {
        trackRun(child, runId);
      }
    }

    if (rejection === undefined) {
      // Subscribe to the terminal broadcaster BEFORE the grants barrier so
      // a synthetic `RunFailed` from a barrier failure can be captured.
      const preIter = broadcaster.source(runId)[Symbol.asyncIterator]();
      // Same channel as the trigger, so the child has the grants first.
      const barrierFailed = await pushRunGrants(sender, runId, broadcaster);
      if (barrierFailed) {
        // Wait for the synthetic RunFailed before consuming the message.
        await waitForRunTerminal(preIter, cohortAbort.signal);
        // Clean up for synthetic barrier failure (real terminal events are
        // cleaned up by pumpUpstreamControl, but synthetic ones are not).
        child.runs.delete(runId);
        takenInputs.delete(runId);
      } else {
        if (typeof preIter.return === "function") {
          await preIter.return();
        }
        // A parked run gets the mail as a signal, a missing run is started with
        // it, and a run still working is waited on until it parks or ends.
        while (!cohortAbort.signal.aborted) {
          if (terminalRunIds.has(runId)) {
            rejectTerminalRun();
            break;
          }
          // Captured before this iteration's awaits so the wait accepts a newer
          // park that lands during them; re-captured each iteration so a
          // "parked" result is not counted twice.
          const sinceGen = child.parkGenerations.get(runId) ?? 0;
          const inputCorrelationId =
            child.runs.get(runId)?.inputCorrelationId ?? null;
          if (inputCorrelationId !== null) {
            // Before minting the terminal watcher, so a failure cannot leak an
            // un-finalized iterator.
            const prepared = await prepareMail(envelope, runId);
            if (!prepared.ok) {
              // Consume rather than throw, or replay would redeliver the poison
              // mail forever. The run stays parked for the next valid mail.
              logger.error`signal.deliver for run ${runId}: dropping malformed inbound mail ${envelope.messageId}: ${prepared.rejection.message}`;
              break;
            }
            if (!(await deliveryAllowed(child))) break;
            // Mail can be owed a way back while this dispatch waited on the
            // run, as when the child declines mail after its dispatch gave up
            // on the answer. This mail then goes back behind it.
            if (mailLedger.hasOwed()) {
              logger.info`mail ${messageId} goes back behind mail a failed dispatch left`;
              mailLedger.gaveWay(child);
              gaveWay = true;
              break;
            }
            // Minted before the send, so a terminal right after the signal is
            // not missed.
            const iter = broadcaster.source(runId)[Symbol.asyncIterator]();
            let waitEntered = false;
            try {
              const input = {
                runId,
                correlationId: inputCorrelationId,
              };
              const requestId = nextInputRequest(child, input);
              const answer = Promise.withResolvers<boolean>();
              mailLedger.sent(child, requestId, answer.resolve);
              takenInputs.set(runId, input.correlationId);
              await sender
                .send({
                  type: "signal.deliver",
                  data: {
                    runId,
                    signalName: signalName(inputCorrelationId),
                    signalId: claimCheckIdentity(envelope),
                    payload: prepared.mail,
                    requestId,
                  },
                })
                .catch((cause: unknown) => {
                  // A send that throws is taken as not delivered: the child
                  // acts on whole lines only. So no answer is outstanding.
                  child.inputCommits.delete(requestId);
                  mailLedger.sendFailed(child, requestId);
                  releaseTakenInput(input);
                  throw cause;
                });
              // This delivery used the correlation; the run re-parks on a fresh
              // one, and mail arriving before that waits in the in-flight branch.
              forgetInputChannel(child, runId);
              markMailboxProcessed(claimCheckIdentity(envelope));
              // Durable consume: hold markConsumed until the child committed
              // the signal and the run parks or ends. Another step's park or a
              // run end can also end the wait, so only the child's answer says
              // who holds the mail; a declined signal fails the dispatch, or is
              // rejected if the run ended. A crash before the commit leaves the
              // entry in processing/ for replay; after it the run owns the
              // mail, which is also why a standby attempt does not wait this out.
              waitEntered = true;
              const declined = new AbortController();
              void answer.promise.then((committed) => {
                if (!committed) declined.abort();
              });
              const outcome = await whileDispatchWaits(
                child,
                waitForRunTerminalOrPark(
                  child,
                  iter,
                  AbortSignal.any([cohortAbort.signal, declined.signal]),
                  runId,
                  sinceGen,
                ),
              );
              const committed = await waitForSignalAnswer(
                child,
                answer.promise,
                runId,
              );
              if (committed === false) {
                // The child's terminal frame can follow its answer, so the
                // committed log says whether the run ended.
                if (
                  outcome !== "terminal" &&
                  !terminalRunIds.has(runId) &&
                  (await readRunLifecycle(runId)) !== "terminal"
                ) {
                  throw new MailDeclinedError(
                    `the workflow child declined mail ${messageId} for live run ${runId}`,
                  );
                }
                rejectTerminalRun();
              }
            } finally {
              // The wait finalizes the iterator; only a send that throws first
              // leaves it to us.
              if (!waitEntered && typeof iter.return === "function") {
                await iter.return(undefined).catch(() => {
                  /* best-effort finalisation of the watcher iterator. */
                });
              }
            }
            break;
          }
          if (!child.runs.has(runId)) {
            // A malformed first trigger starts no run: the rejection is
            // recorded on the consumed entry, since replay would fail the same
            // way.
            const prepared = await prepareMail(envelope, runId);
            if (!prepared.ok) {
              if (rejection === undefined) rejection = prepared.rejection;
              logger.error`trigger.fire for run ${runId}: rejecting malformed inbound mail ${envelope.messageId}: ${prepared.rejection.message}`;
              break;
            }
            // Subscribe before the trigger fires: the broadcaster drops a
            // notify with no listener, so a terminal during the forward would
            // be lost and the wait would hang to the backstop.
            if (!(await deliveryAllowed(child))) break;
            const iter = broadcaster.source(runId)[Symbol.asyncIterator]();
            let waitEntered = false;
            try {
              await forwardDispatchedEntry(
                child,
                envelope.deliveryKey !== undefined
                  ? { deliveryKey: envelope.deliveryKey }
                  : { messageId: envelope.messageId },
                envelope.receivedAt,
                runId,
                prepared.mail,
              );
              markMailboxProcessed(claimCheckIdentity(envelope));

              // Durable consume: hold markConsumed until RunStarted is committed
              // and the run parks or ends, so a crash before RunStarted leaves
              // the entry in processing/ for replay. As on the signal path, a
              // standby attempt does not wait this out.
              waitEntered = true;
              await whileDispatchWaits(
                child,
                waitForRunTerminalOrPark(
                  child,
                  iter,
                  cohortAbort.signal,
                  runId,
                  sinceGen,
                ),
              );
            } finally {
              // The wait finalizes the iterator; only a forward that throws
              // first leaves it to us.
              if (!waitEntered && typeof iter.return === "function") {
                await iter.return(undefined).catch(() => {
                  /* best-effort finalisation of the watcher iterator. */
                });
              }
            }
            break;
          }
          // The mail waits here undelivered, and a standby attempt is refused
          // until the child takes it. A re-registration can show the input
          // channel instead of a park notice.
          const iter = broadcaster.source(runId)[Symbol.asyncIterator]();
          const channelShown = new AbortController();
          inputChannelWaiters.set(runId, () => channelShown.abort());
          bindings.onDispatchWait?.(runId);
          let outcome: Awaited<ReturnType<typeof waitForRunTerminalOrPark>>;
          try {
            outcome = await whileDispatchWaits(
              child,
              waitForRunTerminalOrPark(
                child,
                iter,
                AbortSignal.any([cohortAbort.signal, channelShown.signal]),
                runId,
                sinceGen,
              ),
            );
          } finally {
            inputChannelWaiters.delete(runId);
          }
          if (outcome === "aborted") {
            // A channel shown first re-evaluates the run, now with its input.
            if (channelShown.signal.aborted && !cohortAbort.signal.aborted)
              continue;
            break;
          }
          if (outcome === "terminal") {
            // The run ended before showing its next input, so the mail was
            // never delivered and must not fall through to trigger.fire.
            rejectTerminalRun();
            break;
          }
          // The run parked, so the loop delivers on the channel it shows now.
        }
      }
    }
    if (cohortAbort.signal.aborted || gaveWay) {
      currentDispatchMessageId = null;
      return false;
    }
    emitDispatchTiming(messageId, "reply-produced", performance.now());
    // Outside the timing window, so it gets its own leg.
    legMarkStart(messageId, "markconsumed");
    try {
      await inboxPrimitives.markConsumed(
        bindings.repoStore,
        inboxWritePrincipal,
        bindings.workflowRunRepoId,
        {
          address: bindings.deploymentMailAddress,
          identity: claimCheckIdentity(envelope),
          runId,
          consumedAt: Date.now(),
          retentionHorizonMs: consumedRetentionMs,
          ...(rejection !== undefined ? { rejection } : {}),
        },
      );
    } catch (cause) {
      // The run already parked or ended past mail it took, so no later park or
      // end consumes it; the owned-mail path retries the write.
      if (mailLedger.consumeFailed(child)) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`consuming ${messageId}, which run ${runId} took, failed; retrying: ${message}`;
        consumeOwnedMessages(runId);
        currentDispatchMessageId = null;
        return true;
      }
      // Mail the run never took goes back to the inbox or is rejected again.
      throw new Error(`failed to markConsumed for run ${runId}`, { cause });
    }
    legMarkEnd(messageId, "markconsumed");
    mailLedger.dispatchConsumed(child);
    maybeRepack(runId);
    currentDispatchMessageId = null;
    return true;
  }

  /**
   * Wait for the run's terminal event or cohort abort. The caller mints the
   * iterator before the trigger so the listener is armed when it lands.
   */
  async function waitForRunTerminal(
    iter: AsyncIterator<TerminalRunEvent>,
    abortSignal: AbortSignal,
  ): Promise<void> {
    let onAbort: (() => void) | null = null;
    const abortPromise = new Promise<{ done: true }>((resolve) => {
      if (abortSignal.aborted) {
        resolve({ done: true });
        return;
      }
      onAbort = () => resolve({ done: true });
      abortSignal.addEventListener("abort", onAbort, { once: true });
    });
    try {
      while (true) {
        if (abortSignal.aborted) return;
        const result = await Promise.race([iter.next(), abortPromise]);
        if (result.done === true) return;
        return;
      }
    } finally {
      if (onAbort !== null) {
        abortSignal.removeEventListener("abort", onAbort);
      }
      if (typeof iter.return === "function") {
        await iter.return(undefined).catch(() => {
          /* swallowed: best-effort finalisation of the watcher iterator. */
        });
      }
    }
  }

  /**
   * Wait for the run's terminal event, a park newer than `sinceGen`, or cohort
   * abort. Throws when the backstop fires.
   *
   * The caller captures `sinceGen` before its own awaits. Keying on that edge
   * rather than the input channel catches a park that landed during them, and
   * a stale channel entry cannot false-positive.
   */
  async function waitForRunTerminalOrPark(
    child: Child,
    iter: AsyncIterator<TerminalRunEvent>,
    abortSignal: AbortSignal,
    runId: string,
    sinceGen: number,
  ): Promise<"terminal" | "parked" | "aborted"> {
    let onAbort: (() => void) | null = null;
    const abortPromise = new Promise<{ source: "abort" }>((resolve) => {
      if (abortSignal.aborted) {
        resolve({ source: "abort" });
        return;
      }
      onAbort = () => resolve({ source: "abort" });
      abortSignal.addEventListener("abort", onAbort, { once: true });
    });

    let parkResolve: (() => void) | null = null;
    const parkPromise = new Promise<{ source: "park" }>((resolve) => {
      parkResolve = () => resolve({ source: "park" });
      child.parkNotifyWaiters.set(runId, parkResolve);
    });

    let timeoutHandle: unknown;
    const timeoutPromise = new Promise<{ source: "timeout" }>((resolve) => {
      timeoutHandle = readySetTimer(
        () => resolve({ source: "timeout" }),
        dispatchWaitBackstopMs,
      );
    });

    try {
      if (abortSignal.aborted) return "aborted";
      // Check-after-register, with no await since arming: a park during the
      // caller's awaits found no waiter, so it would otherwise hang to the
      // backstop.
      if ((child.parkGenerations.get(runId) ?? 0) > sinceGen) return "parked";
      const result = await Promise.race([
        iter.next().then((r) => ({ source: "iter" as const, r })),
        abortPromise,
        parkPromise,
        timeoutPromise,
      ]);
      if (result.source === "abort") return "aborted";
      if (result.source === "park") return "parked";
      if (result.source === "timeout") {
        // A lost wake or a wedged child. Throw so the mail is never consumed
        // on the assumption the run progressed.
        logger.error`waitForRunTerminalOrPark backstop fired for run ${runId} after ${String(dispatchWaitBackstopMs)}ms; failing the dispatch so the mail stays reclaimable`;
        throw new DispatchWaitTimeoutError(
          `waitForRunTerminalOrPark backstop: run ${runId} did not park or terminate within ${String(dispatchWaitBackstopMs)}ms`,
        );
      }
      if (result.r.done === true) return "aborted";
      return "terminal";
    } finally {
      if (timeoutHandle !== undefined) {
        readyClearTimer(timeoutHandle);
      }
      if (parkResolve !== null) {
        child.parkNotifyWaiters.delete(runId);
      }
      if (onAbort !== null) {
        abortSignal.removeEventListener("abort", onAbort);
      }
      if (typeof iter.return === "function") {
        await iter.return(undefined).catch(() => {
          /* swallowed: best-effort finalisation of the watcher iterator. */
        });
      }
    }
  }

  async function readRunLifecycle(runId: string) {
    return readCommittedWorkflowRunLifecycle(
      await bindings.repoStore.openCommittedReads(
        supervisorPrincipal,
        bindings.workflowRunRepoId,
        bindings.workflowRunRef,
      ),
      runId,
    );
  }

  // The child's answer for a signal a dispatch delivered, or `undefined` once
  // the cohort aborts. The child can hold a signal for a resumed park well past
  // another step's park. A child that does not answer in time fails the
  // dispatch, as the park wait's backstop does; its mail stays in processing/
  // until it answers, since it can still commit it.
  async function waitForSignalAnswer(
    child: Child,
    answered: Promise<boolean>,
    runId: string,
  ): Promise<boolean | undefined> {
    let timeoutHandle: unknown;
    const backstop = new Promise<"timeout">((resolve) => {
      timeoutHandle = readySetTimer(
        () => resolve("timeout"),
        dispatchWaitBackstopMs,
      );
    });
    bindings.onDispatchAnswerWait?.(runId);
    try {
      const answer = await whileDispatchWaits(
        child,
        raceAbort(child.cohortAbort.signal, Promise.race([answered, backstop])),
      );
      if (answer === "timeout") {
        throw new Error(
          `the workflow child did not answer for a signal to run ${runId} within ${String(dispatchWaitBackstopMs)}ms`,
        );
      }
      return answer;
    } finally {
      readyClearTimer(timeoutHandle);
    }
  }

  /**
   * Dispatch inbox entries until the cohort aborts. `replayGate` holds the
   * first dequeue until the boot replay has moved orphaned `processing/`
   * entries back, so new mail cannot overtake them; it is `null` after a
   * recycle, whose own replay already ran.
   */
  async function runDispatchLoop(
    child: Child,
    replayGate: Promise<void> | null,
  ): Promise<void> {
    const { cohortAbort } = child;
    if (replayGate !== null) {
      await replayGate;
      if (cohortAbort.signal.aborted) return;
    }
    // Belongs to this loop, so a recycled child's loop starts without the
    // failures of the one it replaced.
    let loopFailures = 0;
    let dequeueFailingSince: number | null = null;
    while (!cohortAbort.signal.aborted) {
      // Capture before dispatching: `wakeDispatch` resolves the current
      // promise and swaps in a fresh one, so mail enqueued during dispatchOne
      // resolves this one. Capturing after would strand that mail.
      const wake = dispatchWake.promise;
      const frozen = standbyAttempt === null ? null : standbyAttempt.frozen;
      if (frozen !== null) {
        // A standby attempt's final check takes no new mail: the child takes it
        // once the check fails, or is respawned for it once stopped.
        bindings.onStandbyWait?.("input");
        await raceAbort(cohortAbort.signal, frozen.promise);
        continue;
      }
      // Mail a failed dispatch left goes back first, so newer mail cannot
      // overtake it.
      if (mailLedger.hasOwed()) {
        await settleFailedMail(cohortAbort);
        continue;
      }
      let dispatched: boolean;
      let failed = false;
      let dequeueFailure: string | null = null;
      dispatching = child;
      try {
        dispatched = await dispatchOne(child);
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`dispatch loop iteration failed: ${message}`;
        if (cause instanceof DequeueFailedError) dequeueFailure = message;
        // A stopped child leaves its mail for the respawn's replay.
        if (!cohortAbort.signal.aborted) {
          // A wait that ran out says the run was busy, not that the mail or
          // its dispatch is at fault, so it does not count against the mail.
          const left = mailLedger.dispatchFailed(
            child,
            !(cause instanceof DispatchWaitTimeoutError),
          );
          if (left?.kind === "owed" && cause instanceof MailDeclinedError)
            askParkedAfterDecline(left.mail);
        }
        // Go on after a growing wait, so a transient fault does not wedge the
        // deployment and a persistent one is not busy-spun.
        failed = true;
        dispatched = false;
      } finally {
        dispatching = null;
        // Between messages, so a long run of mail does not hold folds back.
        startQueuedFolds();
        noteStandbyProgress();
      }
      loopFailures = failed ? loopFailures + 1 : 0;
      if (dequeueFailure === null) {
        dequeueFailingSince = null;
      } else {
        const nowMs = drainNow();
        dequeueFailingSince ??= nowMs;
        const failingMs = nowMs - dequeueFailingSince;
        if (failingMs >= DEQUEUE_FAILURE_LIMIT_MS) {
          if (cohortAbort.signal.aborted) return;
          stopOnFailedDequeue(
            nowMs,
            `the inbox dequeue has failed for ${String(Math.round(failingMs / 1000))}s: ${dequeueFailure}`,
          );
          return;
        }
      }
      if (dispatched || mailLedger.hasOwed()) continue;
      if (cohortAbort.signal.aborted) return;
      if (failed) {
        // Mail that arrives during the wait ends it early, as it wakes an
        // idle loop. A wake from before the wait, such as a respawn's, does
        // not: the retry takes that mail anyway.
        const early = dispatchWake.promise;
        const pause = waitDeadline(
          readySetTimer,
          Math.min(
            DISPATCH_SETTLE_BACKOFF_MAX_MS,
            dispatchRetryBackoffMs * 2 ** (loopFailures - 1),
          ),
        );
        try {
          await raceAbort(
            cohortAbort.signal,
            Promise.race([pause.promise, early]),
          );
        } finally {
          readyClearTimer(pause.handle);
        }
        continue;
      }
      bindings.onDispatchIdle?.();
      await raceAbort(cohortAbort.signal, wake);
    }
  }

  // A failure that does not pass, such as an inbox entry that cannot be read,
  // stops the deployment with a recorded RunFailed rather than retrying it
  // forever. Not awaited: shutdown waits for the dispatch loop that calls this.
  function stopOnFailedDequeue(atMs: number, reason: string): void {
    logger.error`stopping the deployment: ${reason}`;
    void shutdownInternal({
      reason,
      selfTerminated: true,
      terminalCommit: () => commitDeploymentRunFailed(atMs, reason),
    }).catch((cause: unknown) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`shutdown after a failed dequeue threw: ${message}`;
    });
  }

  // The declined delivery used up the input channel the dispatch knew, and a
  // run still parked on it sends no new park notice.
  function askParkedAfterDecline(mail: LedgerMail): void {
    void reEmitParkedCorrelations().catch((cause: unknown) => {
      logger.warn`asking the child what it is parked on after it declined mail ${mail.messageId} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
    });
  }

  // Put the first mail a failed dispatch left back in the inbox for another
  // try, or reject it once its tries are spent, and then wait out its backoff.
  // A write that fails is tried again after a wait of its own: the dispatch
  // takes no other mail meanwhile, since that mail would overtake this one.
  async function settleFailedMail(cohortAbort: AbortController): Promise<void> {
    const owed = mailLedger.nextOwed();
    if (owed === undefined) return;
    const { mail, failures } = owed;
    const spent = failures >= DISPATCH_ATTEMPTS;
    let waitMs = 0;
    try {
      if (spent) {
        await inboxPrimitives.markConsumed(
          bindings.repoStore,
          inboxWritePrincipal,
          bindings.workflowRunRepoId,
          {
            address: bindings.deploymentMailAddress,
            identity: mail.identity,
            runId: mail.runId,
            consumedAt: Date.now(),
            retentionHorizonMs: consumedRetentionMs,
            // Public to anyone who can read the run, so the log alone
            // carries what failed.
            rejection: {
              code: "workflow_dispatch_failed",
              message: `Workflow run ${mail.runId} could not take the mail in ${String(failures)} attempts`,
            },
          },
        );
        logger.error`rejected inbound mail ${mail.messageId}: its dispatch to run ${mail.runId} failed ${String(failures)} times`;
        mailLedger.owedSettled(mail.identity);
      } else {
        await inboxPrimitives.replayProcessingToInbox(
          bindings.repoStore,
          inboxWritePrincipal,
          bindings.workflowRunRepoId,
          bindings.deploymentMailAddress,
          { onlyIdentities: new Set([mail.identity]) },
        );
        mailLedger.putBack(mail.identity);
        if (owed.counts) {
          waitMs = dispatchRetryBackoffMs * 4 ** (failures - 1);
        }
      }
      settleWriteFailures = 0;
    } catch (cause) {
      // Something else consumed it already, so nothing is left to settle.
      if (cause instanceof NotInProcessingError) {
        mailLedger.owedSettled(mail.identity);
        return;
      }
      settleWriteFailures += 1;
      waitMs = Math.min(
        DISPATCH_SETTLE_BACKOFF_MAX_MS,
        dispatchRetryBackoffMs * 2 ** (settleWriteFailures - 1),
      );
      logger.error`could not ${spent ? "reject" : "put back"} mail ${mail.messageId} after its dispatch failed; trying again in ${String(waitMs)}ms: ${cause instanceof Error ? cause.message : String(cause)}`;
    } finally {
      noteStandbyProgress();
    }
    if (waitMs === 0) return;
    const pause = waitDeadline(readySetTimer, waitMs);
    try {
      await raceAbort(cohortAbort.signal, pause.promise);
    } finally {
      readyClearTimer(pause.handle);
    }
  }

  async function commitCancellation(
    opts: CancelRequestOpts,
  ): Promise<CancelCommitInfo> {
    const committing = commitCancelRequested({
      substrate: bindings.repoStore,
      repoId: bindings.workflowRunRepoId,
      ref: bindings.workflowRunRef,
      anchorRunId: bindings.anchorRunId,
      runId: opts.runId,
      origin: opts.origin,
      reason: opts.reason,
      at: opts.at,
      signAsPrincipal: bindings.signAsPrincipal,
    });
    cancellationCommits.add(committing);
    try {
      const result = await committing;
      return { commitSha: result.commitSha, seq: result.seq };
    } finally {
      cancellationCommits.delete(committing);
      noteStandbyProgress();
    }
  }

  // A drain deadline's cancellation. Like a requested one it calls off a
  // standby attempt, as the child that attempt would stop is the one that
  // applies it, and a child that stopped anyway is woken to apply it.
  function commitDrainCancellation(opts: CancelRequestOpts): Promise<void> {
    const committing = (async () => {
      const attempt = standbyAttempt;
      if (attempt !== null) {
        abandonStandby(attempt, "the drain deadline passed");
        await attempt.settled;
      }
      await commitCancellation(opts);
      if (state.phase === "standby") {
        void wakeFromStandby(CANCELLATION_WAKE).catch((cause: unknown) => {
          logger.error`waking a child in standby for a drain cancellation failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
      }
    })();
    drainCancellations.add(committing);
    void committing.then(
      () => drainCancellations.delete(committing),
      () => drainCancellations.delete(committing),
    );
    return committing;
  }

  async function requestCancel(
    opts: CancelRequestOpts,
  ): Promise<CancelCommitInfo> {
    const attempt = standbyAttempt;
    if (attempt !== null) {
      abandonStandby(attempt, "a cancellation was requested");
      await attempt.settled;
    }
    // A wake in progress has no child to ask yet; the woken one is.
    if (waking !== null) await waking;
    if (
      state.phase === "stopping" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    ) {
      throw new Error("Cannot cancel a stopped workflow supervisor");
    }
    const cohort = state;
    if (cohort.phase === "standby") {
      // A child in standby cannot settle the run; the respawned one applies the
      // committed cancellation when it resumes.
      const committed = await commitCancellation(opts);
      void wakeFromStandby(CANCELLATION_WAKE).catch((cause: unknown) => {
        logger.error`waking a child in standby for a cancellation failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
      return committed;
    }
    if (
      cohort.phase !== "starting" &&
      cohort.phase !== "running" &&
      cohort.phase !== "recycling"
    )
      return commitCancellation(opts);
    const sender = cohort.child.controlSender;

    const requestId = `cancel-${String((cancellationSeq += 1))}`;
    const prepared = Promise.withResolvers<string | undefined>();
    cohort.child.pendingCancellations.set(requestId, prepared.resolve);
    try {
      await sender.send({
        type: "cancel.prepare",
        data: { requestId, runId: opts.runId, reason: opts.reason },
      });
      const error = await prepared.promise;
      if (error !== undefined) throw new Error(error);
      cohort.child.cohortAbort.signal.throwIfAborted();
      if (activeCohort()?.child !== cohort.child)
        throw new Error("Cancellation's workflow child was replaced");
      const result = await commitCancellation(opts);
      await sender
        .send({ type: "cancel.committed", data: { requestId } })
        .catch((cause: unknown) => {
          logger.warn`CancelRequested committed for ${opts.runId}, but the child wakeup failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
      return result;
    } catch (cause) {
      await sender
        .send({
          type: "cancel.committed",
          data: {
            requestId,
            error: cause instanceof Error ? cause.message : String(cause),
          },
        })
        .catch(() => undefined);
      throw cause;
    } finally {
      cohort.child.pendingCancellations.delete(requestId);
      noteStandbyProgress();
    }
  }

  async function shutdown(): Promise<void> {
    await shutdownInternal({ reason: "shutdown requested" });
  }

  type ShutdownOptions = {
    reason: string;
    // Defaults to `stopped`; the crash-loop latch passes `crash-looping`.
    terminalPhase?: "stopped" | "crash-looping";
    // The supervisor stopping itself rather than the host calling
    // `shutdown()`. Gates `onSelfTerminate`; both can land in `stopped`, so
    // the phase cannot say.
    selfTerminated?: boolean;
    // A durable record of the teardown, written once the child has exited and
    // the writers shutdown owns have settled, and before shutdown resolves or
    // reports a self-termination. A host that finds the supervisor gone reads
    // history that already holds it.
    terminalCommit?: () => Promise<void>;
  };

  function shutdownInternal(opts: ShutdownOptions): Promise<void> {
    if (shutdownPromise !== null) return shutdownPromise;
    if (state.phase === "idle" && pendingSpawn !== null) {
      pendingSpawn.cancelled = true;
      pendingSpawn.cancel.resolve(undefined);
      return pendingSpawn.done.promise;
    }
    if (
      state.phase === "idle" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    )
      return Promise.resolve();
    // Publish the completion before teardown can call back into the supervisor.
    const completion = Promise.withResolvers<undefined>();
    shutdownPromise = completion.promise;
    void performShutdown(opts).then(
      () => completion.resolve(undefined),
      completion.reject,
    );
    return shutdownPromise;
  }

  async function performShutdown(opts: ShutdownOptions): Promise<void> {
    const prior = state;
    state = { phase: "stopping" };
    // The child's cohort, if any, and what the deployment holds either way: a
    // restored standby holds the mail subscription and boot recovery alone.
    const cohort =
      prior.phase === "starting" ||
      prior.phase === "running" ||
      prior.phase === "recycling" ||
      (prior.phase === "standby" && !prior.restored)
        ? prior
        : null;
    const held = cohort ?? (prior.phase === "standby" ? prior : null);
    // Waited for below, so a stop it already made is recorded before
    // shutdown resolves.
    const abandonedAttempt = standbyAttempt;
    if (abandonedAttempt !== null) {
      abandonStandby(
        abandonedAttempt,
        "the workflow supervisor is shutting down",
      );
    }
    // Waited for below, so a pause being recorded lands before shutdown
    // resolves.
    const pausing = inStandby?.pausing ?? null;
    if (inStandby !== null) {
      if (inStandby.wakeTimer !== null) readyClearTimer(inStandby.wakeTimer);
      inStandby = null;
    }
    for (const retry of ownedConsumeRetries) readyClearTimer(retry);
    ownedConsumeRetries.clear();
    // Teardown is total: with a child up it always kills it and reaches the
    // terminal phase, whichever step throws. The body runs in one `try`, and
    // `finally` requests the kill if the body never did. Steps that throw log
    // and go on: leaking the child or wedging in `stopping` is worse.
    const accumulatorsToDispose = [...drainAccumulators.values()];
    const childrenToStop = new Set(uninstalledChildren);
    if (cohort !== null) childrenToStop.add(cohort.child.handle);
    const childTerminations: Promise<void>[] = [];
    let killRequested = false;
    function killChildren(): void {
      if (killRequested) return;
      killRequested = true;
      // Escalate to SIGKILL: the child runs workflow code, which can trap
      // SIGTERM and would otherwise hold the forced stop open indefinitely.
      for (const handle of childrenToStop) {
        childTerminations.push(
          killChildHandle(handle, DEFAULT_KILL_TIMEOUT_MS, {
            setTimer: readySetTimer,
            clearTimer: readyClearTimer,
            logger,
          }).catch((cause: unknown) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.warn`child kill threw during shutdown: ${message}`;
          }),
        );
      }
    }
    try {
      stopDrainAccumulators("shutdown");
      if (cohort !== null) {
        cohort.child.cohortAbort.abort();
        settleChildAwaiters("shutdown", cohort.child);
        // Ends every minted iterator, unblocking the dispatch and drain waits.
        cohort.child.broadcaster.dispose();
        // So an idle loop wakes and sees the abort.
        wakeDispatch();
      }
      // A dispatch may be blocked writing to an unresponsive child. Killing
      // before awaiting its loop releases that pipe and the cancellation wait.
      killChildren();
      // An already-started signed append may finish after the child exits.
      // Own that write through teardown before the host releases its bindings.
      await Promise.allSettled([...cancellationCommits]);
      // So a pending escalation commit cannot fire against torn-down bindings.
      await Promise.all(
        accumulatorsToDispose.map((a) =>
          a.disposed().catch(() => {
            /* swallowed: each accumulator already logs its own failure. */
          }),
        ),
      );
      while (drainCancellations.size > 0) {
        bindings.onShutdownWait?.("cancellation");
        await Promise.allSettled([...drainCancellations]);
      }
      // Includes a loop a recycle has retired from `state`, so its last
      // consumption write lands before shutdown resolves. Each loop's own
      // logger surfaces its failure.
      await Promise.allSettled([...dispatchLoops]);
      if (held !== null && held.replayDone !== null) {
        // Otherwise a later boot can see a half-applied replay.
        await held.replayDone.catch(() => {
          /* the replay logs its own failure */
        });
      }
      if (held !== null && held.sweepDone !== null) {
        // Otherwise a fold commit can interleave with the next boot.
        await held.sweepDone.catch(() => {
          /* the sweep logs its own failures */
        });
      }
      if (abandonedAttempt !== null) {
        bindings.onShutdownWait?.("attempt");
        await abandonedAttempt.settled;
      }
      if (pausing !== null) {
        bindings.onShutdownWait?.("pause");
        // Its caller hears whether it was recorded.
        await pausing.catch(() => undefined);
      }
      if (respawnReplays.size > 0) {
        bindings.onShutdownWait?.("replay");
        await Promise.allSettled([...respawnReplays]);
      }
      // Own the detached writes last, so every write lands before shutdown
      // resolves: the child's, and the consumes the waits above can start. New
      // merges fail once stopping, so what remains is local I/O. A finishing
      // write can start a fold.
      while (detachedWrites.size > 0) {
        bindings.onShutdownWait?.("writes");
        await Promise.all([...detachedWrites]);
      }
      detachedWritesClosed = true;
      if (recyclePolicy !== null) {
        try {
          recyclePolicy.stop();
        } catch (cause) {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.warn`recycle policy stop threw during shutdown: ${message}`;
        }
        recyclePolicy = null;
      }
      clearStableRunResetTimer();
      // Each unblocked respawn re-checks the phase, already `stopping`.
      cancelRespawnBackoffWaits();
      // The kill in `finally` may record another pending exit; harmless, as
      // the phase is terminal and `spawn()` needs `idle`.
      pendingChildExit = null;
      spawnContext = null;
      if (held !== null) {
        if (held.mailUnsubscribe !== null) {
          try {
            held.mailUnsubscribe();
          } catch (cause) {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.warn`mail unsubscribe threw during shutdown: ${message}`;
          }
        }
        try {
          bindings.mailBus.unregisterAddress(bindings.deploymentMailAddress);
        } catch (cause) {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.warn`mail bus unregisterAddress threw: ${message}`;
        }
      }
    } finally {
      // Runs whatever happened above, so a throwing step can neither leak
      // the child nor wedge the supervisor in `stopping`.
      killChildren();
      await Promise.all(childTerminations);
      await Promise.all(
        [...childrenToStop].map((handle) =>
          handle.exited.catch(() => {
            /* A non-zero child exit is expected during shutdown. */
          }),
        ),
      );
      if (cohort !== null) {
        await cohort.child.eventPump.catch(() => {
          /* swallowed for the same reason as above. */
        });
      }
      state = { phase: opts.terminalPhase ?? "stopped" };
    }
    if (opts.terminalCommit !== undefined) {
      try {
        await opts.terminalCommit();
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`terminal commit failed; the deployment has no durable record of why it stopped (${opts.reason}): ${message}`;
      }
    }
    // A throwing sink must not escape a completed shutdown.
    if (opts.selfTerminated === true) {
      try {
        bindings.onSelfTerminate?.({
          phase: opts.terminalPhase ?? "stopped",
          reason: opts.reason,
        });
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`onSelfTerminate sink threw: ${message}`;
      }
    }
    logger.info`supervisor shutdown complete (${opts.reason})`;
  }

  async function drain(opts: DrainOpts): Promise<void> {
    await drainImpl(opts, { fromRecycle: false });
  }

  /**
   * `fromRecycle` admits `recycling` for the recycle's drain step, which runs
   * against the still-live control sender before the kill. Otherwise a drain
   * outside starting/running is a no-op rather than a throw, unlike
   * `deliverSignal`, so the host can call it unconditionally during shutdown.
   */
  async function drainImpl(
    opts: DrainOpts,
    ctx: { fromRecycle: boolean },
  ): Promise<void> {
    if (
      state.phase !== "running" &&
      state.phase !== "starting" &&
      !(ctx.fromRecycle && state.phase === "recycling")
    ) {
      return;
    }
    // No acknowledgement: the accumulators below keep the deadline.
    const child = state.child;
    await child.controlSender.send({
      type: "drain",
      data: { deadlineMs: opts.deadlineMs },
    });
    // A standby stop or a respawn during the send already dropped the drain
    // deadlines, and the child they were for is gone.
    if (activeCohort()?.child !== child) return;
    const cohortSource = perCohortTerminalSource(
      child.cohortAbort,
      child.broadcaster,
    );
    for (const [runId, run] of child.runs) {
      if (drainAccumulators.has(runId)) continue;
      // A run parked on input is not working, so it has no deadline to keep.
      if (run.inputCorrelationId !== null) continue;
      const accumulator = accumulatorFactory({
        runId,
        drainTimeoutMs,
        now: drainNow,
        setTimer: drainSetTimer,
        clearTimer: drainClearTimer,
        commitCancel: (cancel) => commitDrainCancellation({ runId, ...cancel }),
        ...(cohortSource !== null ? { terminalEventSource: cohortSource } : {}),
      });
      drainAccumulators.set(runId, accumulator);
      accumulator.start();
    }
  }

  async function recycle(opts: RecycleOpts): Promise<RecycleAttempt> {
    if (respawnInProgress) {
      throw new Error("supervisor: recycle already in progress");
    }
    if (state.phase !== "running") {
      throw new Error(
        `supervisor: recycle called in phase ${state.phase}; expected running`,
      );
    }
    if (spawnContext === null) {
      throw new Error(
        "supervisor: recycle called without a spawn context; spawn() must complete first",
      );
    }
    // Checked here, not in `runRespawn`, because a double recycle must throw.
    // `runRespawn` sets the latch with no await after this check.
    return runRespawn({
      origin: opts.origin ?? "operator",
      reason: opts.reason,
      prior: state,
      priorContext: spawnContext,
      drain: async (deadlineMs) => {
        await drainImpl({ deadlineMs }, { fromRecycle: true });
      },
    });
  }

  // `setTimeout` fires at once past this many ms, so a far wake is re-armed.
  const MAX_TIMER_MS = 2_147_483_647;

  function noteStandbyProgress(): void {
    const attempt = standbyAttempt;
    if (attempt === null) return;
    const reached = attempt.progress;
    attempt.progress = Promise.withResolvers<undefined>();
    reached.resolve(undefined);
  }

  function abandonStandby(attempt: StandbyAttempt, reason: string): void {
    if (!attempt.abandon.signal.aborted) {
      attempt.abandon.abort(new StandbyAbandonedError(reason));
    }
  }

  // Why neither a standby attempt nor an idle check can start, if none can.
  function standbyUnavailable(): StandbyRefusedError | null {
    if (
      state.phase === "idle" ||
      state.phase === "stopping" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    ) {
      return new StandbyRefusedError(`the workflow child is ${state.phase}`);
    }
    // A child being woken is past the standby attempt it had.
    if (waking !== null || respawnInProgress) {
      return new StandbyDeferredError("the workflow child is restarting");
    }
    return null;
  }

  function enterStandby(opts?: {
    minQuietMs?: number;
    pause?: boolean;
  }): Promise<StandbyOutcome> {
    const minQuietMs = opts?.minQuietMs;
    const pause = opts?.pause === true;
    const unavailable = standbyUnavailable();
    if (unavailable !== null) return Promise.reject(unavailable);
    // An attempt still settling answers for itself, even once the child it
    // stopped is recorded.
    if (standbyAttempt !== null) {
      // An abandoned attempt refuses with its own reason, which is not this
      // request's; asked again once it settles, a fresh attempt starts.
      if (standbyAttempt.abandon.signal.aborted) {
        return Promise.reject(
          new StandbyDeferredError(
            "an abandoned standby attempt is still settling",
          ),
        );
      }
      // Once the stop has begun, every caller shares the same standby. A
      // pause the stop has already recorded without marks it afterwards.
      if (state.phase === "standby") {
        if (pause) standbyAttempt.pause = true;
        return standbyAttempt.outcome;
      }
      // An explicit standby calls off a conditional attempt before the stop
      // begins and defers until it settles, so only one cancellable attempt
      // runs at a time and the caller retries cleanly.
      if (minQuietMs === undefined && standbyAttempt.minQuietMs !== undefined) {
        abandonStandby(standbyAttempt, "superseded by a standby request");
        return Promise.reject(
          new StandbyDeferredError(
            "a conditional standby attempt is still settling",
          ),
        );
      }
      // A conditional attempt shares only one with its own threshold: an
      // explicit standby or a shorter threshold would stop the child too
      // early, and a longer one could refuse it wrongly.
      if (
        minQuietMs !== undefined &&
        minQuietMs !== standbyAttempt.minQuietMs
      ) {
        return Promise.reject(
          new StandbyDeferredError(
            standbyAttempt.minQuietMs === undefined
              ? "a standby request is already in progress"
              : "a conditional standby attempt with another threshold is already in progress",
          ),
        );
      }
      if (pause) standbyAttempt.pause = true;
      return standbyAttempt.outcome;
    }
    if (state.phase === "standby" && inStandby !== null) {
      return Promise.resolve(inStandby.outcome);
    }
    // A child that exited is replaced once its respawn backoff passes.
    if (state.phase !== "running" || state.child.exited) {
      return Promise.reject(
        new StandbyDeferredError("the workflow child is restarting"),
      );
    }
    const done = Promise.withResolvers<StandbyOutcome>();
    const attempt: StandbyAttempt = {
      child: state.child,
      abandon: new AbortController(),
      outcome: done.promise,
      settled: done.promise.then(
        () => undefined,
        () => undefined,
      ),
      progress: Promise.withResolvers<undefined>(),
      frozen: null,
      fence: null,
      wakeIfStopped: false,
      correlations: null,
      ...(minQuietMs !== undefined ? { minQuietMs } : {}),
      pause,
    };
    standbyAttempt = attempt;
    idleCheck?.abandon.abort(
      new StandbyDeferredError("a standby attempt superseded the idle check"),
    );
    void (async () => {
      let outcome: StandbyOutcome | undefined;
      let failure: unknown;
      try {
        outcome = await runStandbyAttempt(attempt);
      } catch (cause) {
        failure = cause;
      }
      // Cleared before the outcome settles, so the dispatch loop that wakes
      // on it sees no standby attempt.
      if (standbyAttempt === attempt) standbyAttempt = null;
      wakeDispatch();
      if (outcome !== undefined) done.resolve(outcome);
      else done.reject(failure);
    })();
    return done.promise;
  }

  function checkIdle(minQuietMs: number): Promise<void> {
    const unavailable = standbyUnavailable();
    if (unavailable !== null) return Promise.reject(unavailable);
    if (standbyAttempt !== null) {
      return Promise.reject(
        new StandbyDeferredError("a standby attempt is in progress"),
      );
    }
    if (state.phase === "standby" && inStandby !== null) {
      return Promise.resolve();
    }
    if (state.phase !== "running" || state.child.exited) {
      return Promise.reject(
        new StandbyDeferredError("the workflow child is restarting"),
      );
    }
    if (idleCheck !== null) {
      return idleCheck.minQuietMs === minQuietMs
        ? idleCheck.done
        : Promise.reject(
            new StandbyDeferredError("another idle check is in progress"),
          );
    }
    const { child } = state;
    const abandon = new AbortController();
    const done = refuseUnlessIdle(
      { child, abandon, minQuietMs },
      deriveWorkflowRunId(bindings.deploymentMailAddress),
      minQuietMs,
    ).finally(() => {
      if (idleCheck?.abandon === abandon) idleCheck = null;
    });
    idleCheck = { abandon, minQuietMs, done };
    return done;
  }

  function abandonCurrentStandby(reason: string): void {
    if (standbyAttempt === null) return;
    standbyAttempt.wakeIfStopped = true;
    abandonStandby(standbyAttempt, reason);
  }

  // Turns the standby the child is in into a pause: from here only the Hub's
  // wake or a cancellation runs the child again. Where the host records
  // standbys, the mark is durable before this returns, also for a repeated
  // pause, so a restart keeps the pause. A child that runs again first puts
  // the pause off, as work after it went quiet does, so the caller asks again.
  async function holdStandby(): Promise<void> {
    const held = inStandby;
    if (state.phase !== "standby" || held === null || waking !== null) {
      throw new StandbyDeferredError(
        "the workflow child ran again before the pause took hold",
      );
    }
    if (held.pausing !== null) return held.pausing;
    if (held.paused) return;
    const record = bindings.recordStandby;
    const standby = held.recorded;
    if (record !== undefined && standby === null) {
      throw new StandbyRefusedError(
        "the standby the pause would mark was not recorded",
      );
    }
    held.paused = true;
    if (held.wakeTimer !== null) {
      readyClearTimer(held.wakeTimer);
      held.wakeTimer = null;
    }
    if (record === undefined || standby === null) return;
    const pausing = (async () => {
      try {
        const recorded: RecordedStandby = { ...standby, paused: true };
        await record(recorded);
        held.recorded = recorded;
      } catch (cause) {
        held.paused = false;
        // The Hub hears the child is awake, and a wake the pause held back
        // while it was written would otherwise be lost.
        if (inStandby === held && state.phase === "standby") {
          void wakeFromStandby("a pause that was not recorded").catch(
            (wakeCause: unknown) => {
              logger.error`waking a child whose pause was not recorded failed: ${wakeCause instanceof Error ? wakeCause.message : String(wakeCause)}`;
            },
          );
        }
        throw new StandbyRefusedError(
          `the pause could not be recorded: ${cause instanceof Error ? cause.message : String(cause)}`,
          { cause },
        );
      }
      // A wake, a cancellation or a shutdown that came while the pause was
      // written ended the standby it marks. Checked here, so a pause that
      // joined the write hears it too.
      if (inStandby !== held || state.phase !== "standby" || waking !== null) {
        throw new StandbyDeferredError(
          "the workflow child left standby before the pause took hold",
        );
      }
    })();
    held.pausing = pausing;
    try {
      await pausing;
    } finally {
      held.pausing = null;
    }
  }

  function isPaused(): boolean {
    return (
      state.phase === "standby" && waking === null && inStandby?.paused === true
    );
  }

  async function wake(): Promise<void> {
    const attempt = standbyAttempt;
    if (attempt !== null) {
      abandonStandby(attempt, "the deployment was woken");
      await attempt.settled;
    }
    // A standby attempt past its final check stops the child anyway.
    await wakeFromStandby(REQUESTED_WAKE);
  }

  async function runStandbyAttempt(
    attempt: StandbyAttempt,
  ): Promise<StandbyOutcome> {
    const runId = deriveWorkflowRunId(bindings.deploymentMailAddress);
    try {
      if (attempt.minQuietMs !== undefined) {
        return await stopChildIfIdle(attempt, runId, attempt.minQuietMs);
      }
      for (;;) {
        await untilStandbyQuiet(attempt);
        // Wait for the child to report it is quiet while it still takes input.
        const idle = await askChildQuiet(attempt, runId);
        if (!idle.quiet) continue;
        const outcome = await stopChildIfQuiet(attempt, runId);
        if (outcome !== null) return outcome;
      }
    } catch (cause) {
      releaseStandbyFence(attempt);
      throw cause;
    }
  }

  // Conditional standby attempt: refuses unless idle, without waiting for work
  // or freezing input, and only then freezes input for the bounded final quiet
  // check and stop.
  async function stopChildIfIdle(
    attempt: StandbyAttempt,
    runId: string,
    minQuietMs: number,
  ): Promise<StandbyOutcome> {
    await refuseUnlessIdle(attempt, runId, minQuietMs);
    const outcome = await stopChildIfQuiet(attempt, runId, minQuietMs);
    if (outcome === null) {
      throw new StandbyNotIdleError(
        0,
        "the deployment worked again before it could be stopped",
      );
    }
    return outcome;
  }

  // The check before a conditional attempt, and all of an idle check. Stops
  // and holds back nothing.
  async function refuseUnlessIdle(
    check: QuietCheck,
    runId: string,
    minQuietMs: number,
  ): Promise<void> {
    currentStandbyCohort(check);
    // A queued fold is work still to do, even for a conditional attempt that
    // would start it in its final check: the deployment is not idle until the
    // fold lands.
    if (!isStandbyQuiet() || queuedFolds.length > 0) {
      throw new StandbyNotIdleError(0, "the deployment is busy");
    }
    refuseForHeldMail(check);
    const deadline = waitDeadline(readySetTimer, QUIET_CHECK_WATCHDOG_MS);
    try {
      const first = await askChildQuiet(check, runId, {
        deadline: deadline.promise,
        probe: true,
      });
      if (!first.quiet) {
        throw new StandbyNotIdleError(
          0,
          "the workflow child is working or did not answer in time",
        );
      }
      if (first.quietForMs < minQuietMs) {
        throw new StandbyNotIdleError(first.quietForMs);
      }
      refuseForNearTimer(first.wakeAt, minQuietMs);
    } finally {
      readyClearTimer(deadline.handle);
    }
    await refuseForInboxMail(check);
    currentStandbyCohort(check);
  }

  // A child stopped for a timer due within `minQuietMs` would wake again
  // before it stayed stopped as long as its runs had to wait, so the restart
  // would cost more than the standby saves.
  function refuseForNearTimer(
    wakeAt: string | undefined,
    minQuietMs: number,
  ): void {
    if (wakeAt !== undefined && Date.parse(wakeAt) - drainNow() < minQuietMs) {
      throw new StandbyNotIdleError(
        0,
        "its next timer is due sooner than its runs have to wait",
      );
    }
  }

  // Mail the dispatch cannot hand over yet, such as mail behind a run that
  // waits on an approval or a signal. Nothing would wake a stopped child for
  // mail the dispatch took that the child has not committed.
  function refuseForHeldMail(attempt: QuietCheck): void {
    const fail = (message: string): never => {
      throw attempt.minQuietMs !== undefined
        ? new StandbyNotIdleError(0, message)
        : new StandbyRefusedError(message);
    };
    const child = stateChild();
    if (child !== null && mailLedger.holdsUntaken(child)) {
      fail("mail the dispatch took is still waiting for the child");
    }
    const failed = failedDispatchMail();
    if (failed !== null) fail(failed);
    if (replayLeftMail) {
      fail(
        "mail a failed replay left waits in processing/ for the child to restart",
      );
    }
  }

  // Mail a failed dispatch left in processing/, which the dispatch puts back in
  // the inbox, or rejects, after its backoff.
  function failedDispatchMail(): string | null {
    return mailLedger.hasFailedMail()
      ? "mail a failed dispatch left in processing/ is not back in the inbox or with its run yet"
      : null;
  }

  // The final check, with dispatch and signals held back: stop the child if it
  // and the supervisor are still quiet, or return null when either works
  // again. With `minQuietMs`, throws `StandbyNotIdleError` when the child has
  // not been quiet that long or a timer is due within it.
  async function stopChildIfQuiet(
    attempt: StandbyAttempt,
    runId: string,
    minQuietMs?: number,
  ): Promise<StandbyOutcome | null> {
    freezeStandby(attempt);
    const deadline = waitDeadline(readySetTimer, QUIET_CHECK_WATCHDOG_MS);
    try {
      if (!(await untilStandbyQuiet(attempt, deadline.promise))) return null;
      const final = await askChildQuiet(attempt, runId, {
        deadline: deadline.promise,
      });
      if (!final.quiet) return null;
      if (minQuietMs !== undefined) {
        if (final.quietForMs < minQuietMs) {
          throw new StandbyNotIdleError(final.quietForMs);
        }
        refuseForNearTimer(final.wakeAt, minQuietMs);
      }
      attempt.fence = [];
      if (
        !(await untilDetachedWritesLand(deadline.promise)) ||
        attempt.child.writes !== final.writes ||
        !isStandbyQuiet()
      ) {
        releaseStandbyFence(attempt);
        return null;
      }
      return await stopChildForStandby(
        attempt,
        final.wakeAt === undefined ? {} : { wakeAt: final.wakeAt },
      );
    } finally {
      readyClearTimer(deadline.handle);
      thawStandby(attempt);
    }
  }

  // Hold dispatch and signals back for a standby attempt's final check.
  function freezeStandby(attempt: StandbyAttempt): void {
    if (attempt.frozen === null) {
      attempt.frozen = Promise.withResolvers<undefined>();
    }
  }

  function thawStandby(attempt: StandbyAttempt): void {
    const frozen = attempt.frozen;
    attempt.frozen = null;
    frozen?.resolve(undefined);
  }

  // Whether the supervisor went quiet, which `deadline` can cut short.
  async function untilStandbyQuiet(
    attempt: StandbyAttempt,
    deadline?: Promise<void>,
  ): Promise<boolean> {
    const expired = deadline?.then(() => false as const);
    for (;;) {
      const progress = attempt.progress.promise;
      currentStandbyCohort(attempt);
      // The final check comes only once the child reports every run quiet,
      // so no fold can delay a park, even one a waiting dispatch waits on.
      if (attempt.frozen !== null) startQueuedFolds();
      if (isStandbyQuiet()) return true;
      bindings.onStandbyWait?.("standby");
      const going = await Promise.race([
        untilStandbyProgress(attempt, progress).then(() => true as const),
        ...(expired === undefined ? [] : [expired]),
      ]);
      if (!going) return false;
    }
  }

  async function untilDetachedWritesLand(
    deadline: Promise<void>,
  ): Promise<boolean> {
    const expired = deadline.then(() => false as const);
    while (detachedWrites.size > 0) {
      const landed = await Promise.race([
        Promise.all([...detachedWrites]).then(() => true as const),
        expired,
      ]);
      if (!landed) return false;
    }
    return true;
  }

  // Ask the child whether every run only waits on input from outside. Without
  // `now` the child answers once it is. With it, the child answers at once, a
  // child that does not answer by `deadline` counts as working, and only such
  // a check can be a probe. The child answers only the latest check, so this
  // is the one sender and one standby attempt or idle check asks at a time.
  async function askChildQuiet(
    attempt: QuietCheck,
    runId: string,
    now?: { readonly deadline: Promise<void>; readonly probe?: true },
  ): Promise<
    | { quiet: true; quietForMs: number; wakeAt?: string; writes: number }
    | { quiet: false; writes: number }
  > {
    const cohort = currentStandbyCohort(attempt);
    const requestId = `quiet-${String((quietQuerySeq += 1))}`;
    const answered = new Promise<QuietAnswer | null>((resolve) => {
      cohort.child.pendingQuietQueries.set(requestId, resolve);
    });
    const deadline = now?.deadline;
    const wait = now === undefined;
    try {
      // A send fails only once the child is going away. A wedged child can
      // block it instead, which the abandon and the deadline must still end.
      const sent = cohort.child.controlSender
        .send({
          type: "quiet.request",
          data: {
            requestId,
            runId,
            wait,
            ...(now?.probe === true ? { probe: true as const } : {}),
          },
        })
        .catch((cause: unknown) => {
          throw new StandbyDeferredError(
            `the workflow child could not be asked whether it is quiet: ${cause instanceof Error ? cause.message : String(cause)}`,
            { cause },
          );
        });
      const answer = await raceAbort(
        attempt.abandon.signal,
        Promise.race([
          answered,
          sent.then(() => answered),
          ...(deadline === undefined
            ? []
            : [deadline.then(() => "late" as const)]),
        ]),
      );
      currentStandbyCohort(attempt);
      if (answer === undefined || answer === "late") {
        return { quiet: false, writes: attempt.child.writes };
      }
      if (answer === null) {
        throw new StandbyDeferredError(
          "the workflow child restarted while entering standby",
        );
      }
      if ("ended" in answer) {
        if (attempt.minQuietMs !== undefined) {
          throw new StandbyNotIdleError(0, "the workflow run has ended");
        }
        throw new StandbyRefusedError("the workflow run has ended");
      }
      if (!answer.quiet && answer.error !== undefined) {
        throw new StandbyRefusedError(
          `the workflow child could not check that it is quiet: ${answer.error}`,
        );
      }
      return answer;
    } finally {
      cohort.child.pendingQuietQueries.delete(requestId);
    }
  }

  // The cohort a standby attempt or idle check is for, or a refusal when it
  // has been abandoned or the child it was for is gone.
  function currentStandbyCohort(
    attempt: QuietCheck,
  ): Extract<SupervisorState, { phase: "running" }> {
    attempt.abandon.signal.throwIfAborted();
    if (
      state.phase !== "running" ||
      currentChild !== attempt.child ||
      attempt.child.exited
    ) {
      throw new StandbyDeferredError(
        "the workflow child restarted while entering standby",
      );
    }
    return state;
  }

  // Nothing the supervisor drives for the child is in flight.
  function isStandbyQuiet(): boolean {
    const child = stateChild();
    return (
      dispatchIdle() &&
      // A frozen attempt's final check starts the queued folds.
      (standbyAttempt?.frozen === null || queuedFolds.length === 0) &&
      detachedWrites.size === 0 &&
      (child === null || child.pendingCancellations.size === 0) &&
      cancellationCommits.size === 0 &&
      deliveringSignals === 0 &&
      (child === null || child.inputCommits.size === 0) &&
      !processingReplayPending
    );
  }

  async function untilStandbyProgress(
    attempt: StandbyAttempt,
    progress: Promise<undefined>,
  ): Promise<void> {
    await raceAbort(attempt.abandon.signal, progress);
    attempt.abandon.signal.throwIfAborted();
  }

  // Apply the writes the fence held, in the order the child sent them. A child
  // that exited never has them land, as a completed stop drops them.
  function releaseStandbyFence(attempt: StandbyAttempt): void {
    const held = attempt.fence;
    attempt.fence = null;
    if (held === null || attempt.child.exited) return;
    for (const request of held) {
      ownDetachedWrite(
        handleSubstrateWriteRequest(attempt.child, request).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`handler of a ${request.kind} write the standby fence held crashed: ${message}`;
        }),
      );
    }
  }

  function inboxHoldsMail(): Promise<boolean> {
    return inboxPrimitives.hasInboxEntries(
      bindings.repoStore,
      inboxWritePrincipal,
      bindings.workflowRunRepoId,
      bindings.deploymentMailAddress,
    );
  }

  // Mail still in the inbox would wake the child as soon as it stopped.
  async function refuseForInboxMail(attempt: QuietCheck): Promise<void> {
    const mailQueued = await inboxHoldsMail().catch((cause: unknown) => {
      throw new StandbyRefusedError(
        `the deployment's inbox could not be read: ${cause instanceof Error ? cause.message : String(cause)}`,
        { cause },
      );
    });
    if (mailQueued) {
      throw attempt.minQuietMs !== undefined
        ? new StandbyNotIdleError(
            0,
            "mail is waiting in the deployment's inbox",
          )
        : new StandbyRefusedError("mail is waiting in the deployment's inbox");
    }
  }

  async function stopChildForStandby(
    attempt: StandbyAttempt,
    outcome: StandbyOutcome,
  ): Promise<StandbyOutcome> {
    const cohort = currentStandbyCohort(attempt);
    const record = bindings.recordStandby;
    // Read before the child reports its parks, so history written after the
    // read ends a standby restored from the record.
    let tip: string | null = null;
    if (record !== undefined) {
      try {
        tip = await readHistoryTip();
      } catch (cause) {
        throw new StandbyRefusedError(
          `the run's history could not be read: ${cause instanceof Error ? cause.message : String(cause)}`,
          { cause },
        );
      }
      currentStandbyCohort(attempt);
    }
    const correlations = await queryParkedCorrelations(cohort.child);
    currentStandbyCohort(attempt);
    if (correlations === "unreachable") {
      throw new StandbyDeferredError(
        "the workflow child could not be asked for the correlations it is parked on",
      );
    }
    // A stopped child's parks are registered again from this record alone, so
    // a child that does not report them keeps running.
    if (correlations === "timeout") {
      throw new StandbyRefusedError(
        "the workflow child did not report the correlations it is parked on",
      );
    }
    attempt.correlations = correlations;
    // A pause keeps the mail it finds for the wake: every respawn or restart
    // that ends a pause replays processing/, which puts mail no run took back
    // in the inbox. Mail a failed dispatch left is settled first, since the
    // replay would skip its backoff and a restart would forget its failed
    // tries. A pause can join while the inbox is read, so the plain
    // standby's refusal does not settle it.
    if (!attempt.pause) {
      refuseForHeldMail(attempt);
      await refuseForInboxMail(attempt).catch((cause: unknown) => {
        if (!attempt.pause) throw cause;
      });
    }
    if (attempt.pause) {
      const failed = failedDispatchMail();
      if (failed !== null) throw new StandbyDeferredError(failed);
    }
    const live = currentStandbyCohort(attempt);
    // From here the child's exit is planned, not a crash.
    state = { ...live, phase: "standby", restored: false };
    stopRecyclePolicy();
    // A drain deadline does not carry across standby, as it does not across
    // a recycle. One that already passed wakes the child for its cancel.
    stopDrainAccumulators("standby");
    const exited = live.child.handle.exited.then(
      () => true,
      () => true,
    );
    // Not awaited: a wedged child can block the send, and the kill must not
    // wait for it.
    void live.child.controlSender
      .send({ type: "shutdown", data: { reason: "standby" } })
      .catch((cause: unknown) => {
        logger.warn`sending shutdown to the child in standby failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    const deadline = waitDeadline(readySetTimer, DEFAULT_KILL_TIMEOUT_MS);
    const stopped = await Promise.race([
      exited,
      deadline.promise.then(() => false),
    ]);
    readyClearTimer(deadline.handle);
    if (!stopped) {
      await killChildHandle(live.child.handle, DEFAULT_KILL_TIMEOUT_MS, {
        setTimer: readySetTimer,
        clearTimer: readyClearTimer,
        logger,
      }).catch((cause: unknown) => {
        logger.warn`killing the child in standby failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    }
    await live.child.eventPump.catch(() => {
      /* the child is gone; its event channel ending is expected */
    });
    live.child.cohortAbort.abort();
    settleChildAwaiters("standby", live.child);
    if (pendingChildExit?.child === attempt.child) {
      pendingChildExit = null;
    }
    // The stopped child's held writes never land. A child that wrote after it
    // reported quiet was working again, so it is woken for that work, and a
    // pause waits for it to finish.
    const wroteAfterQuiet = attempt.fence !== null && attempt.fence.length > 0;
    attempt.fence = null;
    const paused = attempt.pause && !wroteAfterQuiet;
    // Inputs wait for the attempt to settle, so the host records the child as
    // it stopped.
    let recorded: RecordedStandby | null = null;
    if (record !== undefined) {
      try {
        if (verifiedDefinition === null) {
          throw new Error("no child has reported a verified definition");
        }
        recorded = {
          parked: correlations,
          ...(outcome.wakeAt !== undefined ? { wakeAt: outcome.wakeAt } : {}),
          tip,
          definition: verifiedDefinition,
          ...(paused ? { paused: true as const } : {}),
        };
        await record(recorded);
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        if (state.phase === "standby") {
          inStandby = {
            correlations,
            outcome,
            wakeTimer: null,
            recorded: null,
            paused: false,
            pausing: null,
          };
          void wakeFromStandby("a standby that was not recorded").catch(
            (wakeCause: unknown) => {
              logger.error`waking a child whose standby was not recorded failed: ${wakeCause instanceof Error ? wakeCause.message : String(wakeCause)}`;
            },
          );
        }
        throw new StandbyRefusedError(
          `the standby could not be recorded: ${message}`,
          { cause },
        );
      }
    }
    // Only a shutdown moves the state on before the attempt settles.
    if (state.phase !== "standby") {
      throw new StandbyAbandonedError(
        "the workflow supervisor shut down while entering standby",
      );
    }
    const entered = {
      correlations,
      outcome,
      wakeTimer:
        outcome.wakeAt === undefined || paused
          ? null
          : armStandbyWakeTimer(outcome.wakeAt),
      recorded,
      paused,
      pausing: null,
    };
    inStandby = entered;
    // Mail enqueued after the check before the stop waits in the inbox; mail
    // enqueued after this read finds the child in standby and wakes it. A
    // pause keeps it for its wake, also one that joins after the stop recorded
    // the standby, while the inbox is read too: `holdStandby` marks that one.
    const mailWaiting =
      !attempt.pause &&
      (await inboxHoldsMail().catch((cause: unknown) => {
        logger.error`reading the inbox of the child in standby failed; waking it in case mail waits there: ${cause instanceof Error ? cause.message : String(cause)}`;
        return true;
      })) &&
      !attempt.pause;
    if (mailWaiting) {
      void wakeFromStandby("mail").catch((cause: unknown) => {
        logger.error`waking a child in standby for mail waiting in its inbox failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    } else if (wroteAfterQuiet) {
      void wakeFromStandby("work it began after it went quiet").catch(
        (cause: unknown) => {
          logger.error`waking a child in standby for its interrupted work failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        },
      );
    }
    // Abandoned too late to keep the child running. A cancellation or a wake
    // runs the child again itself, and a shutdown keeps it stopped.
    if (attempt.abandon.signal.aborted) {
      if (attempt.wakeIfStopped) {
        // The pause it recorded is called off with it. A pause asked again
        // before this wake starts marks the child again and keeps it stopped.
        entered.paused = false;
        void wakeFromStandby("an abandoned standby attempt").catch(
          (cause: unknown) => {
            logger.error`waking a child whose standby was abandoned failed: ${cause instanceof Error ? cause.message : String(cause)}`;
          },
        );
      }
      attempt.abandon.signal.throwIfAborted();
    }
    if (attempt.pause && wroteAfterQuiet) {
      throw new StandbyDeferredError(
        "the workflow child began work after it went quiet, so the pause waits for it to finish",
      );
    }
    return outcome;
  }

  function armStandbyWakeTimer(wakeAt: string): unknown {
    const delay = Math.max(0, Date.parse(wakeAt) - drainNow());
    return readySetTimer(
      () => {
        if (state.phase !== "standby" || inStandby === null) return;
        if (delay > MAX_TIMER_MS) {
          inStandby.wakeTimer = armStandbyWakeTimer(wakeAt);
          return;
        }
        void wakeFromStandby("timer").catch((cause: unknown) => {
          logger.error`waking a child in standby for its timer failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
      },
      Math.min(delay, MAX_TIMER_MS),
    );
  }

  // Respawn a child in standby through the recycle path: its drain and kill
  // steps have nothing left to do, and the respawn and cohort install are the
  // ones a recycle runs.
  async function wakeFromStandby(reason: string): Promise<void> {
    // A standby attempt still stopping the child finishes first.
    const attempt = standbyAttempt;
    if (attempt !== null) {
      bindings.onStandbyWait?.("attempt");
      await attempt.settled;
    }
    // The respawned child applies a cancellation from its log, so one being
    // committed lands first, as does a drain deadline's that waits on the
    // standby attempt it called off.
    while (cancellationCommits.size > 0 || drainCancellations.size > 0) {
      bindings.onStandbyWait?.("cancellation");
      await Promise.allSettled([...cancellationCommits, ...drainCancellations]);
    }
    if (waking !== null) return waking;
    if (state.phase !== "standby") return;
    // Input that reaches a paused child waits for the wake that ends the pause.
    if (inStandby?.paused === true && !WAKES_A_PAUSED_CHILD.has(reason)) {
      logger.info`a paused workflow child stays stopped: ${reason} does not wake it`;
      return;
    }
    const prior = state;
    const priorContext = spawnContext;
    if (priorContext === null) {
      throw new Error("a workflow supervisor in standby has no spawn context");
    }
    if (inStandby !== null && inStandby.wakeTimer !== null) {
      readyClearTimer(inStandby.wakeTimer);
    }
    const woken = runRespawn({
      origin: "wake",
      reason,
      prior,
      priorContext,
      drain: async () => undefined,
    }).then(() => {
      // A shutdown that began during the respawn left the child uninstalled.
      if (state.phase === "stopping" || state.phase === "stopped") {
        throw new Error(
          "the workflow supervisor shut down before the woken child ran",
        );
      }
      inStandby = null;
      // A stop and wake are planned, so the woken child can still earn back a
      // backoff that a crash raised.
      if (respawnBackoffMs !== respawnBackoffInitialMs) {
        armStableRunResetTimer();
      }
      try {
        bindings.onWake?.({ reason, requested: reason === REQUESTED_WAKE });
      } catch (cause) {
        logger.error`onWake sink threw: ${cause instanceof Error ? cause.message : String(cause)}`;
      }
    });
    waking = woken.finally(() => {
      waking = null;
    });
    return waking;
  }

  // A respawn is starting the next child. A restored standby's wake does so
  // from `standby`.
  function respawning(): boolean {
    return (
      state.phase === "recycling" ||
      (state.phase === "standby" && respawnInProgress)
    );
  }

  /**
   * The drain/kill/replay/respawn/install driver for a recycle, a crash
   * respawn and a standby wake; the last two pass a no-op drain since their
   * child is already dead. A restored standby has no cohort: it stays in
   * `standby` until its first child is installed, and replays only mail a
   * failed boot replay left.
   */
  async function runRespawn(args: {
    origin: RecycleOrigin;
    reason: string;
    prior: Extract<SupervisorState, { phase: "running" | "standby" }>;
    priorContext: SpawnContext;
    drain: (deadlineMs: number) => Promise<void>;
  }): Promise<RecycleAttempt> {
    // Before any await, so the caller's check and this set cannot be split.
    respawnInProgress = true;
    const { origin, reason, prior, priorContext, drain } = args;
    const cohort = prior.phase === "standby" && prior.restored ? null : prior;
    // The prior cohort is aborted between drain and kill
    // (`abortPriorCohort`): earlier would starve drain accumulators of
    // terminal events, later would race the dispatch loop against a sender
    // about to disappear.
    const priorDispatchLoop = cohort === null ? null : cohort.dispatchLoop;
    if (cohort !== null) {
      state = {
        phase: "recycling",
        child: cohort.child,
        onInferenceEvent: cohort.onInferenceEvent,
        mailUnsubscribe: cohort.mailUnsubscribe,
        dispatchLoop: null,
        replayDone: null,
        sweepDone: cohort.sweepDone,
      };
    }
    let attempt: RecycleAttempt;
    try {
      attempt = await triggerRecycle(
        {
          bindings: {
            ...bindings,
            subprocessSpawner: (spawnArgs) => {
              if (!respawning()) {
                throw new Error(
                  `Cannot spawn a replacement in supervisor phase ${state.phase}`,
                );
              }
              const handle = bindings.subprocessSpawner(spawnArgs);
              uninstalledChildren.add(handle);
              const forgetExitedChild = () =>
                uninstalledChildren.delete(handle);
              void handle.exited.then(forgetExitedChild, forgetExitedChild);
              return handle;
            },
          },
          definitionHash: priorContext.definitionHash,
          onInferenceEvent: priorContext.onInferenceEvent,
          current: cohort === null ? null : cohort.child,
          drain,
          replayProcessingToInbox: async () => {
            // A boot replay still running would put back mail the replacement
            // takes. No child has run since a restored standby's boot replay,
            // so only mail a failed one left behind needs replaying.
            if (bootReplay !== null) {
              bindings.onRespawnWait?.("replay");
              const booted = await bootReplay;
              if (booted && prior.phase === "standby" && prior.restored) return;
            }
            // Mail a live run already took stays in processing/, as on spawn:
            // the resumed run carries on with it. Redelivered, its start mail
            // would reach it again as a new turn, and a turn it already has
            // would stall the dispatch on a re-park that never comes. The old
            // child is gone: its round-trips end, and the writes it asked for
            // settle before the scan.
            if (cohort !== null) settleChildAwaiters("recycle", cohort.child);
            // The old dispatch loop's last dequeue or put back would otherwise
            // move mail under the replay, and its mail records would outlive
            // the replay's decision on that mail.
            if (priorDispatchLoop !== null) {
              bindings.onRespawnWait?.("dispatch");
              await priorDispatchLoop.catch(() => {
                /* the loop logs its own failures */
              });
            }
            mailLedger.childGone();
            while (detachedWrites.size > 0) {
              bindings.onRespawnWait?.("writes");
              await Promise.all([...detachedWrites]);
            }
            // Shutdown waits for a replay that began before it; one after it
            // would write a repository its host may already have removed.
            if (!respawning()) {
              throw new Error("the workflow supervisor is shutting down");
            }
            const replay = (async () => {
              const { ownedIdentities } = await scanRunsForBoot(
                bindings.repoStore,
                supervisorPrincipal,
                bindings.workflowRunRepoId,
                bindings.workflowRunRef,
                { runId: deriveWorkflowRunId(bindings.deploymentMailAddress) },
              );
              const { retainedIdentities } =
                await inboxPrimitives.replayProcessingToInbox(
                  bindings.repoStore,
                  inboxWritePrincipal,
                  bindings.workflowRunRepoId,
                  bindings.deploymentMailAddress,
                  { ownedIdentities },
                );
              replayLeftMail = false;
              keepOwnedMessages(retainedIdentities, { childRunning: false });
            })();
            respawnReplays.add(replay);
            try {
              await replay;
            } catch (cause) {
              replayLeftMail = true;
              throw cause;
            } finally {
              respawnReplays.delete(replay);
            }
          },
          abortPriorCohort: () => {
            cohort?.child.cohortAbort.abort();
            wakeDispatch();
          },
          buildAuthority: async () => {
            const read = await readAuthority();
            return {
              data: authorityData(read.snapshot),
              revision: read.revision,
            };
          },
          installNewChild: ({
            wiring,
            controlIncoming,
            authorityRevision: sentRevision,
          }) => {
            // Shutdown already owns the uninstalled child's kill and exit.
            // A late ready frame must only drain its IPC resources, never
            // install it as a new running cohort.
            if (!respawning()) {
              void wiring.eventPump.catch((cause: unknown) => {
                const message =
                  cause instanceof Error ? cause.message : String(cause);
                logger.warn`orphan-cohort eventPump failed during phase-guard teardown: ${message}`;
              });
              void controlIncoming.return(undefined).catch((cause: unknown) => {
                const message =
                  cause instanceof Error ? cause.message : String(cause);
                logger.warn`orphan-cohort controlIncoming.return failed during phase-guard teardown: ${message}`;
              });
              return;
            }
            // The new child rediscovers surviving runs, and the next `drain()`
            // arms fresh accumulators.
            stopDrainAccumulators("recycle");
            if (cohort !== null) settleChildAwaiters("recycle", cohort.child);
            // Ends iterators the aborted loop or stopped accumulators hold.
            cohort?.child.broadcaster.dispose();
            const newChild = createChild(wiring);
            const newDispatchLoop = runDispatchLoop(newChild, null);
            ownDispatchLoop(newDispatchLoop);
            void newDispatchLoop.catch((cause) => {
              const message =
                cause instanceof Error ? cause.message : String(cause);
              logger.error`dispatch loop (post-recycle) terminated with error: ${message}`;
            });
            // The mail subscription and registration carry over.
            state = {
              phase: "running",
              child: newChild,
              onInferenceEvent: priorContext.onInferenceEvent,
              mailUnsubscribe: prior.mailUnsubscribe,
              dispatchLoop: newDispatchLoop,
              replayDone: null,
              sweepDone: prior.sweepDone,
            };
            uninstalledChildren.delete(wiring.handle);
            // No await since the swap, so the predecessor's watcher cannot
            // drive a spurious respawn.
            armChildForRunning(newChild);
            const now = bindings.recyclePolicyNow ?? defaultNow;
            spawnContext = {
              definitionHash: priorContext.definitionHash,
              onInferenceEvent: priorContext.onInferenceEvent,
              spawnedAt: now(),
            };
            armRecyclePolicy(spawnContext.spawnedAt);
            void pumpUpstreamControl(controlIncoming, newChild).catch(
              (cause) => {
                const message =
                  cause instanceof Error ? cause.message : String(cause);
                logger.error`upstream control pump (post-recycle) failed: ${message}`;
              },
            );
            // Picks up what the replay just moved back.
            wakeDispatch();

            // The respawned child re-parks without a `park.notify`, and a
            // recycle leaves the hub link up, so no reconnect re-registers.
            void reEmitParkedCorrelations().catch((cause) => {
              const message =
                cause instanceof Error ? cause.message : String(cause);
              logger.warn`re-emit of parked correlations on re-establishment failed: ${message}`;
            });

            // A grants refresh or a credentials update that arrived while the
            // child was recycling reached only the mirror; send the child its
            // whole authority again.
            if (authorityRevision !== sentRevision) {
              void resendAuthority().catch((cause: unknown) => {
                const message =
                  cause instanceof Error ? cause.message : String(cause);
                logger.error`authority.set resend to the recycled child failed: ${message}`;
              });
            }
          },
          onCrash: onChildCrash,
          readyTimeoutMs,
          ...(bindings.recyclePolicySetTimer !== undefined
            ? { setTimer: bindings.recyclePolicySetTimer }
            : {}),
          ...(bindings.recyclePolicyClearTimer !== undefined
            ? { clearTimer: bindings.recyclePolicyClearTimer }
            : {}),
        },
        { origin, reason },
      );
    } catch (cause) {
      // Left in `recycling`, every later operation would wedge. A crash
      // respawn that fails here is a broken deploy, not a flapping child, so
      // it lands in `stopped` without counting toward the crash loop and
      // leaves no `RunFailed` tombstone.
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`recycle failed; tearing supervisor down: ${message}`;
      await shutdownInternal({
        reason: `recycle failed: ${message}`,
        selfTerminated: true,
      }).catch((shutdownCause) => {
        const inner =
          shutdownCause instanceof Error
            ? shutdownCause.message
            : String(shutdownCause);
        logger.error`shutdown after recycle failure also threw: ${inner}`;
      });
      throw cause;
    } finally {
      respawnInProgress = false;
      // An exit during the respawn was deferred by the latch.
      maybeHandleChildExit();
    }
    return attempt;
  }

  async function deliverSignal(opts: DeliverSignalOpts): Promise<void> {
    // A signal delivered during a standby attempt's final check would land
    // after the child reported quiet, so it waits for the check to end either
    // way.
    const frozen = standbyAttempt === null ? null : standbyAttempt.frozen;
    if (frozen !== null) {
      bindings.onStandbyWait?.("input");
      await frozen.promise;
    }
    // A child in standby, or one a wake is starting, takes the signal once it
    // runs.
    if (state.phase === "standby" || waking !== null) {
      await wakeFromStandby("signal");
    }
    if (isPaused()) {
      throw new Error(
        "supervisor: the workflow child is paused; the signal waits for its wake",
      );
    }
    deliveringSignals += 1;
    try {
      await deliverSignalToChild(opts);
    } finally {
      deliveringSignals -= 1;
      noteStandbyProgress();
    }
  }

  async function deliverSignalToChild(opts: DeliverSignalOpts): Promise<void> {
    // `recycling` is rejected: the sender is the dying child's, so the
    // signal could be lost in a closed pipe. The caller retries after.
    if (state.phase !== "running" && state.phase !== "starting") {
      throw new Error(
        `supervisor: deliverSignal called in phase ${state.phase}; expected starting/running`,
      );
    }
    // On the same ordered channel just before the signal, so a standing
    // approval resolved for a parked run applies to the resumed run.
    await deliverGrants(opts.runId);
    // A recycle can land during `deliverGrants`' read. Read through the full
    // union, since the narrowing above may no longer hold.
    const phaseAfterRefresh: SupervisorState["phase"] = state.phase;
    if (phaseAfterRefresh !== "running" && phaseAfterRefresh !== "starting") {
      throw new Error(
        `supervisor: deliverSignal raced a recycle in phase ${phaseAfterRefresh}; expected starting/running`,
      );
    }
    const child = state.child;
    const requestId = nextInputRequest(child, null);
    try {
      await child.controlSender.send({
        type: "signal.deliver",
        data: {
          runId: opts.runId,
          signalName: opts.signalName,
          signalId: opts.signalId,
          payload: opts.payload,
          ...(opts.correlationId !== undefined
            ? { correlationId: opts.correlationId }
            : {}),
          requestId,
        },
      });
    } catch (cause) {
      child.inputCommits.delete(requestId);
      throw cause;
    }
  }

  function nextInputRequest(child: Child, input: RunInput | null): string {
    const requestId = `input-${String((inputSeq += 1))}`;
    child.inputCommits.set(requestId, input);
    return requestId;
  }

  function releaseTakenInput(input: RunInput): void {
    if (takenInputs.get(input.runId) === input.correlationId)
      takenInputs.delete(input.runId);
  }

  // A dispatch sends no input during a standby attempt's final check. The
  // attempt refuses while the dispatch holds mail the child has not taken, so
  // the input goes out once the check ends.
  async function deliveryAllowed(child: Child) {
    const { signal } = child.cohortAbort;
    for (;;) {
      const frozen = standbyAttempt === null ? null : standbyAttempt.frozen;
      if (frozen === null) return !signal.aborted;
      bindings.onStandbyWait?.("input");
      await whileDispatchWaits(child, raceAbort(signal, frozen.promise));
      if (signal.aborted) return false;
    }
  }

  async function whileDispatchWaits<T>(
    child: Child,
    wait: Promise<T>,
  ): Promise<T> {
    dispatchWaiting = child;
    noteStandbyProgress();
    try {
      return await wait;
    } finally {
      if (dispatchWaiting === child) dispatchWaiting = null;
    }
  }

  // Mail a replay left with the run that took it. A run that parked or ended
  // while the replay ran is already past that mail, so it is consumed now. Only
  // a first spawn's child runs during the replay; a respawn replays before its
  // child starts, while the park generations are still the old child's. A run
  // that had ended before the scan owns no mail: the replay puts its mail back,
  // and the dispatch refuses it.
  function keepOwnedMessages(
    identities: readonly string[],
    opts: { childRunning: boolean },
  ): void {
    mailLedger.replayOwned(identities);
    const runId = deriveWorkflowRunId(bindings.deploymentMailAddress);
    const parked =
      opts.childRunning && stateChild()?.parkGenerations.has(runId) === true;
    if (parked || terminalRunIds.has(runId)) consumeOwnedMessages(runId);
  }

  function consumeOwnedMessages(runId: string): void {
    if (runId !== deriveWorkflowRunId(bindings.deploymentMailAddress)) return;
    // The mail stays in processing/ for the next boot's scan, which keeps it
    // for a run still live.
    if (detachedWritesClosed) return;
    for (const identity of mailLedger.takeOwned())
      consumeOwnedMessage(runId, identity, 1);
  }

  function consumeOwnedMessage(
    runId: string,
    identity: string,
    attempt: number,
  ): void {
    ownDetachedWrite(
      inboxPrimitives
        .markConsumed(
          bindings.repoStore,
          inboxWritePrincipal,
          bindings.workflowRunRepoId,
          {
            address: bindings.deploymentMailAddress,
            identity,
            runId,
            consumedAt: Date.now(),
            retentionHorizonMs: consumedRetentionMs,
          },
        )
        .catch((cause: unknown) => {
          // Something else consumed it already; a retry cannot find it either.
          if (cause instanceof NotInProcessingError) return;
          if (state.phase === "stopping" || state.phase === "stopped") return;
          const message =
            cause instanceof Error ? cause.message : String(cause);
          if (attempt >= OWNED_CONSUME_ATTEMPTS) {
            logger.error`gave up consuming ${identity}, which the resumed run ${runId} took, after ${String(attempt)} attempts; it stays in processing/ until the next respawn: ${message}`;
            return;
          }
          logger.warn`consuming ${identity}, which the resumed run ${runId} took, failed; retrying: ${message}`;
          const retry = readySetTimer(
            () => {
              ownedConsumeRetries.delete(retry);
              consumeOwnedMessage(runId, identity, attempt + 1);
            },
            OWNED_CONSUME_BACKOFF_MS * 4 ** (attempt - 1),
          );
          ownedConsumeRetries.add(retry);
        }),
    );
  }

  async function deliverCredentials(
    opts: DeliverCredentialsOpts,
  ): Promise<void> {
    // Advanced in every phase, so a credential revoked while no child is live
    // stays gone when the next one starts.
    const next = mergeCredentialDelivery(
      currentCredentialDelivery,
      opts.delivery,
      opts.revoke,
    );
    // Before the send: an `authority.set` resend builds its frame from the
    // mirror and re-reads if the revision moved, so it never replaces the
    // child's cell with an older mirror after this frame.
    currentCredentialDelivery = next;
    authorityRevision += 1;
    // Any other phase has a dying or absent child; the next one is seeded from
    // the mirror.
    if (state.phase === "running" || state.phase === "starting") {
      await state.child.controlSender.send({
        type: "credentials-updated",
        data: {
          delivery: opts.delivery,
          ...(opts.revoke !== undefined ? { revoke: opts.revoke } : {}),
        },
      });
    }
  }

  // The grants snapshot for a child's `authority.set`: the run's own grants
  // file, which is none before the run's first trigger, and none when the read
  // fails, so a new child's step that needs grants fails closed. The revision
  // is read before the grants, so an update during the read counts as newer.
  async function readAuthority(): Promise<ReadAuthority> {
    const revision = authorityRevision;
    try {
      const snapshot = await bindings.onRunStart({
        runId: deriveWorkflowRunId(bindings.deploymentMailAddress),
        anchorRunId: bindings.anchorRunId,
        stepIds: requireStepIds(),
      });
      return { snapshot, revision, failed: false };
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`grants read for ${bindings.deploymentMailAddress} failed: ${message}`;
      return { snapshot: null, revision, failed: true };
    }
  }

  // The `authority.set` data. `keep` omits the snapshot, so the child keeps
  // the one it holds and replaces only its material.
  function authorityData(
    snapshot: CredentialsSnapshot | null | "keep",
  ): AuthoritySetData {
    if (snapshot === "keep") return { delivery: currentCredentialDelivery };
    return {
      snapshot:
        snapshot === null ? null : toCredentialsSnapshotPayload(snapshot),
      delivery: currentCredentialDelivery,
    };
  }

  function sendAuthority(
    sender: ControlChannelSender,
    snapshot: CredentialsSnapshot | null | "keep",
  ): Promise<void> {
    return sender.send({
      type: "authority.set",
      data: authorityData(snapshot),
    });
  }

  // Send the live child its whole authority again, for an update that reached
  // the supervisor while that child was starting or recycling. A refresh during
  // the read may already have sent newer grants, so the read repeats until no
  // update lands during it.
  async function resendAuthority(): Promise<void> {
    for (;;) {
      if (state.phase !== "starting" && state.phase !== "running") return;
      const { snapshot, revision, failed } = await readAuthority();
      if (revision !== authorityRevision) continue;
      if (state.phase !== "starting" && state.phase !== "running") return;
      await sendAuthority(
        state.child.controlSender,
        failed ? "keep" : snapshot,
      );
      return;
    }
  }

  /**
   * Unlike `pushRunGrants` this never fails the run: the durable file already
   * holds the change and governs the next barrier or respawn.
   */
  async function deliverGrants(runId: string): Promise<"pushed" | "skipped"> {
    authorityRevision += 1;
    if (state.phase !== "running" && state.phase !== "starting") {
      return "skipped";
    }
    try {
      const snapshot = await bindings.onRunStart({
        runId,
        anchorRunId: bindings.anchorRunId,
        stepIds: requireStepIds(),
      });
      if (snapshot === null) {
        logger.warn`deliverGrants: run ${runId} has no grants file; nothing to refresh`;
        return "skipped";
      }
      await state.child.controlSender.send({
        type: "grants-updated",
        data: { snapshot: toCredentialsSnapshotPayload(snapshot) },
      });
      return "pushed";
    } catch (cause) {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`deliverGrants refresh failed for run ${runId}; the durable grants file still governs the next barrier and the next child's authority.set: ${message}`;
      return "skipped";
    }
  }

  return {
    spawn,
    restoreInStandby,
    requestCancel,
    shutdown,
    drain,
    recycle,
    deliverSignal,
    deliverCredentials,
    deliverGrants,
    reEmitParkedCorrelations,
    credentialDelivery: () => currentCredentialDelivery,
    enterStandby,
    checkIdle,
    holdStandby,
    isPaused,
    wake,
    abandonStandby: abandonCurrentStandby,
  };
}

// A run's input a mail was delivered on.
type RunInput = { runId: string; correlationId: string };

type SupervisorState =
  | { phase: "idle" }
  | { phase: "stopping" }
  | { phase: "stopped" }
  // Terminal: the crash-loop guard latched. The durable signal is the run's
  // `RunFailed`, not this in-memory phase.
  | { phase: "crash-looping" }
  | ({ phase: "starting" } & ActiveState)
  | ({ phase: "running" } & ActiveState)
  | ({ phase: "recycling" } & ActiveState)
  // The child was stopped while every run waited. The cohort record is kept,
  // with its exited handle, so a wake respawns into the same mail
  // subscription and address registration.
  | ({ phase: "standby"; restored: false } & ActiveState)
  // A standby restored after a restart, before any child has run: a wake
  // starts the first one into the mail subscription the restore took.
  | ({ phase: "standby"; restored: true } & RestoredState);

// What a standby restored after a restart holds without a child. Its boot
// replay gates the first child's dispatch, as a spawn's does.
type RestoredState = {
  mailUnsubscribe: (() => void) | null;
  replayDone: Promise<void>;
  sweepDone: Promise<void>;
};

type ChildWriteContent = {
  files: Record<string, string | Uint8Array>;
  deletes: readonly string[];
};

type PendingMerge = {
  resolve: (
    result: ({ ok: true } & ChildWriteContent) | { ok: false; reason: string },
  ) => void;
};

type ParkedCorrelations = Extract<
  ControlPayload,
  { type: "parked-correlations.response" }
>["data"]["parked"];

// Settled with `null`, never rejected, when the child goes away before it
// answers: a teardown racing an in-flight re-emit is an ordinary outcome, and
// a rejection there would surface as an unhandled one.
type PendingParkedQuery = {
  settle: (parked: ParkedCorrelations | null) => void;
  onParked: ((parked: ParkedCorrelations) => void) | undefined;
};

// A child's quiet answer, with how many writes it had asked for when the
// answer arrived: a later write means it is working again.
type QuietAnswer = Extract<
  ControlPayload,
  { type: "quiet.response" }
>["data"] & { writes: number };

/**
 * One spawned workflow-process child and what lives exactly as long as it. A
 * child is never reused: a respawn gets a new one, so code that awaited holds
 * the child it started with and compares it with the current one.
 */
type Child = ChildWiring & {
  /**
   * Aborts the child's terminal-event watchers and its dispatch loop when the
   * child is stopped: on shutdown, recycle, and standby.
   */
  readonly cohortAbort: AbortController;
  /**
   * Fans the child's `terminal.event` frames out to its dispatch loop and to
   * any drainTimeout accumulator. Disposed on shutdown and when the child is
   * replaced, so every minted iterator settles with `done: true`.
   */
  readonly broadcaster: TerminalBroadcaster;
  /**
   * Set when the child exits while it is the current one. `exitSignal` fires
   * on any exit, current or not.
   */
  exited: boolean;
  /**
   * Repository writes the child has asked for, so a standby attempt can tell
   * that it wrote after it reported quiet.
   */
  writes: number;
  /**
   * Set while a mail compose runs for the child. One at a time bounds the
   * memory held for attachments and the signed message.
   */
  composing: boolean;
  /**
   * Aborted once the child exits, so a wait on it ends without each one
   * subscribing to `exited` and staying subscribed after it is answered.
   */
  readonly exitSignal: AbortSignal;
  /**
   * Every run this child drives, dispatched or self-discovered, by run id.
   * `drain()` arms one drainTimeout accumulator per run that is not parked on
   * input.
   */
  readonly runs: Map<string, ChildRun>;
  /**
   * This child's merge and delta round-trips inside a proxied write, by the
   * child's `requestId`. One entry lives across one round-trip; the substrate
   * may call the merge more than once per write when it retries its lock.
   */
  readonly pendingMerges: Map<string, PendingMerge>;
  readonly pendingParkedQueries: Map<string, PendingParkedQuery>;
  readonly pendingQuietQueries: Map<
    string,
    (answer: QuietAnswer | null) => void
  >;
  readonly pendingCancellations: Map<
    string,
    (error: string | undefined) => void
  >;
  /**
   * Inputs sent to this child that it has not committed yet, by request, with
   * the run input a mail delivery went to. Its writes are dropped when a
   * standby attempt stops it, so a standby attempt waits for these.
   */
  readonly inputCommits: Map<string, RunInput | null>;
  /** Dispatch loops waiting for one of this child's runs to park, by run. */
  readonly parkNotifyWaiters: Map<string, () => void>;
  /**
   * How many parks of any kind this child reported, by run. The dispatch wait
   * keys on this edge rather than the input channel (see
   * `waitForRunTerminalOrPark`).
   */
  readonly parkGenerations: Map<string, number>;
};

type ChildRun = {
  /**
   * The correlation of the input channel the run is parked on, from the
   * child's `park.notify`, so later mail fires `signal.deliver` without
   * re-reading the substrate. Null until it parks, and again once a delivery
   * consumes the channel.
   */
  inputCorrelationId: string | null;
};

function trackRun(child: Child, runId: string): ChildRun {
  let run = child.runs.get(runId);
  if (run === undefined) {
    run = { inputCorrelationId: null };
    child.runs.set(runId, run);
  }
  return run;
}

function forgetInputChannel(child: Child, runId: string): void {
  const run = child.runs.get(runId);
  if (run !== undefined) run.inputCorrelationId = null;
}

function createChild(wiring: ChildWiring): Child {
  const exit = new AbortController();
  const abortExit = (): void => {
    exit.abort();
  };
  void wiring.handle.exited.then(abortExit, abortExit);
  return {
    ...wiring,
    cohortAbort: new AbortController(),
    broadcaster: createTerminalBroadcaster(),
    exited: false,
    writes: 0,
    composing: false,
    exitSignal: exit.signal,
    runs: new Map(),
    pendingMerges: new Map(),
    pendingParkedQueries: new Map(),
    pendingQuietQueries: new Map(),
    pendingCancellations: new Map(),
    inputCommits: new Map(),
    parkNotifyWaiters: new Map(),
    parkGenerations: new Map(),
  };
}

type ActiveState = {
  child: Child;
  onInferenceEvent: (event: EventPayload) => void;
  mailUnsubscribe: (() => void) | null;
  /**
   * The cohort's dispatch loop, `null` while starting or recycling. The
   * recycle that replaces this cohort awaits it.
   */
  dispatchLoop: Promise<void> | null;
  /**
   * The spawn's boot replay, which shutdown and the first dequeue wait for.
   * `null` after a recycle, which awaited its own replay.
   */
  replayDone: Promise<void> | null;
  /**
   * The spawn's compaction sweep. Shutdown waits for it; dispatch does not,
   * since it is housekeeping. Carried across recycles because it runs only
   * at spawn. Teardown latency grows with the backlog of pending folds.
   */
  sweepDone: Promise<void> | null;
};

type SpawnContext = {
  definitionHash: string;
  onInferenceEvent: (event: EventPayload) => void;
  spawnedAt: number;
};

function defaultNow(): number {
  return Date.now();
}

/** Feed event-channel frames to the host sink until the channel ends. */
async function pumpEvents(
  iter: AsyncGenerator<EventPayload, void, void>,
  onInferenceEvent: (event: EventPayload) => void,
): Promise<void> {
  for await (const event of iter) {
    onInferenceEvent(event);
  }
}

/** Map a `terminal.event` frame, already validated, onto `TerminalRunEvent`. */
function terminalEventFromPayload(
  data: Extract<ControlPayload, { type: "terminal.event" }>["data"],
): TerminalRunEvent {
  if (data.kind === "RunCompleted") {
    return { kind: "RunCompleted", seq: data.seq, at: data.at };
  }
  if (data.kind === "RunCancelled") {
    return { kind: "RunCancelled", seq: data.seq, at: data.at };
  }
  // The wire schema requires it, so a missing one means the validator was
  // bypassed; fail rather than coerce to an empty string.
  if (data.error === undefined || typeof data.error.message !== "string") {
    throw new Error(
      `terminalEventFromPayload: RunFailed payload missing required error.message (runId=${data.runId}, seq=${String(data.seq)})`,
    );
  }
  return {
    kind: "RunFailed",
    seq: data.seq,
    at: data.at,
    error: { message: data.error.message },
  };
}

/**
 * Rebuild an `OutboundMessage` from its wire form. Absent fields stay absent
 * for `exactOptionalPropertyTypes`.
 */
function outboundMessageFromPayload(
  payload: OutboundMessagePayload,
): OutboundMessage {
  const message: OutboundMessage = {
    to: payload.to,
    type: payload.type,
  };
  if (payload.cc !== undefined) message.cc = payload.cc;
  if (payload.subject !== undefined) message.subject = payload.subject;
  if (payload.content !== undefined) message.content = payload.content;
  if (payload.payload !== undefined) message.payload = payload.payload;
  if (payload.summary !== undefined) message.summary = payload.summary;
  if (payload.inReplyTo !== undefined) message.inReplyTo = payload.inReplyTo;
  if (payload.references !== undefined) message.references = payload.references;
  if (payload.correlationId !== undefined) {
    message.correlationId = payload.correlationId;
  }
  if (payload.sessionId !== undefined) message.sessionId = payload.sessionId;
  if (payload.tenantId !== undefined) message.tenantId = payload.tenantId;
  if (payload.attachments !== undefined) {
    message.attachments = payload.attachments.map((a) => ({
      name: a.name,
      contentType: a.contentType,
      data: base64ToBytes(a.dataBase64),
    }));
  }
  return message;
}

function bytesToBase64(bytes: Uint8Array): string {
  return base64Encode(bytes);
}

function base64ToBytes(value: string): Uint8Array {
  return base64Decode(value);
}
