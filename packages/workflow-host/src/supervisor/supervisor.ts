// Per-deployment supervisor.
//
// The supervisor is the host-side object that owns one workflow-process
// child for the lifetime of an active deployment: an in-host object,
// not a separate OS process. The host process holds one supervisor
// instance per deployment.
//
// Spawn lifecycle:
//   1. Mint a fresh `channelId` (16 bytes hex).
//   2. Mint a fresh 32-byte HMAC key for the event channel.
//   3. Mint a fresh Ed25519 keypair for the control channel (the
//      "IPC signing key" -- orthogonal to the supervisor's principal-
//      signing key the host's `signAsPrincipal` callback wraps).
//   4. Build a spawn-time env carrying only:
//        - `IPC_CHANNEL_ID`
//        - `IPC_HMAC_KEY` (hex)
//        - `HOST_PUBKEY` (the IPC keypair's 32-byte public key, hex;
//          NEVER the private key, NEVER the principal-signing key)
//      plus the substrate-config keys the host injected.
//   5. Invoke `bindings.subprocessSpawner` with the binary path and
//      env. The spawner returns a handle exposing the control
//      channel writer/reader and the event channel reader.
//   6. Wire the control-channel sender (Ed25519-signed by the IPC
//      private key) and the event-channel receiver (HMAC-verified).
//   7. Wait for the child's `ready` frame on the control channel;
//      hold any inbound mail in the supervisor's buffer until then.
//   8. Register the deployment's mail address via the mail bus.
//   9. Forward inbound mail to the child via `trigger.fire` frames.
//
// The supervisor's `Bun.spawn` is invoked via the injected
// `bindings.subprocessSpawner` callback so tests stub it. The
// supervisor spawns the binary and does not depend on the
// `runWorkflowChild` body.
//
// CancelRequested signing:
//   Every CancelRequested origin -- `self`, `supervisor-drain`,
//   `supervisor-operator`, `hub-admin` -- flows through the same
//   supervisor-signed path via `commitCancelRequested`. The `self`-
//   origin case is the workflow-process forwarding its stated reason
//   over the control IPC; the supervisor wraps it into a signed
//   event without consulting the child for the signature.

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
/**
 * Interchange keyword flag marking a mailbox entry the supervisor has dispatched
 * as a workflow turn (a `trigger.fire` or `signal.deliver`).
 */
const MAILBOX_FLAG_PROCESSED = "$Processed";
/**
 * IMAP system flag marking a mailbox entry for expunge. A step agent sets it
 * (via `mail_flag`) to consume a processed message; a subsequent `expunge`
 * sweeps every entry carrying it out of the live INBOX.
 */
const MAILBOX_FLAG_DELETED = "\\Deleted";

/**
 * The longest composed message, in base64 characters, that run code can post.
 * The hub caps a mail request body at the outbound mail limit, and the body
 * carries the base64 message inside a small JSON object; the margin is room
 * for that object.
 */
const MAX_COMPOSED_MAIL_BASE64_LENGTH = MAX_MAIL_OUTBOUND_BODY_BYTES - 1024;

/**
 * Default crash-loop bound: the supervisor stops respawning and latches
 * the deployment once the workflow-process child exits unexpectedly this
 * many times within `DEFAULT_CRASH_LOOP_WINDOW_MS`. Overridable via
 * `WorkflowSupervisorBindings.crashLoopMaxCount`.
 */
export const DEFAULT_CRASH_LOOP_MAX_COUNT = 3;

/**
 * Default sliding window (ms) over which `DEFAULT_CRASH_LOOP_MAX_COUNT`
 * unexpected exits latch the deployment. Overridable via
 * `WorkflowSupervisorBindings.crashLoopWindowMs`.
 */
export const DEFAULT_CRASH_LOOP_WINDOW_MS = 60_000;

/**
 * Default stable-run duration (ms): once a respawned child stays up this
 * long, the crash counter resets so flapping followed by stability does
 * not permanently latch. Overridable via
 * `WorkflowSupervisorBindings.crashLoopStableResetMs`.
 */
export const DEFAULT_CRASH_LOOP_STABLE_RESET_MS = 60_000;

/**
 * Default initial respawn backoff (ms): the wait before the first respawn
 * after an unexpected exit. Overridable via
 * `WorkflowSupervisorBindings.respawnBackoffInitialMs`.
 */
export const DEFAULT_RESPAWN_BACKOFF_INITIAL_MS = 1_000;

/**
 * Default cap (ms) on the exponential respawn backoff. Kept below
 * `DEFAULT_CRASH_LOOP_WINDOW_MS` so a slow flapper's crashes still fall
 * within the window and latch the guard. Overridable via
 * `WorkflowSupervisorBindings.respawnBackoffMaxMs`.
 */
export const DEFAULT_RESPAWN_BACKOFF_MAX_MS = 30_000;

/**
 * Default watchdog for `reEmitParkedCorrelations`' wait on the child's
 * `parked-correlations.response`. 30s is generous enough for a healthy child
 * to enumerate its in-flight runs and load each parked snapshot, tight
 * enough that a wedged-but-alive child does not hang the reconnect caller
 * until some coarser timeout intervenes.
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
 * Backstop for `waitForRunTerminalOrPark`. A dispatch waits here for the child
 * to park or terminate the run before releasing `markConsumed`; a lost park
 * wake or a wedged child would otherwise hang the deployment's dispatch loop
 * forever. Five minutes is far beyond any healthy per-message dispatch (which
 * settles in well under a second), so this never fires on a legitimately long
 * run without also being a genuine fault -- and when it does fire it is logged
 * loudly and fails the dispatch (the mail is left reclaimable, never consumed
 * on the assumption the run made progress), not silently swallowed.
 * Overridable per supervisor via
 * `WorkflowSupervisorBindings.dispatchWaitBackstopMs`.
 */
export const TERMINAL_OR_PARK_BACKSTOP_MS = 300_000;

// Attempts to consume mail a resumed run took, a second and then four apart.
const OWNED_CONSUME_ATTEMPTS = 3;
const OWNED_CONSUME_BACKOFF_MS = 1_000;
// A mail whose dispatch failed before any run took it goes back to the inbox
// and is tried again, this many times in all, before it is rejected. The wait
// before each new try is four times the one before it.
const DISPATCH_ATTEMPTS = 5;
/**
 * Default wait (ms) before the first new try of a mail whose dispatch failed.
 * Overridable per supervisor via
 * `WorkflowSupervisorBindings.dispatchRetryBackoffMs`.
 */
export const DEFAULT_DISPATCH_RETRY_BACKOFF_MS = 1_000;
// The longest wait before a failed write that puts mail back or rejects it is
// tried again.
const DISPATCH_SETTLE_BACKOFF_MAX_MS = 30_000;
// Dequeues that keep failing this long stop the deployment: no mail can leave
// its inbox. Mail that arrives meanwhile ends a retry's wait early, so a count
// of tries alone could stop it within seconds of a passing fault.
const DEQUEUE_FAILURE_LIMIT_MS = 120_000;

/**
 * Public surface returned by `createWorkflowSupervisor`. Each method
 * advances the supervisor through one lifecycle transition; the
 * supervisor's internal state is encapsulated.
 */
export interface WorkflowSupervisor {
  /**
   * Spawn the workflow-process child, complete the IPC handshake,
   * read the run's authority, register the deployment's mail
   * address, and begin forwarding inbound mail. Resolves once the
   * child's `ready` frame has been received and credentials have
   * been pushed.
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
   * Sign and commit a CancelRequested event under the named origin.
   * Used by the host directly for `supervisor-operator` and `hub-
   * admin` origins; the `self` origin is invoked indirectly by the
   * supervisor when the child requests cancellation over the
   * control IPC. An active child's runtime writer is flushed and paused before
   * the signed append. The caller owns the deadline for an unresponsive child.
   */
  requestCancel(opts: CancelRequestOpts): Promise<CancelCommitInfo>;
  /**
   * Tear the deployment down: unregister the mail address, kill the
   * child, dispose subscriptions, await child exit. Idempotent.
   */
  shutdown(): Promise<void>;
  /**
   * Send the supervisor's `drain` control mail to the child and arm
   * a drainTimeout accumulator against every in-flight run. The
   * child's `DrainController` flips its signal on receipt and the
   * runtime body picks the change up at the four observation
   * points; cancel-mode steps abort locally, wait-mode steps continue
   * running. On accumulator expiry, the supervisor commits a signed
   * `CancelRequested{origin: "supervisor-drain"}` per run via the
   * accumulator's existing path. The promise resolves once the
   * `drain` mail has been forwarded; the accumulators tick in the
   * background and stop on shutdown or terminal-phase reach. The
   * recycle path reuses this primitive verbatim for its drain step.
   */
  drain(opts: DrainOpts): Promise<void>;
  /**
   * Recycle the child: drain -> kill -> respawn with a fresh
   * channelId. Funnels every recycle origin (operator command,
   * supervisor policy, child self-initiated) through the same
   * `triggerRecycle` code path.
   */
  recycle(opts: RecycleOpts): Promise<RecycleAttempt>;
  /**
   * Deliver a workflow-run signal to the child by sending a
   * `signal.deliver` control IPC frame. The child commits the
   * resulting `SignalReceived` event through its own substrate, which
   * keeps the workflow-run repo's single-writer invariant intact -- the
   * child is the only writer of `runs/<runId>/events/` on the sidecar
   * side, and the pack-push pipeline propagates the commit to the hub
   * without racing against a concurrent host-side write.
   *
   * Throws when the supervisor is not in a phase where it can address
   * the child (idle / stopping / stopped); the caller is responsible
   * for serializing delivery against `spawn` completion. A standby attempt past
   * its final check settles first, and a child in standby is respawned and the
   * signal delivered to the new one.
   */
  deliverSignal(opts: DeliverSignalOpts): Promise<void>;
  /**
   * Push refreshed credential material to the child's in-memory cell. Mirrors
   * `deliverSignal`: the supervisor is the single producer of
   * `credentials-updated` control frames, phase-guarded to starting/running so
   * a frame is never written into a recycling child's closing pipe. A revoked
   * credential is delivered by omitting its material so the child evicts it.
   */
  deliverCredentials(opts: DeliverCredentialsOpts): Promise<void>;
  /**
   * Refresh a live run's grant floor mid-run by re-reading its durable
   * `runs/<runId>/grants.json` and pushing it as a `grants-updated` frame. The
   * enforcement path for a standing (`scope: "always"`) approval that lowers a
   * tool's `ask` to `allow` in that file. Unlike `deliverSignal`, a refresh
   * for a non-live child is normal, so this
   * NO-OPS (`skipped`) instead of throwing, and a send failure to a live child
   * is logged loudly but stays non-fatal -- the durable file governs the next
   * barrier/respawn. It pushes only that file's contents, never caller-supplied
   * grants, so it can only tighten or refresh a floor. Returns whether a live
   * push happened.
   */
  deliverGrants(runId: string): Promise<"pushed" | "skipped">;
  /**
   * Re-register every correlation the child is currently parked on by
   * querying it for its parked correlations and re-emitting each through
   * `onSuspensionRegister`. Recovers a `park.notify` register the hub may have
   * missed while it was down at suspend time. While in standby it re-sends the
   * correlations the stopped child was parked on.
   *
   * Best-effort and safe to call at any time, including concurrently. Unlike
   * `deliverSignal`, which throws when the child is not addressable, this
   * NO-OPS on a non-addressable phase (idle / stopping /
   * stopped / recycling): a re-establishment landing mid-recycle must not
   * crash, and the next spawn re-drives it. A query that fails or times out is
   * logged and dropped; the hub co-write is idempotent, so the next
   * re-establishment re-drives it. The caller need not guard the call site.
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
   * Stop the child once every run only waits on input from outside, keeping
   * the deployment's mail subscription and address registration. With
   * `minQuietMs`, refuse immediately with `StandbyNotIdleError` unless every
   * run has already been quiet for at least that long and no timer is due
   * within it (or the child is already in standby), without waiting for work
   * in progress to finish. Otherwise the child reports when it is quiet;
   * dispatch and signals go on meanwhile. Then the supervisor stops handing it
   * input, asks again, and holds the child's writes until the child is
   * stopped. A held write means the child is working again: before the stop
   * begins an explicit attempt waits for quiet once more (and a conditional
   * attempt refuses with `StandbyNotIdleError`), and after it the child is
   * woken for that work. Resolves when the child is stopped. Rejects with
   * `StandbyAbandonedError` when `wake`, `abandonStandby`, a cancellation, a
   * shutdown or, for a conditional attempt, an explicit `enterStandby` calls
   * it off, and with `StandbyRefusedError` when the child restarts, the run
   * ends, or mail waits in the inbox.
   *
   * A supervisor in standby respawns its child for mail, a signal, a
   * cancellation, its earliest pending timer, or `wake`.
   *
   * With `pause`, the stop records the standby paused, as `holdStandby` marks
   * one: mail waiting in the inbox, or taken by the dispatch and not yet
   * handed to the child, stays for the wake rather than refusing the attempt
   * or waking the child. Mail a failed dispatch has not settled yet rejects
   * with `StandbyDeferredError`, and so does work the child began after it
   * went quiet, which the child runs again for. A pause that joins once the
   * stop has recorded the standby leaves the mark to `holdStandby`, which a
   * pause calls next; the stop still keeps the inbox mail for it.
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

/** A dispatch put its mail back behind earlier mail owed a way back. */
class DispatchGaveWayError extends Error {
  override name = "DispatchGaveWayError";
}

/** A dispatch could not take mail out of the inbox. */
class DequeueFailedError extends Error {
  override name = "DequeueFailedError";
}

/** Mail a dispatch took out of the inbox that no run has committed. */
type UntakenMail = { messageId: string; identity: string; runId: string };

/**
 * Mail a failed dispatch left for the dispatch loop to put back or reject:
 * how many of its dispatches have failed, and whether this failure counts
 * toward that, which also earns it a wait before the next try.
 */
type UnsettledMail = UntakenMail & { failures: number; counts: boolean };

export type SpawnOpts = {
  /**
   * The hub-approved wire hash of the deployment's workflow definition. The
   * child verifies its closure against it, and the supervisor checks every
   * child's reported definition against it too.
   */
  definitionHash: string;
  /**
   * Callback the supervisor invokes for each verified InferenceEvent
   * the child publishes. Mirrors the existing `agent.event` event
   * sink the host exposes; the supervisor is the in-host translator.
   */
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
   * Wire `deadlineMs` carried on the `drain` control frame so the
   * child can echo the policy in its logs. The supervisor-side
   * `drainTimeout` accumulator is driven by
   * `WorkflowSupervisorBindings.drainTimeoutMs`, not by this value:
   * the timeout policy is a per-deployment operator setting baked
   * into the supervisor's bindings, not a per-call argument.
   */
  deadlineMs: number;
};

export type DeliverSignalOpts = {
  /** Run the signal targets. The child rejects a delivery whose runId is unknown. */
  runId: string;
  /** Signal name the run's `awaitSignal` step matches against. */
  signalName: string;
  /**
   * Producer-supplied dedup id. The workflow-run state machine
   * rejects duplicate deliveries via `observedSignalIds`; callers
   * mint a fresh value per call.
   */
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
   * Origin of the recycle request. Defaults to `"operator"` when the
   * supervisor's caller-facing API is invoked directly; the policy
   * timer wires `"policy"` and the child-side `recycle.request`
   * upstream frame wires `"self"`.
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
 * does not open the store. A name other than INBOX is not uniformly
 * NONEXISTENT — creating a mailbox is CANNOT for every name, and deleting
 * INBOX is CANNOT while deleting any other name is NONEXISTENT.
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
 * The store reports one delta of new arrivals and flag changes together, and
 * its flags are a `Set` (which JSON would encode as `{}`). Split on the
 * caller's `uidNext` and copy the flags out as arrays. The caller receives
 * the finished sync result.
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
 * A spawn that has not yet published `state`. A shutdown in that window
 * marks it cancelled and waits for `done`; the spawn then stops instead of
 * publishing, and kills its child if it already started one. `cancel`
 * resolves with the mark, so a wait on the child ends at the shutdown rather
 * than at its own deadline.
 */
type PendingSpawn = {
  cancelled: boolean;
  cancel: PromiseWithResolvers<undefined>;
  done: PromiseWithResolvers<undefined>;
};

/**
 * Construct a per-deployment supervisor. All host-specific
 * dependencies are pulled in via `bindings`; nothing in the
 * supervisor reaches into `process.env` or a singleton.
 */
export function createWorkflowSupervisor(
  bindings: WorkflowSupervisorBindings,
): WorkflowSupervisor {
  let state: SupervisorState = { phase: "idle" };
  let shutdownPromise: Promise<void> | null = null;
  // Replacement processes belong to shutdown before their ready handshake
  // transfers ownership to the active state.
  const uninstalledChildren = new Set<SubprocessHandle>();
  // The live credential delivery to seed the child on every spawn and every
  // pre-trigger barrier. Initialized from the deploy-time delivery and MUTATED
  // by `deliverCredentials` on every runtime update, so a mid-life revocation or
  // rotation is durable: the re-assertion sites read THIS mirror, not the frozen
  // `bindings.credentialDelivery`. Reading the frozen delivery would re-add an
  // evicted credential, and lose every runtime update, on the next spawn,
  // recycle or barrier. Normalized on
  // init via the same merge the child applies, so the mirror matches the child's
  // deduped cell from step zero. Lives outside `state` because `state` is a
  // phase union replaced on every transition; this must survive them.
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
   * ALL runIds the current child cohort is driving, regardless of
   * who spawned them: supervisor-dispatched + self-discovered.
   * Populated at `trigger.fire` time and when the child reports
   * `resumed.runs`. Removed on terminal event or cohort teardown.
   *
   * Used by: `drain()` to arm one drainTimeout accumulator per run.
   */
  const cohortRunIds = new Set<string>();
  /**
   * Runs observed terminal in this supervisor process. The terminal control
   * frame follows the durable event commit, but retaining the observation
   * closes the short visibility window before the working tree reflects that
   * commit. Terminal membership is permanent for a deployment: the stable
   * top-level run is never cleared and fired again.
   */
  const terminalRunIds = new Set<string>();
  /**
   * Per-run input channel cache. When a long-lived run parks on an input
   * signal, the child sends `park.notify` with `parkKind: "input"`. The
   * supervisor stores the `correlationId` here so that subsequent mail
   * deliveries can fire `signal.deliver` without re-reading the substrate.
   * Cleared on terminal event or cohort abort.
   */
  const runInputChannels = new Map<
    string,
    { correlationId: string; parkKind: "input" }
  >();
  /**
   * Waiters for dispatch loops blocked on a `park.notify` for a
   * specific runId. When `park.notify` arrives, the handler resolves
   * the waiter so the dispatch loop re-evaluates routing.
   */
  const parkNotifyWaiters = new Map<string, () => void>();
  /**
   * Monotonic per-run INPUT-park generation. Bumped on every
   * `park.notify(input)` for a runId. `waitForRunTerminalOrPark` captures a
   * `sinceGen` before its caller's pre-wait awaits and returns `"parked"` when
   * the generation later exceeds it, so the wait keys on the park EDGE rather
   * than `runInputChannels`' LEVEL state: a park that fired during the pre-wait
   * awaits (before the waiter armed, so `resolveParkNotifyWaiter` no-op'd) is
   * still observed, and a stale `runInputChannels` entry from a prior run or
   * incarnation cannot false-positive because it did not bump the generation
   * past `sinceGen`. Incarnation-scoped: cleared with `parkNotifyWaiters` on
   * recycle/teardown so a reused runId cannot carry a stale captured generation
   * across incarnations.
   */
  const parkGenerations = new Map<string, number>();
  // D2 attribution (measurement-only): the messageId the dispatch loop is
  // currently servicing. Set at `dispatch-start`, cleared after
  // `reply-produced`. The dispatch loop is strictly serial (one message
  // in flight at a time -- the sustained interactive case the bench
  // drives), so a child-proxied `substrate.write.request` is unambiguously
  // attributable to this message. Both the WAL leg (whose
  // `runs/<runId>/steps/...` prefix names a step, not the message) and the
  // run-event leg (whose `runs/<runId>/events/` prefix names only the stable
  // per-deployment run id) take their per-message key from here.
  let currentDispatchMessageId: string | null = null;
  /**
   * Per-run drainTimeout accumulators armed by `drain()`. Held so
   * `shutdown()` can stop every accumulator cleanly before tearing
   * the deployment down (an accumulator left running would otherwise
   * fire `setTimeout` after the supervisor has been disposed).
   */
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
      // The production `drainSetTimer` returns the value of
      // `setTimeout`, so the only handles flowing through
      // `drainClearTimer` are `Timeout` objects. `clearTimeout`
      // accepts `Timeout | undefined` -- the `undefined` branch is
      // a no-op which is the right behaviour for the defensive
      // path here.
      if (h !== null && typeof h === "object") {
        // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- handle round-trip: the matching `drainSetTimer` returns `ReturnType<typeof setTimeout>`; the accumulator preserves opaqueness, which forces a re-assertion here
        clearTimeout(h as ReturnType<typeof setTimeout>);
      }
    });
  const drainTimeoutMs = bindings.drainTimeoutMs ?? DEFAULT_DRAIN_TIMEOUT_MS;
  const parkedQueryWatchdogMs =
    bindings.parkedQueryWatchdogMs ?? DEFAULT_PARKED_QUERY_WATCHDOG_MS;

  // Pure observability: invoke the dispatch-timing hook (when wired) at
  // the two per-message boundaries the 4.7 latency gate brackets. A
  // throwing observer is swallowed and logged so a benchmark hook bug
  // cannot wedge the dispatch loop.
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

  // D2 per-leg attribution (measurement-only). Emits a paired
  // start/end mark around one of the five substrate legs so each leg's
  // per-message slope/floor can be fit independently. The `end` mark
  // carries the structural counters sampled at commit time (runs/ and
  // consumed/ fan-out, loose-object count, .git byte size) so the slope
  // can be correlated with the grower that explains it. Pure
  // observability: a throwing observer is swallowed + logged so a
  // benchmark hook bug cannot wedge dispatch, and no clock or directory
  // is sampled when the leg observer is unwired.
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
      // A counter read that throws must not perturb the measured leg;
      // surface it on the log and emit the end mark without counters so
      // the timing slope is still recoverable.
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

  // §10c forced-repack A/B (measurement-only). Absent toggle => never
  // repacks; the dispatch path forks no `git gc`. When wired, the
  // dispatch loop calls `maybeRepack` once per dispatched message after
  // `markConsumed`, and every `repackEveryMessages`-th message forces a repack
  // of the workflow-run repo under the single-writer discipline (the
  // dispatch loop is the sole writer and blocks on the synchronous gc, so
  // no commit can interleave).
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
    // The repack itself is not a per-message leg: the A/B compares the
    // per-leg slopes of a whole WITH-repack run against a whole
    // WITHOUT-repack run. Logged (not emitted on the leg channel) so the
    // repack cadence + duration are visible in the supervisor log without
    // contaminating any leg's per-message series. The structural counters
    // sampled right after confirm loose-object count collapsed -- the
    // direct evidence the gc ran.
    const after = diagnostics.sampleStructuralCounters(repoDir);
    logger.info`forced repack after ${runId}: ${result.durationMs.toFixed(1)}ms; looseObjects now ${String(after.looseObjects)}, gitBytes now ${String(after.gitBytes)}`;
  }

  /**
   * Classify a child-proxied write into the D2 leg it represents, by the
   * prefixes it changes, plus the messageId the per-message OLS fit groups
   * on.
   * `runs/<runId>/events/` is the run-event bracket commit and
   * `runs/<runId>/steps/...` is the D1 conversation WAL append; neither
   * prefix carries the message identity (the run-event prefix names only the
   * stable per-deployment run id), so both are attributed to the dispatch
   * loop's current serial message. Any other prefix is an unmarked proxied
   * write. Returns `null` when no leg observer is wired (so the supervisor
   * samples nothing), when the prefix is not an attributed leg, or when no
   * message is in flight to attribute it to.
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

  // Avoid sampling the clock when no observer is wired (the hot path in
  // production). When an observer is present, the dispatch loop samples
  // `performance.now()` BEFORE `dequeueToProcessing` so the claim-check
  // READ falls inside the measured per-message interval, and stamps the
  // `dispatch-start` mark and the dequeue leg's start mark with that
  // pre-dequeue sample once the runId is known.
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
  // Resolve the consumed-dedup retention horizon once at the bindings
  // edge (the layer that owns the operator config); every markConsumed
  // is threaded the concrete value. See `WorkflowSupervisorBindings.
  // consumedRetentionMs` for the operator-owned invariant.
  const consumedRetentionMs =
    bindings.consumedRetentionMs ?? DEFAULT_CONSUMED_RETENTION_MS;
  // Resolve the spawn ready-handshake timeout and its timers once at the
  // bindings edge. The timers reuse the same injectable pair the drain
  // path resolves (`bindings.setTimer`/`clearTimer`); the ready-timeout
  // race and its kill-escalation drive them, and tests substitute a
  // deterministic timer through the same bindings.
  const readyTimeoutMs = bindings.readyTimeoutMs ?? DEFAULT_READY_TIMEOUT_MS;
  const readySetTimer = bindings.setTimer ?? defaultSetTimer;
  const readyClearTimer = bindings.clearTimer ?? defaultClearTimer;
  // Resolve the crash-loop guard bounds once at the bindings edge (the
  // layer that owns the operator config). The stable-run reset timer
  // reuses the same injectable `setTimer`/`clearTimer` pair as the ready
  // handshake, and the wall clock reuses the recycle-policy `now` seam, so
  // tests drive the whole guard deterministically through existing knobs.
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
   * Resolved on every successful `enqueueInbox`; the dispatch loop
   * awaits this promise after a null dequeue so it returns to
   * dequeueing the moment a fresh entry lands. Replaced with a fresh
   * promise on every wake so the loop's next iteration starts from a
   * clean signal.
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
   * Cached per-spawn context the recycle path needs to respawn the
   * child against the same definition. Populated on `spawn(opts)`;
   * cleared on `shutdown`. The recycle path never mutates the
   * `definitionHash`: a deployment keeps it for its life, and a
   * different definition means a new deployment with its own supervisor.
   */
  let spawnContext: SpawnContext | null = null;
  /**
   * The step ids the host derived from the first child's verified
   * definition. Set once, while `spawn` is still starting that child or
   * `restoreInStandby` restores its standby, and kept for the deployment's
   * life: every later child reports a definition with the same approved hash.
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
  // Mutual-exclusion latch shared by every respawn path (operator/policy/
  // self recycle and crash-respawn). `runRespawn` owns the set/clear; each
  // caller owns the contention read because the two paths diverge on
  // contention (recycle throws, crash-respawn declines silently).
  let respawnInProgress = false;
  // A standby attempt in progress. Dispatch and signals go on until the child
  // reports it is quiet; `frozen` then holds them back for the final check,
  // and `fence` queues the child's repository writes until the child is
  // stopped, so the log the child reported quiet on is the log it leaves.
  type StandbyAttempt = {
    readonly generation: number;
    readonly abandon: AbortController;
    readonly outcome: Promise<StandbyOutcome>;
    readonly settled: Promise<void>;
    progress: PromiseWithResolvers<undefined>;
    frozen: PromiseWithResolvers<undefined> | null;
    fence: ProxiedWriteRequest[] | null;
    // Set when the host abandons the standby attempt, which leaves nobody else
    // to run a child it already stopped.
    wakeIfStopped: boolean;
    // Set when the child exits on its own while the standby attempt runs.
    childExited: boolean;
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
  type QuietCheck = Pick<
    StandbyAttempt,
    "generation" | "abandon" | "childExited" | "minQuietMs"
  >;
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
  // Repository writes the child has asked for, so a standby attempt can tell
  // that the child wrote after it reported quiet.
  let childWrites = 0;
  let deliveringSignals = 0;
  // The cohort whose dispatch loop is delivering mail. A retired loop that
  // finishes late must not clear the mark of the loop that replaced it.
  let dispatching: AbortController | null = null;
  // Monotonic child-cohort generation, bumped atomically with each
  // transition to `running` (initial spawn and every respawn's
  // `installNewChild`). The exit-watcher captures the generation it was
  // armed for; a watcher whose generation is no longer current is stale
  // (a newer child already superseded it) and is ignored. Generation plus
  // the phase guard plus `respawnInProgress` together classify every child
  // exit as planned or unexpected without a separate per-handle marker.
  let childGeneration = 0;
  // An unexpected child exit that could not be handled the instant it was
  // observed (a respawn was already in flight). Recorded generation-tagged
  // and drained by `maybeHandleChildExit` once `runRespawn` clears the
  // latch; a pending exit for a superseded generation is dropped as stale.
  let pendingChildExit: { generation: number; reason: string } | null = null;
  // The generation whose child last exited. While it is still current, the
  // child is gone: its respawn waits out the backoff, or it stopped for
  // standby.
  let exitedGeneration: number | null = null;
  // Monotonic timestamps (ms, from `crashNow`) of recent unexpected exits,
  // pruned to `crashLoopWindowMs`. The crash-loop guard latches when the
  // count within the window reaches `crashLoopMaxCount`.
  const crashTimestamps: number[] = [];
  // Handle for the armed stable-run reset timer (or null). Cleared and
  // re-armed on every transition to `running`; cleared on teardown.
  let stableRunResetTimer: unknown = null;
  // Current exponential respawn backoff (ms). Advances by doubling on each
  // respawn (capped at `respawnBackoffMaxMs`) and resets to the initial
  // value when a respawned child runs stably. See `waitRespawnBackoff`.
  let respawnBackoffMs = respawnBackoffInitialMs;
  // Every armed backoff wait: the injected timer handle plus the promise
  // resolver, so a shutdown can cancel all of them and unblock the parked
  // respawn coroutines (each then bails at its phase/generation re-check).
  // A SET, not a single slot: more than one coroutine can be parked at once
  // -- a recycle can install a fresh, live child DURING one crash's backoff
  // wait, and that child crashing parks a second coroutine. A single slot
  // would drop the earlier one's timer and leak it past shutdown.
  const respawnBackoffWaits = new Set<{
    timer: unknown;
    resolve: () => void;
  }>();

  // =====================================================================
  // CRASH-RESPAWN -- auto-recovery from an unexpected workflow-process exit
  // =====================================================================
  //
  // An UNEXPECTED child exit (crash, OOM, panic, signal -- not a
  // supervisor-initiated shutdown, drain, or recycle) is detected by
  // watching `handle.exited`, the only universal death signal: a clean
  // process death ends the IPC channel readers without a protocol-level
  // crash callback (see `onChildCrash`). `armChildForRunning` arms that
  // watcher and bumps `childGeneration` on every transition to `running`;
  // an exit is classified as unexpected iff its generation is still current
  // AND the phase is still `running` (a planned kill is observed in a
  // non-running phase, or against a superseded generation).
  //
  // On an unexpected exit `handleUnexpectedChildExit` runs: it records the
  // crash against the crash-loop guard and either
  //   - RESPAWNS -- after an exponential backoff (`waitRespawnBackoff`,
  //     1s doubling to a 30s cap), it reuses the recycle path's
  //     `runRespawn` with a no-op drain (the child is already dead) so the
  //     stranded-mail replay and fresh-child spawn happen exactly as a
  //     recycle's do; or
  //   - LATCHES -- once the guard trips (`crashLoopMaxCount` exits within
  //     `crashLoopWindowMs`), it tears down to the terminal `crash-looping`
  //     phase and commits a `RunFailed` for the deployment's run so the
  //     crash-loop is durably observable as a failed run status.
  //
  // A respawned child that survives `crashLoopStableResetMs`
  // (`armStableRunResetTimer`) resets both the crash counter and the
  // backoff. The backoff wait sits OUTSIDE the `respawnInProgress` latch,
  // so the generation re-check after the wait is what stops a recycle that
  // installed a fresh cohort mid-wait from being respawned a second time.
  // Full policy: `packages/workflow-host/README.md` "Respawn policy".

  // A protocol violation on a live cohort's control or event channel. The
  // channel receiver ends its iterator and invokes this; a clean process
  // death does NOT (it just ends the reader with no crash callback), so
  // the exit-watcher on `handle.exited` is the universal death signal and
  // this path only covers the frame-level violations the receiver detects.
  // On the live (`running`) cohort, force the child down so its `exited`
  // fires the exit-watcher and the crash flows through the SAME
  // respawn/crash-loop path a clean death takes -- a violation that emits a
  // garbage frame just before dying must not divert to `stopped` while a
  // clean SIGKILL respawns. In any other phase the owning lifecycle path
  // (spawn handshake, recycle reap, standby, shutdown) owns teardown.
  function onChildCrash(reason: string): void {
    if (state.phase === "standby" && !respawning()) {
      logger.info`workflow-process channel ended after the child was put in standby: ${reason}`;
      return;
    }
    if (state.phase === "running") {
      logger.error`workflow-process channel crash on live cohort; forcing child down to respawn: ${reason}`;
      state.handle.kill();
      return;
    }
    logger.error`workflow-process channel crash: ${reason}`;
    // Only a crash during a respawn is a self-termination the host must
    // reclaim: `running` took the kill branch above, and its exit reaches the
    // crash-loop latch; the deploy unwind owns a failed `starting`, and
    // `stopping` is already tearing down. An allowlist, so a new phase defaults
    // to no self-termination.
    const selfTerminated = respawning();
    void shutdownInternal({ reason, selfTerminated });
  }

  // Prune crash timestamps older than the sliding window relative to `nowMs`.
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

  // Arm (or re-arm) the stable-run reset for the cohort that just reached
  // `running`. If that same cohort is still live, or stopped for standby, when
  // the timer fires, the run has been stable for `crashLoopStableResetMs` and
  // the crash counter is cleared so a flap-then-stabilize sequence does not
  // latch. A crash before the timer fires re-arms it for the next cohort;
  // teardown clears it.
  function armStableRunResetTimer(generation: number): void {
    clearStableRunResetTimer();
    stableRunResetTimer = readySetTimer(() => {
      stableRunResetTimer = null;
      if (
        generation === childGeneration &&
        (state.phase === "running" || state.phase === "standby")
      ) {
        // The cohort ran stably: reset both the crash counter and the
        // exponential backoff so a flap followed by stability starts over.
        crashTimestamps.length = 0;
        respawnBackoffMs = respawnBackoffInitialMs;
      }
    }, crashLoopStableResetMs);
  }

  // Wait the current respawn backoff before a respawn. The wait uses the
  // injected timer so tests drive it deterministically, and is cancellable:
  // `cancelRespawnBackoffWaits` (called on shutdown) clears the timer and
  // resolves the promise early so the parked respawn coroutine unblocks and
  // bails at its phase/generation re-check rather than sleeping out a full
  // 30s backoff against a torn-down supervisor.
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

  // Cancel every armed backoff wait. Idempotent: an empty set is a no-op,
  // and each entry's own fire path has already removed it.
  function cancelRespawnBackoffWaits(): void {
    for (const entry of respawnBackoffWaits) {
      readyClearTimer(entry.timer);
      entry.resolve();
    }
    respawnBackoffWaits.clear();
  }

  // Bump the generation and arm the `handle.exited` watcher for a child
  // that just became the `running` cohort. Called atomically with the
  // state swap to `running` (no await between the swap and this call).
  // `exited` resolving OR rejecting both mean the process is gone. The
  // stable-run reset timer is NOT armed here: on the pristine first spawn
  // there is no crash counter to reset, so it is armed only after a
  // respawn (see `handleUnexpectedChildExit`).
  function armChildForRunning(handle: SubprocessHandle): void {
    childGeneration += 1;
    const generation = childGeneration;
    void handle.exited
      .then(() => {
        onChildExited(generation, "workflow-process child exited");
      })
      .catch(() => {
        onChildExited(
          generation,
          "workflow-process child exited (exit promise rejected)",
        );
      });
  }

  // Record a child exit and try to act on it. Stale exits (a newer cohort
  // already installed) are dropped.
  function onChildExited(generation: number, reason: string): void {
    if (generation !== childGeneration) return;
    exitedGeneration = generation;
    if (standbyAttempt?.generation === generation) {
      standbyAttempt.childExited = true;
      noteStandbyProgress();
    }
    pendingChildExit = { generation, reason };
    maybeHandleChildExit();
  }

  // Drain a recorded child exit if the supervisor is in a state to act on
  // it. Declines (leaving the exit pending) while a respawn is in flight;
  // `runRespawn`'s `finally` re-invokes this after clearing the latch so
  // an exit observed during the respawn is not lost. A pending exit for a
  // superseded generation, or one observed after the deployment left the
  // `running` phase (shutdown/recycle owns that teardown), is dropped.
  function maybeHandleChildExit(): void {
    if (respawnInProgress) return;
    const pending = pendingChildExit;
    if (pending === null) return;
    if (pending.generation !== childGeneration) {
      pendingChildExit = null;
      return;
    }
    if (state.phase !== "running") return;
    pendingChildExit = null;
    void handleUnexpectedChildExit(pending.reason).catch((cause) => {
      // Fire-and-forget context (the exit-watcher has no caller to catch
      // this). `runRespawn` already ran its own failure teardown to a
      // terminal state before rethrowing, so the deployment is not wedged;
      // surface the failure and stop.
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`crash-respawn handling failed; deployment torn down: ${message}`;
    });
  }

  // The RunFailed tombstone of a deployment that stopped itself.
  async function commitDeploymentRunFailed(
    atMs: number,
    message: string,
  ): Promise<void> {
    // `anchorRunId` and the tombstone's `runId` are DISTINCT ids and must not
    // be conflated. `bindings.anchorRunId` is the workflow-run repo slug
    // (`workflowRunRepoIdForAddress`), which the supervisor principal's authz
    // check keys on (`repoId.id === anchorRunId`). The RunFailed must land on
    // the deployment's ONE top-level run, whose id is the local part of the
    // deployment's mail address (`deriveWorkflowRunId`) -- the same id the
    // dispatch loop writes every run event under. For a domain like
    // `integration.interchange` the two ids differ (the repo slug carries a
    // domain suffix), so writing the tombstone under the repo slug would
    // strand it in a run subtree no reader consults.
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

  // Handle one unexpected child exit: record it against the crash-loop
  // guard and either latch the deployment (guard tripped) or respawn.
  async function handleUnexpectedChildExit(reason: string): Promise<void> {
    if (state.phase !== "running" || spawnContext === null) {
      // Raced a shutdown/recycle between the drain check and here; the
      // owning lifecycle path handles teardown.
      return;
    }
    // A cohort that just crashed did not earn a stability reward: disarm its
    // stable-run reset timer up front so it cannot fire during the backoff
    // wait below (where the phase is still `running` and the generation is
    // still this dead cohort's -- exactly the state the timer's own guard
    // reads as "alive and stable") and wrongly clear the crash counter.
    clearStableRunResetTimer();
    // Capture the crashing cohort's generation. If a recycle or policy
    // respawn installs a fresh cohort while the backoff wait below is
    // parked, the generation advances and this handler must NOT respawn
    // that healthy cohort -- the post-wait guard bails on the mismatch.
    const armedGeneration = childGeneration;
    const nowMs = crashNow();
    crashTimestamps.push(nowMs);
    pruneCrashTimestamps(nowMs);
    if (crashTimestamps.length >= crashLoopMaxCount) {
      // Crash-loop latch. The deployment stops respawning and tears down
      // to the terminal `crash-looping` state so a rapidly-flapping child
      // cannot saturate the host.
      const crashCount = crashTimestamps.length;
      logger.error`workflow-process crash-looped: ${String(crashCount)} unexpected exits within ${String(crashLoopWindowMs)}ms; stopping the deployment (${reason})`;
      // The RunFailed tombstone is the SOLE durable, externally-queryable
      // signal of the crash-loop (the `crash-looping` phase is in-memory
      // only). Shutdown commits it once teardown has quiesced the drain
      // accumulators, so no escalation commit races this write, and before
      // it resolves or reports the self-termination, so a host that then
      // reads the deployment's history finds it. Best-effort: the deployment
      // is already terminal, so the write not landing costs observability,
      // not correctness.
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
    // A recycle/policy respawn, or a shutdown, may have run during the
    // backoff wait. Bail unless THIS dead cohort is still the current
    // running one: the generation guard prevents respawning a healthy
    // cohort a recycle just installed, and the phase guard prevents acting
    // after teardown. No await separates this re-check from `runRespawn`'s
    // synchronous `respawnInProgress` set, so nothing can interleave.
    if (
      childGeneration !== armedGeneration ||
      state.phase !== "running" ||
      spawnContext === null
    ) {
      // The backoff above announced a respawn before parking. Report the bail
      // too, so a deployment that stops respawning does not leave an operator
      // with a promised respawn and no record of what happened to it.
      logger.info`respawn backoff elapsed but the crashed cohort is no longer the running one; skipping respawn (phase=${state.phase}, armed generation ${String(armedGeneration)}, current generation ${String(childGeneration)}): ${reason}`;
      return;
    }
    const priorRunning = state;
    const priorContext = spawnContext;
    // Advance the backoff only now that a respawn is actually happening, so
    // a bail above does not inflate the wait for a respawn that never ran.
    respawnBackoffMs = Math.min(respawnBackoffMs * 2, respawnBackoffMaxMs);
    await runRespawn({
      origin: "crash",
      reason,
      prior: priorRunning,
      priorContext,
      // The child is already dead: there is nothing to drain, and
      // `runRespawn`'s kill step is a no-op on a dead handle. The replay
      // step still runs, moving mail stranded mid-flight that no live run
      // took back to the inbox tail before dispatch resumes.
      drain: async () => undefined,
    });
    // The respawned child is now the running cohort. Arm the stable-run
    // reset against its generation: if it survives `crashLoopStableResetMs`
    // the crash counter and backoff reset, so a flap followed by stability
    // does not latch on a later, unrelated crash.
    armStableRunResetTimer(childGeneration);
  }

  // Eager per-run mailbox (§3b inbound). On arrival the supervisor commits each
  // fresh inbound message into the deployment's substrate-backed INBOX and fires
  // a one-way `mailbox.notify` to the child, so a step agent's `watch` /
  // `mail_wait` observes the arrival mid-turn -- decoupled from the FIFO claim-
  // check dispatch that resolves a run's step input. The supervisor is the sole
  // mailbox writer; the store is its long-lived in-memory mirror over the
  // committed `mailbox/INBOX/` subtree, constructed lazily on the first arrival.
  const mailboxWritePrincipal: WorkflowRunSupervisorPrincipal = {
    kind: "supervisor",
    anchorRunId: bindings.anchorRunId,
  };
  let mailboxStore: SubstrateMailboxStore | null = null;
  // Claim-check identity -> assigned mailbox uid, so a message dispatched as a
  // turn can be flagged \Seen/$Processed by uid. In-memory only: a missing entry
  // (a restart, an arrival whose eager commit failed, or an already-processed
  // message whose entry was pruned) skips the flag mark, which is a cosmetic
  // IMAP flag, never a delivery guarantee. `markMailboxProcessed` prunes an
  // entry once its mark completes, so the map holds only messages awaiting the
  // flag mark rather than growing for the deployment's life.
  const mailboxUidByIdentity = new Map<string, number>();
  // Serializes every mailbox mutation (lazy construction, the arrival
  // append+flush, the dispatch flag mark) so concurrent arrivals and a fire-and-
  // forget flag mark never interleave against the shared in-memory mirror.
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

  // The long-lived mirror drops a message's raw bytes on flush and cannot
  // read them back: its committed-read snapshot was pinned when the mirror
  // opened. A fetch or a search opens a fresh
  // snapshot, which resolves the committed `<uid>.eml`. Pending mirror writes
  // are flushed first so that snapshot includes them.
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
      // The header's own id, so this envelope's id and the
      // `inReplyTo`/`references` below come from one parser -- a second
      // reader here would split a parent from its reply.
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
   * Eager-commit one freshly-arrived inbound message into the deployment's
   * substrate mailbox, then notify the child. Runs on the mail-arrival path,
   * before and independent of FIFO dispatch, so a step agent's `mail_wait`
   * observes the message mid-turn. Best-effort: the claim-check inbox is the
   * durable delivery contract, so a decode or substrate fault here is logged
   * loudly and never withholds the mail's ack -- the message still reaches the
   * agent as its turn's step input via `trigger.fire`. The `mailbox.notify` is
   * sent only AFTER the append is flushed, so the child reads committed state.
   */
  async function commitInboundToMailbox(
    identity: string,
    messageId: string,
    rawMessage: Uint8Array,
  ): Promise<void> {
    try {
      await runMailboxExclusive(async () => {
        // The caller gates on a fresh `enqueued` outcome, so a redelivery never
        // reaches here; this guard is belt-and-suspenders against a double
        // append of the same message.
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
   * Flag a dispatched message's mailbox entry \Seen/$Processed. Fire-and-forget
   * off the dispatch critical path: the flag is a cosmetic IMAP marker, so a
   * missing uid (no eager mailbox entry) or a substrate fault is logged and
   * dropped, never failing the turn.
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
        // The id->uid mapping exists only to flag this message once. After the
        // mark runs (or the message is already gone), the entry is dead weight,
        // so drop it to bound the map over a long-lived conversational mailbox.
        // Redelivery dedup is owned by the durable inbox index, not this map.
        // The delete runs inside the exclusive section so it never interleaves
        // with the arrival path's `has(identity)` check.
        mailboxUidByIdentity.delete(identity);
      }
    }).catch((cause) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`mailbox flag mark failed for ${identity} (uid ${String(uid)}): ${message}`;
    });
  }

  // Resolves once the inbound mail is durably accepted (its inbox write landed
  // or the message was already durably present); rejects when it was not (a
  // phase where the deployment is not accepting mail, a transient enqueue
  // failure, or a stale refusal). The host propagates that settlement to the
  // wire, so resolution is the durable-receipt ACK signal and rejection is the
  // WITHHOLD signal -- a withheld message is redelivered by the hub.
  async function onMailMessage(delivery: InboundDelivery): Promise<void> {
    // Every inbound mail flows through the FIFO inbox claim-check
    // queue, regardless of the supervisor's current phase. The
    // dispatch loop (started by `spawn()` and restarted by the
    // recycle path's `installNewChild`) drains the inbox in arrival
    // order and forwards each entry to the child as a `trigger.fire`.
    //
    // The substrate's per-repo lock serializes concurrent enqueues
    // against drains and replays; arrival ordering is preserved by
    // the envelope's `receivedAt` prefix on the inbox filename.
    if (
      state.phase === "idle" ||
      state.phase === "stopping" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    ) {
      // The host's higher-level lifecycle is already tearing the deployment
      // down; nothing is enqueued. Reject rather than silently drop so the
      // ack is WITHHELD and the hub redelivers -- a later generation (or a
      // recycle-installed dispatch loop) may accept it, and a permanently
      // torn-down address exhausts the hub's bounded retry budget instead of
      // losing a message a transiently-idle deployment would have taken.
      throw new Error(
        `inbound mail not accepted: supervisor phase is "${state.phase}"`,
      );
    }
    let waiting: boolean;
    try {
      waiting = await enqueueInboundMail(delivery);
    } catch (cause) {
      // Both branches WITHHOLD (rethrow); the split only sets log severity so
      // a stale refusal surfaces as its own loud signal rather than blending
      // into ordinary enqueue-failure noise. The ack/withhold decision is the
      // rethrow itself, never this classification.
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
    // Inline the raw mail bytes on the claim-check envelope so the
    // workflow-process child can recover its step input at
    // `trigger.fired` time. The supervisor is the sole mail owner (§3a)
    // and has no separate durable byte store the child reads; the bytes
    // survive the inbox->processing transition verbatim and are dropped
    // when `markConsumed` writes the dedup index.
    const rawMessageBase64 = base64Encode(delivery.rawMessage);
    // D2 leg: `enqueueInbox` runs in `onMailMessage` BEFORE dispatch, so
    // it is paid OUTSIDE the dispatch-start..reply-produced window -- its
    // growth is invisible to the 4.7 bracket. This leg mark is keyed by the
    // messageId, the same per-message key every in-window leg uses, so the
    // D2 per-message OLS fit groups the enqueue leg with the rest.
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
      // Eager-commit the fresh message into the per-run mailbox and notify the
      // child BEFORE waking dispatch, so a step agent's mail_wait can observe
      // it committed. Non-fatal by contract: the enqueue above already secured
      // the durable delivery, so this never withholds the ack.
      await commitInboundToMailbox(
        claimCheckIdentity(outcome.envelope),
        messageId,
        delivery.rawMessage,
      );
      wakeDispatch();
      return true;
    }
    // A redelivery of a message already durably present acks without a new
    // entry. Surface it so an at-least-once redelivery being made
    // effectively-once is observable.
    logger.info`inbound mail ${messageId} already durably present (${outcome.reason}); acknowledging without enqueuing it again`;
    const inInbox =
      outcome.reason === "duplicate" || outcome.reason === "already_inbox";
    // The earlier delivery can have landed the entry and then failed before
    // it woke dispatch.
    if (inInbox) wakeDispatch();
    return inInbox;
  }

  /**
   * Pump child-initiated upstream control frames after `ready` has
   * landed. The supervisor's primary `waitForReady` consumed the
   * `ready` frame and returned; this generator continues the iterator
   * and recognises the upstream variants the protocol allows from the
   * child (today: `recycle.request`). Any frame the supervisor does
   * not recognise on the upstream side is dropped after a logged
   * warning -- the receiver iterator already validated the envelope
   * and signature.
   */
  async function pumpUpstreamControl(
    iter: AsyncGenerator<ControlPayload, void, void>,
    cohortBroadcaster: TerminalBroadcaster,
  ): Promise<void> {
    for await (const payload of iter) {
      if (payload.type === "input.taken") {
        const input = inputCommits.get(payload.data.requestId);
        inputCommits.delete(payload.data.requestId);
        // A declined delivery leaves the run waiting on that input.
        if (input !== undefined && input !== null && !payload.data.committed)
          releaseTakenInput(input);
        if (payload.data.requestId === dispatchRequestId) {
          // A declined input leaves its mail untaken, which refuses a standby
          // attempt as mail still in the inbox does.
          if (payload.data.committed) untakenMail = null;
          dispatchRequestId = null;
          dispatchAnswer?.(payload.data.committed);
          dispatchAnswer = null;
        }
        settleUnansweredMail(payload.data.requestId, payload.data.committed);
        noteStandbyProgress();
        continue;
      }
      if (payload.type === "cancel.prepared") {
        const pending = pendingCancellations.get(payload.data.requestId);
        if (pending?.broadcaster === cohortBroadcaster)
          pending.resolve(payload.data.error);
        continue;
      }
      if (payload.type === "recycle.request") {
        logger.info`workflow-process self-initiated recycle.request: ${payload.data.reason}`;
        // Run the recycle off the iterator's loop so the iterator can
        // continue draining frames the supervisor's drain step will
        // produce. The recycle path tears the iterator down via the
        // existing kill of the child handle.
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
        childWrites += 1;
        if (standbyAttempt !== null && standbyAttempt.fence !== null) {
          standbyAttempt.fence.push({ kind: "prefix", data: payload.data });
          continue;
        }
        // Run the write off the iterator's loop so the iterator can
        // continue draining other upstream frames (notably the
        // substrate.merge.response that resolves the merge round-trip
        // for this very write -- if the loop were blocked here, the
        // merge response could not be consumed and the write would
        // deadlock).
        ownDetachedWrite(
          handleSubstrateWriteRequest({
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
        childWrites += 1;
        if (standbyAttempt !== null && standbyAttempt.fence !== null) {
          standbyAttempt.fence.push({ kind: "delta", data: payload.data });
          continue;
        }
        // Off the iterator's loop for the same reason as
        // `substrate.write.request`: the delta response must still drain.
        ownDetachedWrite(
          handleSubstrateWriteRequest({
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
        // Resume the pending round-trip with the child's response. The
        // handler resolves a per-write awaiter inside the substrate write
        // handler's merge or delta callback.
        resolveChildWriteResponse(payload);
        continue;
      }
      if (payload.type === "outbound.message") {
        // OUTBOUND half of mailbox ownership (§3a). The child produced a
        // reply or invoked a mail-send tool; the supervisor is the sole
        // mail owner and performs the actual signed send through the
        // host's real transport. Run it off the iterator's loop so the
        // iterator keeps draining other upstream frames while the host
        // transport assembles and signs the mail; the handler owns the
        // `outbound.result` reply that resolves the child's awaiter.
        void handleOutboundMessage(payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`outbound.message handler crashed: ${message}`;
        });
        continue;
      }
      if (payload.type === "mail.compose.request") {
        // Run code asked for a signed message to post to the hub itself.
        // Run it off the iterator's loop like a send; the handler owns the
        // `mail.compose.response` reply.
        void handleMailCompose(payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`mail.compose.request handler crashed: ${message}`;
        });
        continue;
      }
      if (payload.type === "mailbox.mutate.request") {
        // INBOUND half of mailbox ownership (§3b). The child asked the
        // supervisor -- the sole mailbox writer -- to apply a flag write or
        // expunge. Run it off the iterator's loop so the iterator keeps
        // draining while the store flushes; the handler owns the
        // `mailbox.mutate.response` reply that resolves the child's awaiter.
        ownDetachedWrite(
          handleMailboxMutation(payload.data).catch((cause) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`mailbox.mutate.request handler crashed: ${message}`;
          }),
        );
        continue;
      }
      if (payload.type === "mailbox.call.request") {
        // A mailbox read, append, or refusal. Run it off the iterator so
        // the pump keeps draining; the handler owns the
        // `mailbox.call.response` that answers the request.
        void handleMailboxCall(payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`mailbox.call.request handler crashed: ${message}`;
        });
        continue;
      }
      if (payload.type === "terminal.event") {
        // The workflow-process child mirrors every terminal-run commit
        // over the control IPC. Fan it out to the COHORT'S broadcaster
        // -- captured at pump-start time, not resolved dynamically
        // against the supervisor's current `state`. The pump is one-
        // to-one with its cohort's `controlIncoming` iterator: a
        // buffered `terminal.event` the OLD child emitted before kill
        // landed must NEVER route to the NEW cohort's broadcaster.
        // Every run shares the stable runId (the deployment mail
        // address), so an OLD-cohort frame and a NEW-cohort run collide
        // on that id by construction (the recycle/replay case); without
        // this binding the stale frame would falsely settle the NEW
        // cohort's `waitForRunTerminalOrPark` and commit `markConsumed`
        // on a run still in flight. The broadcaster's own `dispose()`
        // on cohort teardown turns post-dispose notify into a no-op,
        // so a stale frame dequeued after the cohort was torn down
        // drops cleanly without leaking into any successor cohort.
        const event = terminalEventFromPayload(payload.data);
        cohortBroadcaster.notify(payload.data.runId, event);
        terminalRunIds.add(payload.data.runId);
        consumeOwnedMessages(payload.data.runId);
        // Clean up cohort tracking for the terminated run. Self-discovered
        // runs have no dispatch-loop entry, so their cleanup happens here.
        cohortRunIds.delete(payload.data.runId);
        runInputChannels.delete(payload.data.runId);
        takenInputs.delete(payload.data.runId);
        continue;
      }
      if (
        (payload.type === "park.release" || payload.type === "park.notify") &&
        cohortReplaced(cohortBroadcaster)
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
        // The workflow-process child reported a control-plane suspension: an
        // agent step parked on a reserved `signalName(correlationId)` channel.
        if (payload.data.parkKind === "input") {
          // Input parks are owned by the supervisor, not the hub. Register
          // cohort membership BEFORE caching the correlationId so a run is
          // never a channel-without-cohort entry (the routing-hygiene
          // invariant); a live run that parked is always in cohortRunIds
          // already, so this is idempotent belt-and-suspenders. Cache the
          // correlationId so the dispatch loop can fire signal.deliver on
          // subsequent mail without a substrate round-trip.
          cohortRunIds.add(payload.data.runId);
          runInputChannels.set(payload.data.runId, {
            correlationId: payload.data.correlationId,
            parkKind: "input",
          });
          // Stop any drain accumulator for a run that has parked. Input parks
          // own this because a drain arms no accumulator for a run that already
          // holds an input channel; an approval park never carries one, so its
          // drain interaction is a separate concern and stays out of this arm.
          const accumulator = drainAccumulators.get(payload.data.runId);
          if (accumulator !== undefined) {
            accumulator.stop();
            drainAccumulators.delete(payload.data.runId);
          }
        } else if (payload.data.parkKind === "approval") {
          // Approval parks are hub-registered through the shared
          // `registerSuspension` transform.
          registerSuspension({
            runId: payload.data.runId,
            correlationId: payload.data.correlationId,
            parkKind: "approval",
            ...(payload.data.snapshot !== undefined
              ? { snapshot: payload.data.snapshot }
              : {}),
          });
        } else {
          // A `signal-relay` park is relayed down into the body child by the
          // section runtime and is never hub-registered, so it does not ride
          // `park.notify`. One arriving here is a protocol violation; log and
          // drop rather than mis-registering it as an approval.
          logger.error`park.notify for run ${payload.data.runId} carried parkKind=${payload.data.parkKind}, which is not a hub-registered kind; dropping`;
        }
        // A park of ANY kind suspends the run, so a dispatch loop waiting on
        // `waitForRunTerminalOrPark` after firing the trigger (or delivering
        // the last signal) must be released here regardless of park kind. An
        // approval park that only registered its suspension would leave that
        // loop hanging to the terminal-or-park backstop. Bump the park
        // generation BEFORE resolving the waiter: a dispatch loop that captured
        // `sinceGen` for this run must see the newer generation both when its
        // armed waiter fires here and when it re-reads the generation after
        // arming (the check-after-register).
        parkGenerations.set(
          payload.data.runId,
          (parkGenerations.get(payload.data.runId) ?? 0) + 1,
        );
        // Wake any dispatch loop waiting for this run to park.
        resolveParkNotifyWaiter(payload.data.runId);
        consumeOwnedMessages(payload.data.runId);
        continue;
      }
      if (payload.type === "quiet.response") {
        // A response for a query the standby attempt already gave up on is
        // dropped.
        const settle = pendingQuietQueries.get(payload.data.requestId);
        pendingQuietQueries.delete(payload.data.requestId);
        settle?.({ ...payload.data, writes: childWrites });
        continue;
      }
      if (payload.type === "parked-correlations.response") {
        // The child answered a `reEmitParkedCorrelations` query. Resolve the
        // awaiting driver; a response with no pending entry (the query already
        // timed out and dropped it) is logged and dropped, never thrown, so it
        // cannot tear the pump down.
        resolveParkedResponse(payload.data);
        continue;
      }
      if (payload.type === "resumed.runs") {
        // The child self-discovered runs from the substrate after reconnect
        // or recycle. Seed cohort tracking so drain accumulators and dispatch
        // routing account for runs the supervisor did not personally fire.
        for (const runId of payload.data.runIds) {
          cohortRunIds.add(runId);
        }
        continue;
      }
      logger.warn`workflow-process upstream control payload ignored: type=${payload.type}`;
    }
  }

  // Pending merge and delta round-trips keyed by the child's `requestId`.
  // The substrate-write handler installs an entry under each `requestId`
  // before emitting `substrate.merge.request` or `substrate.delta.request`
  // upstream; the matching response resolves the awaiter so the
  // supervisor's merge or delta callback continues. The entry stays alive
  // only across one round-trip; the substrate may invoke the callback
  // multiple times per write (per-repo lock retry semantics), so a fresh
  // requestId-scoped allocator-per-merge-call is used.
  type ChildWriteContent = {
    files: Record<string, string | Uint8Array>;
    deletes: readonly string[];
  };
  type PendingMerge = {
    resolve: (
      result:
        | ({ ok: true } & ChildWriteContent)
        | { ok: false; reason: string },
    ) => void;
  };
  const pendingMerges = new Map<string, PendingMerge>();
  // Aborted once a child exits, so a wait on it ends without each one
  // subscribing to `exited` and staying subscribed after it is answered.
  const childExitSignals = new WeakMap<SubprocessHandle, AbortSignal>();
  function childExitSignal(handle: SubprocessHandle): AbortSignal {
    let signal = childExitSignals.get(handle);
    if (signal === undefined) {
      const exited = new AbortController();
      const abort = (): void => {
        exited.abort();
      };
      void handle.exited.then(abort, abort);
      signal = exited.signal;
      childExitSignals.set(handle, signal);
    }
    return signal;
  }
  const pendingCancellations = new Map<
    string,
    {
      broadcaster: TerminalBroadcaster;
      resolve: (error: string | undefined) => void;
    }
  >();
  let cancellationSeq = 0;
  const cancellationCommits = new Set<Promise<CancelCommitInfo>>();
  // Drain deadlines' cancellations, which outlive the accumulator a standby
  // stop or a recycle drops.
  const drainCancellations = new Set<Promise<void>>();
  // Inputs sent to the child that it has not committed yet, by request, with
  // the run input a mail delivery went to. Its writes are dropped when a
  // standby attempt stops it, so a standby attempt waits for these.
  const inputCommits = new Map<string, RunInput | null>();
  // The input of each run that mail was last delivered to. History the child
  // read before it committed that input still shows the run waiting on it, so
  // a re-registration must not register it again.
  const takenInputs = new Map<string, string>();
  // A spawn's replay of `processing/` still running: mail it moves to the
  // inbox after a standby attempt stopped the child would reach no child.
  let processingReplayPending = false;
  let inputSeq = 0;
  // The mail the dispatch took out of the inbox, until the child commits it. A
  // standby attempt is refused while there is one: the stop reads only the
  // inbox, so nothing would wake the child for it. A pause keeps it, since the
  // respawn of its wake puts it back in the inbox.
  let untakenMail: UntakenMail | null = null;
  // Mail a failed dispatch left in processing/ that no run took, by claim-check
  // identity. The dispatch puts each back in the inbox, or rejects it, before
  // it takes other mail, and a standby attempt is refused until it has.
  const unsettledMail = new Map<string, UnsettledMail>();
  // How many times the dispatch of a mail has failed, by claim-check identity.
  const dispatchFailures = new Map<string, number>();
  // Mail whose dispatch failed before the child said whether it took it, by
  // the request that asks. It stays in processing/, since the child can still
  // commit it; the child's answer says whose it is.
  const unansweredMail = new Map<string, UntakenMail>();
  let settleWriteFailures = 0;
  // A failed boot or respawn replay can leave mail in processing/ until the
  // next respawn's replay puts it back. A standby stop would end the recycles
  // that respawn the child, so a standby attempt is refused until then. A
  // pause keeps it, since its wake is such a respawn.
  let replayLeftMail = false;
  let dispatchRequestId: string | null = null;
  // Takes the child's answer for the signal the dispatch delivered.
  let dispatchAnswer: ((committed: boolean) => void) | null = null;
  // The cohort whose dispatch is waiting on its run or on a standby attempt,
  // neither of which a standby attempt has to wait out.
  let dispatchWaiting: AbortController | null = null;
  // Mail a resumed run took before its child was replaced, by claim-check
  // identity. The dispatch that took it is gone, so it is consumed when the
  // run next parks or ends.
  const ownedMessages = new Set<string>();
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

  // Folds of runs that ended while a message was in dispatch. A fold is a
  // commit under the repository lock, so one started then would delay the
  // dispatch's own writes, such as the park of the run it waits on. They
  // start once no dispatch is in flight. A standby attempt starts them in
  // its final check, once the child reports every run quiet, and waits for
  // them, so its recorded tip holds them. An idle check, and a conditional
  // attempt before its final check, refuse while one waits. Shutdown starts
  // those its ending dispatch loops leave and waits for them; a fold queued
  // after the writes close is left to the boot sweep, which seals any run
  // whose fold did not land.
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

  // Every dispatch loop still running. A recycle moves `state` to the
  // replacement cohort while the retired loop finishes its last message.
  const dispatchLoops = new Set<Promise<void>>();

  function ownDispatchLoop(loop: Promise<void>): void {
    dispatchLoops.add(loop);
    const release = () => {
      dispatchLoops.delete(loop);
    };
    void loop.then(release, release);
  }

  /**
   * Reject every pending merge round-trip and every park-notify
   * waiter. Invoked on cohort transitions (shutdown, recycle's
   * `installNewChild`) so closures awaiting these promises do not
   * outlive the cohort that armed them. Without this, a
   * `handleSubstrateWriteRequest` mid-merge or a dispatch loop
   * waiting for park would sit on a resolver that the dying control
   * channel will never invoke.
   */
  function rejectCohortAwaiters(reason: string): void {
    for (const pending of pendingCancellations.values())
      pending.resolve(`cohort aborted: ${reason}`);
    pendingCancellations.clear();
    // A replaced child commits nothing more, and the next one reports a run
    // input it did not commit as one the run still waits on.
    for (const input of inputCommits.values())
      if (input !== null) releaseTakenInput(input);
    inputCommits.clear();
    for (const [requestId, entry] of pendingMerges) {
      pendingMerges.delete(requestId);
      entry.resolve({ ok: false, reason: `cohort aborted: ${reason}` });
    }
    for (const [requestId, entry] of pendingParkedQueries) {
      pendingParkedQueries.delete(requestId);
      entry.settle(null);
    }
    for (const [requestId, settle] of pendingQuietQueries) {
      pendingQuietQueries.delete(requestId);
      settle(null);
    }
    for (const [runId, resolve] of parkNotifyWaiters.entries()) {
      parkNotifyWaiters.delete(runId);
      resolve();
    }
    noteStandbyProgress();
  }

  function resolveChildWriteResponse(
    payload: Extract<
      ControlPayload,
      { type: "substrate.merge.response" | "substrate.delta.response" }
    >,
  ): void {
    const { data } = payload;
    const entry = pendingMerges.get(data.requestId);
    if (entry === undefined) {
      logger.warn`${payload.type} landed with no pending entry; requestId=${data.requestId} dropped`;
      return;
    }
    pendingMerges.delete(data.requestId);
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
      // `base64ToBytes` throws loudly on malformed child-supplied
      // content. This runs synchronously from `pumpUpstreamControl`'s
      // `for await`, so an escaping throw would tear the pump down and
      // stop draining every other upstream control frame for the
      // cohort. Mirror the child-side `decodeMergeRequest` hardening:
      // resolve the pending round-trip as a failure so the write handler
      // surfaces it as a structured substrate.write.response.
      const reason = cause instanceof Error ? cause.message : String(cause);
      entry.resolve({
        ok: false,
        reason: `supervisor ${payload.type}: decode failed: ${reason}`,
      });
      return;
    }
    entry.resolve({ ok: true, files, deletes });
  }

  // Stamp the deployment identity the supervisor owns onto a child-supplied
  // park and hand it to the host's suspension-register sink. Shared by the
  // `park.notify` arm (the happy-path emit) and `reEmitParkedCorrelations`
  // (the re-establishment re-emit). Best-effort: a throwing sink is logged,
  // not rethrown, so it cannot tear the upstream pump down or abort a re-emit
  // partway through the parked set. The sink (production: the sidecar) turns
  // the stamped registration into a `signal.correlation.register` frame the
  // hub co-writes the run's routing + approval rows from.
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

  // Pending `reEmitParkedCorrelations` queries keyed by the supervisor-minted
  // `requestId`. The driver installs an entry, sends `parked-correlations.
  // request`, and awaits; the matching `parked-correlations.response` resolves
  // it. Supervisor-minted (not child-echoed like `pendingMerges`) because the
  // supervisor originates this request; the counter lives in the factory
  // closure so a recycle does not reset it and let a late old-child response
  // resolve a new query.
  type ParkedCorrelations = Extract<
    ControlPayload,
    { type: "parked-correlations.response" }
  >["data"]["parked"];
  // Settle with the child's `parked` list, or `null` when the cohort is torn
  // down before it answers. Mirrors `pendingMerges`: a settle-with-sentinel,
  // never a reject, because a cohort abort is an ordinary outcome the driver
  // handles -- and Trigger A fires the driver concurrently with arbitrary
  // shutdown/recycle, so a rejection here would surface as an unhandled
  // rejection the moment a teardown aborts an in-flight auto-emit.
  type PendingParkedQuery = {
    settle: (parked: ParkedCorrelations | null) => void;
    onParked: ((parked: ParkedCorrelations) => void) | undefined;
  };
  const pendingParkedQueries = new Map<string, PendingParkedQuery>();
  let parkedQuerySeq = 0;
  // A child's quiet answer, with how many writes it had asked for when the
  // answer arrived: a later write means it is working again.
  type QuietAnswer = Extract<
    ControlPayload,
    { type: "quiet.response" }
  >["data"] & { writes: number };
  // Pending `quiet.request`s, settled with `null` when the cohort goes away.
  const pendingQuietQueries = new Map<
    string,
    (answer: QuietAnswer | null) => void
  >();
  let quietQuerySeq = 0;

  function resolveParkedResponse(
    data: Extract<
      ControlPayload,
      { type: "parked-correlations.response" }
    >["data"],
  ): void {
    const entry = pendingParkedQueries.get(data.requestId);
    if (entry === undefined) {
      logger.warn`parked-correlations.response landed with no pending entry; requestId=${data.requestId} dropped`;
      return;
    }
    pendingParkedQueries.delete(data.requestId);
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
    // No-op (NOT throw) when the child is not addressable. `deliverSignal`
    // throws on non-running/starting (including recycling) because it points a
    // write at the dying child's closing pipe and wants the caller to retry;
    // this driver's contract is the opposite -- the next re-establishment
    // re-drives it -- so skipping recycling and letting the next spawn's
    // re-emit cover it is correct here, not a missed guard.
    if (state.phase !== "running" && state.phase !== "starting") {
      logger.info`reEmitParkedCorrelations: child not addressable (phase=${state.phase}); skipping`;
      return;
    }
    // Registered from the pump as the answer lands, before it reads the
    // child's next payload: a `park.release` the child sent after its answer
    // then finds these registers to cancel. A failed query is re-driven by
    // the next re-establishment.
    await queryParkedCorrelations(
      state.controlSender,
      registerParkedCorrelations,
    );
  }

  // Ask the child which correlations its runs are parked on: `timeout` when it
  // does not answer in time, `unreachable` when the send fails or the cohort
  // is torn down before it answers.
  async function queryParkedCorrelations(
    controlSender: ControlChannelSender,
    onParked?: (parked: ParkedCorrelations) => void,
  ): Promise<ParkedCorrelations | "timeout" | "unreachable"> {
    const requestId = `pc-${String((parkedQuerySeq += 1))}`;
    const responded = new Promise<ParkedCorrelations | null>((resolve) => {
      pendingParkedQueries.set(requestId, { settle: resolve, onParked });
    });
    // Watchdog: a wedged-but-alive child never tears its cohort down, so the
    // cohort-abort settle would never fire and this await would hang the
    // re-establishment caller. On expiry, drop the pending entry and return;
    // the next re-establishment re-drives (the hub co-write is idempotent).
    let timeoutHandle: ReturnType<typeof setTimeout> | null = null;
    const watchdog = new Promise<"timeout">((resolve) => {
      timeoutHandle = setTimeout(() => {
        timeoutHandle = null;
        if (pendingParkedQueries.delete(requestId)) {
          logger.warn`reEmitParkedCorrelations: requestId=${requestId} did not respond within ${String(parkedQueryWatchdogMs)}ms; re-registration retries on the next re-establishment`;
        }
        resolve("timeout");
      }, parkedQueryWatchdogMs);
    });
    let outcome: ParkedCorrelations | null | "timeout";
    try {
      // A wedged child can block the send too, so the watchdog bounds it.
      outcome = await Promise.race([
        controlSender
          .send({
            type: "parked-correlations.request",
            data: { requestId },
          })
          .then(() => responded),
        watchdog,
      ]);
    } catch (cause) {
      // The downstream send failed (a closing pipe). Best-effort: drop the
      // pending entry, log, and return; the next re-establishment re-drives.
      pendingParkedQueries.delete(requestId);
      if (timeoutHandle !== null) clearTimeout(timeoutHandle);
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`reEmitParkedCorrelations query failed: ${message}; re-registration retries on the next re-establishment`;
      return "unreachable";
    }
    if (timeoutHandle !== null) clearTimeout(timeoutHandle);
    return outcome ?? "unreachable";
  }

  function registerParkedCorrelations(outcome: ParkedCorrelations): void {
    for (const entry of outcome) {
      if (entry.parkKind === "input") {
        // A supervisor in standby has no cohort to route input to; the
        // respawned child's own re-emit registers the channel.
        if (state.phase === "standby") continue;
        if (takenInputs.get(entry.runId) === entry.correlationId) continue;
        // Register cohort membership BEFORE the input channel so the run is
        // never a channel-without-cohort entry: the dispatch loop's routing
        // hygiene drops exactly such entries, and a live resumed run must not
        // be mistaken for a dead one and have its channel deleted.
        cohortRunIds.add(entry.runId);
        runInputChannels.set(entry.runId, {
          correlationId: entry.correlationId,
          parkKind: "input",
        });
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

  function resolveParkNotifyWaiter(runId: string): void {
    const resolve = parkNotifyWaiters.get(runId);
    if (resolve === undefined) return;
    parkNotifyWaiters.delete(runId);
    resolve();
  }

  /**
   * OUTBOUND half of mailbox ownership (§3a). The workflow-process child
   * never holds the agent's signing key; it forwards the structured
   * outbound message plus the sender (agent) address up over the control
   * channel and the supervisor performs the actual signed send through
   * the host's real transport (`bindings.mailBus.sendOutbound`). The
   * host transport signs with the sender's `CryptoProvider` -- the same
   * `executeSend` path the in-process agent uses -- so the outbound mail
   * carries the AGENT's signature with full parity to the pre-supervisor
   * path. A send failure (unregistered sender, signing failure,
   * transport rejection) surfaces back to the child as a structured
   * `{ ok: false, reason }` so the agent's mail-tool call fails loudly
   * rather than silently dropping the send.
   *
   * The child sends only as its deployment's mail address. The host
   * transport can hold signing keys for other deployments on the same
   * host, so a child naming any other sender is refused here, before the
   * transport would sign as that deployment.
   */
  async function handleOutboundMessage(
    data: Extract<ControlPayload, { type: "outbound.message" }>["data"],
  ): Promise<void> {
    const controlSender = activeControlSender();
    if (controlSender === null) {
      // The request arrived after the control sender was cleared (the
      // supervisor is mid-recycle or tearing down). The child's read end
      // is being closed alongside this transition, so its pending
      // mail-tool awaiter surfaces a pipe-close error on its own read.
      // There is no sender to write the `outbound.result` on; dropping
      // the frame is the only available action, logged loudly.
      logger.warn`outbound.message received outside running phase; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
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

  // A compose holds the attachments and the signed message in memory, each
  // up to the mail size limit. One at a time per child bounds that. The child
  // bridge queues its own requests, so only a child that ignores the protocol
  // sees the refusal. The guard is keyed by the child's control sender, so a
  // child spawned while its predecessor's compose finishes is not refused.
  const composingChildren = new Set<ControlChannelSender>();

  /**
   * Sign a conversation message for the child without sending it. The
   * signer is always the deployment's mail address, and the attachments
   * pass the same checks as the hub's REST mail route. The message must also
   * fit a REST mail request, which carries it base64-encoded: a larger one is
   * refused here rather than by the hub after it is signed.
   */
  async function handleMailCompose(
    data: Extract<ControlPayload, { type: "mail.compose.request" }>["data"],
  ): Promise<void> {
    const controlSender = activeControlSender();
    if (controlSender === null) {
      logger.warn`mail.compose.request received outside running phase; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    if (composingChildren.has(controlSender)) {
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
    composingChildren.add(controlSender);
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
      composingChildren.delete(controlSender);
    }
  }

  /**
   * Apply a child-requested mailbox mutation to the owned store (INBOUND
   * half of mailbox ownership, §3b). The supervisor is the sole writer to
   * the workflow-run mailbox; the child never flushes it. A flag write
   * (`addFlags` / `removeFlags`) targets one uid; an `expunge` sweeps every
   * `\Deleted` message out of the live INBOX. The mutation is applied under
   * `runMailboxExclusive` and flushed before the reply, so the child's next
   * committed read observes it -- the flush-before-signal ordering
   * `commitInboundToMailbox` uses. A failure (unknown uid, wrong mailbox,
   * substrate fault) surfaces back as a structured `{ ok: false, reason }`
   * so the agent's mail-tool call fails loudly rather than dropping the
   * mutation silently.
   */
  async function handleMailboxMutation(
    data: Extract<ControlPayload, { type: "mailbox.mutate.request" }>["data"],
  ): Promise<void> {
    // Capture the sender once. Re-fetching after the flush could return a
    // successor cohort's sender and misroute the reply to the wrong child
    // (see the substrate-write handler's note). A null sender means the
    // supervisor is mid-recycle or tearing down: there is nothing to reply
    // on, so drop and warn -- the child's read end is closing alongside, so
    // its pending awaiter is rejected by the control loop's `cancelAll`.
    const controlSender = activeControlSender();
    if (controlSender === null) {
      logger.warn`mailbox.mutate.request received outside running phase; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    // The supervisor owns exactly one mailbox, the substrate INBOX. Reject a
    // request for any other name rather than silently mutate INBOX under it,
    // which would be a wrong-target durable write reported as success. The
    // frame carries an unconstrained mailbox string, so this is validated
    // here at the owning layer, not trusted from the child transport.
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
      const expungedUids = await runMailboxExclusive(async () => {
        const store = await getMailboxStore();
        if (data.op === "expunge") {
          // Snapshot the \Deleted uids before removing: `store.messages` is
          // the live array, so `.filter().map()` materializes the targets
          // before any `remove` splices it. The whole sweep runs
          // synchronously under the lock, so no snapshotted uid can vanish
          // before its `remove`.
          const uids = store.messages
            .filter((m) => m.flags.has(MAILBOX_FLAG_DELETED))
            .map((m) => m.uid);
          for (const uid of uids) {
            store.remove(uid);
            // Bound the id->uid map: drop any entry now pointing at a removed
            // uid. Not load-bearing -- `markMailboxProcessed` guards with
            // `find` -- but keeps the map from retaining dead uids.
            for (const [identity, mappedUid] of mailboxUidByIdentity) {
              if (mappedUid === uid) mailboxUidByIdentity.delete(identity);
            }
          }
          await store.flush();
          return uids;
        }
        if (data.op === "addFlags") {
          store.addFlags(data.uid, data.flags);
        } else {
          store.removeFlags(data.uid, data.flags);
        }
        await store.flush();
        return undefined;
      });
      await controlSender.send({
        type: "mailbox.mutate.response",
        data: {
          requestId: data.requestId,
          result:
            expungedUids === undefined
              ? { ok: true }
              : { ok: true, expungedUids },
        },
      });
    } catch (cause) {
      // Reply on the same captured sender. If this send itself throws (a
      // broken pipe), it propagates to the pump's `.catch`, and the child's
      // awaiter is rejected by the control loop's `cancelAll` -- the backstop
      // `handleOutboundMessage` also relies on. Accepted window: a mutation
      // can flush durably while its reply is undeliverable, so the agent tool
      // errors on a mutation that landed. This is inherent to apply-then-reply
      // across a teardown boundary and identical to `handleOutboundMessage`.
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
   * Answer one mailbox operation from the deployment the supervisor owns.
   * Refusals are decided here and do not open the store. Reads, sync, status,
   * and append run under `runMailboxExclusive` and reply after the lock, on
   * the sender captured before it. `readMailPart` reads committed part blobs
   * through the same principal and ref that wrote them, and does not take the
   * mailbox lock. `fetchFull` verifies with no key, so the signature status
   * stays `unknown`. `append` stores the shared text/plain encoding and does
   * not notify.
   */
  async function handleMailboxCall(data: MailboxCallRequest): Promise<void> {
    const controlSender = activeControlSender();
    if (controlSender === null) {
      logger.warn`mailbox.call.request received outside running phase; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return;
    }
    const refusal = refuseMailboxCall(data);
    if (refusal !== undefined) {
      await controlSender.send({
        type: "mailbox.call.response",
        data: mailboxCallFailure(data, refusal.reason, refusal.condition),
      });
      return;
    }
    try {
      const answer = await answerMailboxCall(data);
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
  ): Promise<MailboxCallSuccess> {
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
        // Encode before the lock. A missing Message-ID, or a missing or
        // unparseable Date, throws here, so the message never enters the
        // mirror. An Invalid Date that reached append would survive a failed
        // flush and wedge every later write.
        const stored = inboundMessageToRaw(appended);
        return runMailboxExclusive(async () => {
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
        // Refusals are sent before this switch. Reaching one means the
        // refusal table and this switch disagree.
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

  // One round-trip to the child inside a proxied write: send `frame` and
  // wait for the child's matching merge or delta response.
  //
  // Only the child that asked for the write can answer. One cut off from its
  // cohort may already be dead, and a send to a dead child's pipe succeeds
  // without an answer ever coming. The wait holds the repo lock, so it also
  // ends when the child exits.
  async function childRoundTrip(
    cohort: NonNullable<ReturnType<typeof activeCohort>>,
    requestId: string,
    frame: ControlPayload,
  ): Promise<ChildWriteContent> {
    const childGone = `supervisor ${frame.type}: the workflow child that asked for this write is gone`;
    const sender = cohort.controlSender;
    if (
      cohort.terminalCohortAbort.signal.aborted ||
      activeControlSender() !== sender
    ) {
      throw new Error(childGone);
    }
    const answered = new Promise<
      ({ ok: true } & ChildWriteContent) | { ok: false; reason: string }
    >((resolve) => {
      pendingMerges.set(requestId, { resolve });
      void sender.send(frame).catch((cause) => {
        pendingMerges.delete(requestId);
        const reason = cause instanceof Error ? cause.message : String(cause);
        resolve({
          ok: false,
          reason: `supervisor ${frame.type} send failed: ${reason}`,
        });
      });
    });
    const result = await raceAbort(childExitSignal(cohort.handle), answered);
    pendingMerges.delete(requestId);
    if (result === undefined) throw new Error(childGone);
    if (!result.ok) {
      throw new Error(
        `supervisor ${frame.type}: child failed: ${result.reason}`,
      );
    }
    return { files: result.files, deletes: result.deletes };
  }

  async function handleSubstrateWriteRequest(
    request: ProxiedWriteRequest,
  ): Promise<void> {
    const { data } = request;
    const frameType =
      request.kind === "prefix"
        ? "substrate.write.request"
        : "substrate.write-delta.request";
    const cohort = activeCohort();
    if (cohort === null) {
      // The request arrived with no live cohort: the supervisor is
      // stopping, stopped, crash-looping or in standby, so the child
      // that sent it is gone or going, and its pending waiter fails
      // when its pipe closes rather than wedge. Dropping the frame
      // here is the only available action -- there is no sender to
      // write the response on, and routing the response to a later
      // cohort's sender would deliver it to the wrong child. Logged
      // loudly so persistent occurrences surface in operator logs.
      logger.warn`${frameType} received outside running phase; requestId=${data.requestId} dropped (child waiter will fail on pipe close)`;
      return;
    }
    const controlSender = cohort.controlSender;
    const validatedRepoId = RepoId(data.repoId);
    if (validatedRepoId instanceof type.errors) {
      onChildCrash(
        `${frameType} repoId failed validation: ${validatedRepoId.summary}`,
      );
      return;
    }
    // The child proxies workflow-run writes; an inbound request for a
    // different repo kind is a protocol violation. The supervisor owns
    // the write contract for the workflow-run repo specifically.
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
    // The substrate principal authoring the proxied write is the
    // `workflow-process` principal scoped to this supervisor's
    // deployment. The child has no write authority of its own (it
    // holds no private key on the host process), but the workflow-run
    // kind handler is the authority that accepts the
    // `workflow-process` principal for `runs/<runId>/` writes
    // (including the origin-specific CancelRequested checks that pin
    // `self` to `workflow-process`). Authoring proxied writes under
    // this kind preserves the on-disk audit semantics the original
    // child-direct-write path produced; the only architectural change
    // is which process owns the substrate write contract.
    const writePrincipal: WorkflowRunWorkflowProcessPrincipal = {
      kind: "workflow-process",
      anchorRunId: bindings.anchorRunId,
    };
    // The commit's terminal detection comes from the kind handler's
    // typed `newlyTerminalRuns` signal (returned below), not a sniff of
    // the merged files: the handler authoritatively determines, during
    // validation, which runs reached a terminal event in this commit.
    // Holding the substrate.write.response on that signal gates the
    // child's runtime-body progress on the inbox transition landing,
    // closing the window where a downstream consumer observes
    // RunCompleted ahead of the matching consumed/ entry on this
    // supervisor (the cross-process hub-pack ordering is still racy, but
    // the local supervisor's state is self-consistent at the response
    // boundary).
    // D2 leg classification (measurement-only). The child proxies two
    // distinct substrate commits through this one handler, discriminated
    // by the prefix the write changes:
    //   - `runs/<runId>/events/`   -> the run-event bracket commit
    //     (RunStarted/StepStarted/StepCompleted/RunCompleted; one message
    //     may produce several, each a separate write -- the D2
    //     post-processing sums and counts them per message).
    //   - `runs/<runId>/steps/...` -> the D1 conversation WAL append /
    //     checkpoint (the control leg). Attributed to the dispatch loop's
    //     current serial message.
    // Any other prefix is a non-attributed proxied write (cancel/drain
    // audit) and is left unmarked. The runId join key matches the leg the
    // benchmark's per-message OLS fit groups on.
    const legClassification = classifyProxiedWriteLeg(
      request.kind === "prefix"
        ? [request.data.preservePrefix]
        : (request.data.changedPathPrefixes ?? []),
    );
    if (legClassification !== null) {
      legMarkStart(legClassification.messageId, legClassification.leg);
    }
    // Seal each run that reached a terminal event in the commit: fold its
    // per-event files into one combined events.jsonl. Off the hot path, and
    // the fold waits for the dispatch to end (`foldEndedRun`), so a failure
    // is logged and does not block dispatch; the run is left in per-event
    // form, which readers handle. A run whose fold a crash or a shutdown cut
    // off is sealed by the boot sweep (`recoverAtBoot`). The fold commit adds
    // no terminal event, so it does not seal again.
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
                    cohort,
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
                    cohort,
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
      // D2 leg end: the substrate commit (hash objects, write tree,
      // advance ref under the per-repo lock) just resolved. Stamped here,
      // before the response, so the run-event/wal leg measures only its own
      // commit and not the dispatch loop's markConsumed (which the
      // `markconsumed` leg owns).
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
      // Clean up any round-trip awaiter that the substrate may not have
      // reached (e.g. the write threw before invoking the merge or delta
      // callback at all, leaving the map empty -- safe), and the
      // common case where the write reached the callback but then threw
      // downstream (the awaiter is already resolved by the reply path,
      // so the delete here is a no-op).
      pendingMerges.delete(data.requestId);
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
    return activeCohort()?.controlSender ?? null;
  }

  // Whether another child has taken over from the cohort `broadcaster`
  // belongs to. A cohort that was only shut down has no successor.
  function cohortReplaced(broadcaster: TerminalBroadcaster): boolean {
    const live = activeCohort();
    return live !== null && live.terminalBroadcaster !== broadcaster;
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
      onCrash: onChildCrash,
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
      // Route event-channel crashes through the same funnel as
      // control-channel crashes so both drive the respawn/crash-loop path
      // uniformly on the live cohort (and defer to the owning lifecycle
      // path in every other phase).
      onCrash: onChildCrash,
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
      handle = bindings.subprocessSpawner({
        binaryPath: bindings.binaryPath,
        env,
      });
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
      // wireChild threw before any state record owns the handle, so
      // shutdownInternal -- which reaches the handle through the
      // active-state record -- would early-return on the "idle" phase
      // without killing it. Kill the freshly-spawned child directly to
      // avoid orphaning the OS process.
      await killChildHandle(handle, DEFAULT_KILL_TIMEOUT_MS, {
        setTimer: readySetTimer,
        clearTimer: readyClearTimer,
        logger,
      });
      settlePending();
      throw cause;
    }

    // The handshakes below fold `wired.definitionPromise` and
    // `wired.readyPromise` into outcome values, handling their rejections.
    // But a startup teardown that fires BEFORE a handshake -- a throw during
    // credentials assembly or mail registration -- kills the child, and that
    // kill rejects both (the control channel ends). Attach benign handlers
    // now so the rejections are never unhandled on that path; the
    // handshakes' own folds still observe the outcomes when they run.
    void wired.definitionPromise.catch(() => {
      /* handled by the definition-handshake fold below */
    });
    void wired.readyPromise.catch(() => {
      /* handled by the ready-handshake fold when the handshake runs */
    });

    // Learn the child's definition, then read the run's authority before the
    // new child becomes the live target. The `authority.set` frame below must
    // be the first frame the child receives, and once `state` names this
    // child, `deliverGrants` and `deliverCredentials` send to it. The child
    // has no state record yet, so a failure here kills it, as the wireChild
    // failure above does. The cancel check below runs with no await before
    // the publish.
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
        // Bound the definition handshake like the ready handshake below:
        // evaluating the closure is the slow part of a child's startup, and a
        // child that neither reports nor exits must not park the spawn, nor a
        // shutdown waiting on it. The deadline is resolve-only and cleared on
        // every path.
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

    // Cohort abort controller covers terminal-event watcher
    // lifetime AND dispatch-loop lifetime; the abort fires on
    // shutdown and on every recycle's `installNewChild`. The
    // controller is minted unconditionally so the dispatch loop
    // always has a cancellation source. The cohort broadcaster
    // matches the same lifetime: the supervisor's pumpUpstreamControl
    // fans `terminal.event` upstream frames into it, and consumers
    // (dispatch loop, drain accumulators) subscribe through its
    // `source` accessor.
    state = {
      phase: "starting",
      handle,
      controlSender: wired.wiring.controlSender,
      channelId,
      eventPump: wired.wiring.eventPump,
      onInferenceEvent: opts.onInferenceEvent,
      mailUnsubscribe: null,
      terminalCohortAbort: new AbortController(),
      terminalBroadcaster: createTerminalBroadcaster(),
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

    // Everything from here to the successful `return` runs with the state
    // record in "starting" (then "running"). A throw at any of these
    // steps -- mail registration, the ready handshake with its
    // `authority.set` send, the dispatch-loop start -- routes
    // through shutdownInternal, the single owner of starting/running
    // teardown: it kills the handle and releases the mail subscription
    // and address registration installed below.
    try {
      const { replayed, sweepDone } = recoverAtBoot({ childRunning: true });
      const replayDone = replayed.then(() => undefined);
      // Hold the replay promise on the active-state record so
      // `shutdownInternal` awaits its settlement before tearing the
      // bindings down. A shutdown that lands while the replay is in
      // flight would otherwise leave the substrate write pending past
      // the supervisor's exit.
      state.replayDone = replayDone;
      state.sweepDone = sweepDone;

      bindings.mailBus.registerAddress(bindings.deploymentMailAddress);
      const mailUnsubscribe = bindings.mailBus.subscribeMailForAddress(
        bindings.deploymentMailAddress,
        onMailMessage,
      );
      state.mailUnsubscribe = mailUnsubscribe;

      // Bound the `ready` handshake. `wired.readyPromise` resolves on `ready`
      // and rejects when the control channel ends (the child exited); a child
      // that neither readies nor exits would block here forever. Fold all three
      // outcomes into values so the single `readyClearTimer` below runs on every
      // path -- ready, child-exit failure, and timeout -- before we act on the
      // result. A `Promise.race` that could reject would skip the clear on the
      // child-exit path and leak an armed deadline that keeps the event loop
      // alive for up to `readyTimeoutMs`. The deadline is resolve-only, so it
      // contributes no rejection of its own. Kill on timeout uses the
      // SIGTERM->SIGKILL escalation because a wedged child may ignore SIGTERM;
      // SIGKILL guarantees `exited` settles.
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
        // The SIGTERM->SIGKILL escalation above is deliberate: a wedged
        // child may ignore the plain kill shutdownInternal issues. The
        // outer catch then runs shutdownInternal for the "starting"-phase
        // teardown (subscription + address release); its kill against the
        // already-killed handle is idempotent.
        throw new Error(
          `workflow-host supervisor: child did not emit ready within ${readyTimeoutMs}ms; killed`,
        );
      }
      if (readyRace.kind === "failed") {
        // The child exited during the handshake; the outer catch releases
        // the subscription and registration via shutdownInternal.
        throw readyRace.err;
      }

      // Transition to running. The dispatch loop (started below)
      // picks up any pre-ready buffered mail through the FIFO inbox
      // queue rather than through an in-memory buffer; arrival order
      // is preserved by the envelope's `receivedAt` prefix on the
      // inbox filename.
      const startingPhaseCohortAbort = state.terminalCohortAbort;
      if (startingPhaseCohortAbort === null) {
        throw new Error(
          "supervisor: terminalCohortAbort missing after spawn handshake",
        );
      }
      const startingPhaseBroadcaster = state.terminalBroadcaster;
      const dispatchLoop = runDispatchLoop(
        wired.wiring.controlSender,
        startingPhaseCohortAbort,
        startingPhaseBroadcaster,
        replayDone,
      );
      ownDispatchLoop(dispatchLoop);
      // Surface dispatch-loop failures via the logger; the loop's own
      // catch already swallows per-iteration faults, but a structural
      // failure (e.g. the cohort abort handler itself throws) lands
      // here.
      void dispatchLoop.catch((cause) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`dispatch loop terminated with error: ${message}`;
      });
      state = {
        phase: "running",
        handle,
        controlSender: wired.wiring.controlSender,
        channelId,
        eventPump: wired.wiring.eventPump,
        onInferenceEvent: opts.onInferenceEvent,
        mailUnsubscribe,
        terminalCohortAbort: startingPhaseCohortAbort,
        terminalBroadcaster: startingPhaseBroadcaster,
        dispatchLoop,
        replayDone,
        sweepDone,
      };
      // Bump the generation and arm the exit-watcher atomically with the
      // running transition (no await between the swap above and this call)
      // so an unexpected exit of this child is classified against the
      // right generation.
      armChildForRunning(handle);
      // Kick the dispatch loop in case mail landed in the inbox
      // before the loop's first `await dispatchWake`. A wake against a
      // freshly-minted promise is a no-op; the dispatch loop's first
      // dequeue happens unconditionally.
      wakeDispatch();

      // Cache the spawn context for the recycle path. The recycle path
      // reuses the same definitionHash/onInferenceEvent on
      // every respawn -- a deployment keeps them for its life, and the
      // supervisor never mutates them.
      const now = bindings.recyclePolicyNow ?? defaultNow;
      spawnContext = {
        definitionHash: opts.definitionHash,
        onInferenceEvent: opts.onInferenceEvent,
        spawnedAt: now(),
      };

      // Start the upstream control pump so the supervisor sees the
      // child's `recycle.request` (and any future upstream variant) as
      // it arrives. The pump exits when the iterator ends, which
      // happens when the child closes its end of the control channel
      // -- either on shutdown or on recycle's `kill` step. The pump
      // closes over the cohort's broadcaster captured at pump-start
      // time so a `terminal.event` frame the iterator dequeues after a
      // recycle has minted a new cohort routes to THIS cohort's (now
      // disposed) broadcaster, not the successor's.
      void pumpUpstreamControl(
        wired.controlIncoming,
        startingPhaseBroadcaster,
      ).catch((cause) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`upstream control pump failed: ${message}`;
      });

      // Trigger A: re-register every correlation the freshly-ready child is
      // parked on. A `park.notify` register can be lost while the hub is down
      // at the original suspend; a child that resumes such a parked run (a
      // sidecar restart re-spawning this deployment, or a recycle -- see the
      // matching call in `installNewChild`) re-parks without re-emitting, so
      // the supervisor re-drives it from every re-establishment. Fire-and-
      // forget after the pump is armed to route the response: best-effort,
      // watchdog-bounded, and an empty round-trip when nothing is parked.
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
      // Defense-in-depth for a distinct invariant: the original spawn
      // `cause` must survive the unwind. `shutdownInternal` is designed to
      // be total and should not throw, but if it ever regresses this guard
      // logs the secondary teardown error rather than letting it replace
      // `cause` and hide the real startup failure. Mirrors the
      // recycle-failure catch, which preserves its cause the same way.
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
        // Best-effort: entries a failed replay leaves in `processing/` lose
        // their place to newer mail. Making this fatal crashed first spawns
        // with no `processing/` directory; that needs a replay that allows
        // one, or a periodic sweep for orphans. A stopped child would leave
        // them with nothing to bring them back, so standby waits for a respawn.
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

  // Arm the recycle policy for the child that just started at `spawnedAt`,
  // replacing the previous child's, so its bounds measure the running child.
  // The policy is a no-op when all bounds are `undefined`; bounds resolution
  // lives inside `createRecyclePolicy`.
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
   * Project the active cohort's terminal broadcaster as a
   * `TerminalEventSource` the drainTimeout accumulator factory accepts.
   * Wraps the broadcaster's `source` so the iterator settles with
   * `done: true` on cohort abort -- without the abort wrap an
   * accumulator armed mid-cohort would block on the broadcaster even
   * after the supervisor has aborted the cohort.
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

  /**
   * Forward one dequeued inbox entry to the child as `trigger.fire`
   * and record its runId as in-flight. The runId is the local part of the
   * deployment's mail address (see `deriveWorkflowRunId`), identifying its one
   * top-level run. The resolved `Mail` (headers plus committed part references)
   * rides in the frame as the run's trigger payload; the entry's claim-check
   * identity accompanies it, and the run records that identity on its
   * `RunStarted`. The runId is the same value the
   * dispatch loop waits on via `terminalEventSource`.
   */
  async function forwardDispatchedEntry(
    sender: ControlChannelSender,
    mailIdentity: ConsumedMailIdentity,
    receivedAt: number,
    runId: string,
    payload: Mail,
  ): Promise<string> {
    const requestId = nextInputRequest(null);
    dispatchRequestId = requestId;
    try {
      await sender.send({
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
      inputCommits.delete(requestId);
      if (dispatchRequestId === requestId) dispatchRequestId = null;
      throw cause;
    }
    cohortRunIds.add(runId);
    return runId;
  }

  /**
   * Resolve a dequeued inbound mail to the run's input: a decoded `Mail`
   * (headers plus part descriptors that reference the part bytes committed to
   * the workflow-run substrate). The supervisor is the sole mail owner and
   * commits the parts here (a direct workflow-run write; the workflow child's
   * control loop cannot do a synchronous proxied write without deadlock), so
   * both turns share this one preparation site.
   *
   * The two failure modes are deliberately distinct:
   *   - A DETERMINISTIC input rejection -- missing bytes, unparseable MIME, or
   *     an identity that cannot form a path segment -- returns `{ ok: false }`
   *     so the caller drops the mail. Replaying it would fail identically.
   *   - A TRANSIENT substrate write failure propagates (thrown), so the caller
   *     treats it as a dispatch fault and leaves the mail reclaimable rather
   *     than silently discarding it on an infrastructure hiccup.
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
   * Push the run's grants snapshot to the child ahead of its
   * `trigger.fire`. Returns `true` if the barrier FAILED (the caller must
   * skip the fire; the run has already been settled as `RunFailed`) and
   * `false` if the barrier passed.
   *
   * The sink is a request/response contract: the supervisor awaits the
   * returned snapshot and awaits the `grants-updated` send so both land on
   * the child's control channel before the trigger. A throw from either --
   * the sink itself or the control send -- is surfaced as a synthesized
   * `RunFailed` fanned out to this run's broadcaster watcher, never
   * swallowed, so the run fails deterministically instead of the child
   * authorizing against a stale or absent snapshot.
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
      // Deliver the deployment's credential material on the same pre-trigger
      // barrier, so a tool that resolves a credential on the first step has it
      // in the child's cell. Reads the live mirror, not the frozen deploy
      // delivery, so a rotation or revocation delivered earlier via
      // `deliverCredentials` is reflected here. Absent when the deployment binds
      // none.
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
   * One iteration of the dispatch loop: dequeue the FIFO-first inbox
   * entry, decide whether to `signal.deliver` or `trigger.fire` (or wait
   * if the run is in-flight but not yet parked), then `markConsumed`
   * once the child has taken up the message -- for a `trigger.fire` that
   * means after the run reaches a terminal event or parks, so the
   * claim-check entry the child still needs to read is not deleted out
   * from under it. Returns `true` if a dispatch landed (caller should
   * loop immediately) and `false` if the inbox was empty (caller should
   * await the next wake).
   */
  async function dispatchOne(
    sender: ControlChannelSender,
    cohortAbort: AbortController,
    broadcaster: TerminalBroadcaster,
  ): Promise<boolean> {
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
    untakenMail = mail;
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
    // D2 leg: the claim-check dequeue READ. `dispatch-start` is sampled
    // BEFORE the dequeue (so the roundtrip bracket includes the read);
    // the dequeue leg's own start mark is that same pre-dequeue sample
    // re-stamped under the leg channel, and its end is now (the read just
    // completed). Emitting the start retroactively here -- rather than
    // before the await -- keeps the leg keyed by the messageId, which is
    // only known after the dequeue resolves.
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
    // In-memory cohort membership is deliberately not the lifecycle
    // authority: it is empty for a new run, after a terminal frame, and while
    // a child is rediscovering a live run after restart. Consult the durable
    // log before deciding that "no cohort" means "fire". A live log is added
    // back to cohort tracking so the existing terminal/park wait handles the
    // recovery window; a terminal log is rejected permanently. The log is the
    // committed one, which boot recovery and the child read too: a failed
    // write can leave a run's start in the checkout alone.
    if (!cohortRunIds.has(runId)) {
      const lifecycle = terminalRunIds.has(runId)
        ? "terminal"
        : await readRunLifecycle(runId);
      if (lifecycle === "terminal") {
        rejectTerminalRun();
      } else if (lifecycle === "live") {
        cohortRunIds.add(runId);
      }
    }

    if (rejection === undefined) {
      // Subscribe to the terminal broadcaster BEFORE the grants barrier so
      // a synthetic `RunFailed` from a barrier failure can be captured.
      const preIter = broadcaster.source(runId)[Symbol.asyncIterator]();
      // Per-run grants barrier. Push this run's
      // grants snapshot BEFORE the trigger/signal so the child's authorize
      // closure binds to it rather than throwing on a null snapshot. The push
      // and the fire share the child's control channel, so a `grants-updated`
      // awaited here is observed by the child ahead of the trigger. A barrier
      // failure (the sink throws, or the push fails) fails the run loudly --
      // a synthesized `RunFailed` fanned out to this run's watcher -- and the
      // trigger is NOT fired, so no step ever runs against absent grants.
      const barrierFailed = await pushRunGrants(sender, runId, broadcaster);
      if (barrierFailed) {
        // Wait for the synthetic RunFailed before consuming the message.
        await waitForRunTerminal(preIter, cohortAbort.signal);
        // Clean up for synthetic barrier failure (real terminal events are
        // cleaned up by pumpUpstreamControl, but synthetic ones are not).
        cohortRunIds.delete(runId);
        runInputChannels.delete(runId);
        takenInputs.delete(runId);
      } else {
        // Dispose the pre-created iterator; the normal path creates fresh
        // iterators inside the dispatch-decision loop when waiting.
        if (typeof preIter.return === "function") {
          await preIter.return();
        }
        // Unified dispatch: park → signal.deliver; no live run → trigger.fire;
        // in-flight but undecided → wait for terminal or park, then re-evaluate.
        while (!cohortAbort.signal.aborted) {
          if (terminalRunIds.has(runId)) {
            rejectTerminalRun();
            break;
          }
          // Capture the park generation BEFORE this iteration's pre-wait awaits
          // so `waitForRunTerminalOrPark` can accept a strictly-newer park that
          // fires during them (see the latch there). Re-captured each iteration
          // so a wait that returned "parked" is not re-counted next time around.
          const sinceGen = parkGenerations.get(runId) ?? 0;
          // Routing hygiene (defense-in-depth the latch never depends on): a
          // runInputChannels entry with no live run in this cohort is a stale
          // routing hazard left by a dead incarnation. Drop it BEFORE the signal
          // branch so a fresh mail cannot be routed onto a dead run's
          // correlation. The resumed.runs invariant (cohortRunIds registered
          // before its input channel) keeps a LIVE resumed run out of this
          // branch, so this only ever drops genuinely-dead entries.
          if (!cohortRunIds.has(runId) && runInputChannels.has(runId)) {
            runInputChannels.delete(runId);
          }
          const inputChannel = runInputChannels.get(runId);
          if (inputChannel !== undefined) {
            // Resolve the inbound mail to the run's input HERE, the single site
            // that knows this payload's provenance is mail, applying the SAME
            // preparation the turn-1 trigger does. The signal.deliver frame's
            // payload is the resume decision in FINAL form -- a Mail (headers plus committed part references); deliverSignal's structured signals ship their own
            // payload unchanged. Done BEFORE minting the terminal watcher so a
            // failure here cannot leak an un-finalized iterator.
            const prepared = await prepareMail(envelope, runId);
            if (!prepared.ok) {
              // A DETERMINISTICALLY malformed turn-2 mail cannot resume the
              // parked agent. DROP it: log loudly and consume it (break to the
              // post-loop markConsumed) rather than throwing -- replay would
              // re-deliver the same poison mail forever. The run stays parked
              // on its current correlation, ready for the next valid mail; one
              // bad mail must not tear down a long-lived conversation. A
              // TRANSIENT write failure is NOT caught here: `prepareMail`
              // throws it, so it propagates as a dispatch fault and the mail
              // stays reclaimable for retry.
              logger.error`signal.deliver for run ${runId}: dropping malformed inbound mail ${envelope.messageId}: ${prepared.rejection.message}`;
              break;
            }
            // Mint the terminal watcher only now, after the payload resolved, so
            // a terminal the resumed run reaches right after applying the signal
            // is not missed; the park watcher is armed inside
            // waitForRunTerminalOrPark.
            if (!(await deliveryAllowed(cohortAbort))) break;
            if (giveWayToUnsettledMail(mail)) {
              gaveWay = true;
              break;
            }
            const iter = broadcaster.source(runId)[Symbol.asyncIterator]();
            let waitEntered = false;
            try {
              const input = {
                runId,
                correlationId: inputChannel.correlationId,
              };
              const requestId = nextInputRequest(input);
              dispatchRequestId = requestId;
              const answer = Promise.withResolvers<boolean>();
              dispatchAnswer = answer.resolve;
              takenInputs.set(runId, input.correlationId);
              await sender
                .send({
                  type: "signal.deliver",
                  data: {
                    runId,
                    signalName: signalName(inputChannel.correlationId),
                    signalId: claimCheckIdentity(envelope),
                    payload: prepared.mail,
                    requestId,
                  },
                })
                .catch((cause: unknown) => {
                  // A send that throws is taken as not delivered: the child
                  // acts on whole lines only. So no answer is outstanding.
                  inputCommits.delete(requestId);
                  if (dispatchRequestId === requestId) dispatchRequestId = null;
                  releaseTakenInput(input);
                  throw cause;
                });
              // Invalidate the cached input channel: its correlation is now
              // consumed by this delivery, so the NEXT mail must not reuse it.
              // The resumed run re-parks on a FRESH correlation (a new
              // park.notify repopulates runInputChannels); a mail arriving before
              // that re-park waits via the in-flight branch rather than
              // delivering onto the stale channel. Routing hygiene only -- the
              // wait keys on the park-generation edge, not this level state.
              runInputChannels.delete(runId);
              // The message was dispatched as a turn: mark its eager mailbox
              // entry \Seen/$Processed. Fire-and-forget off the dispatch path.
              markMailboxProcessed(claimCheckIdentity(envelope));
              // Durable-consume contract, mirroring the trigger.fire path: hold
              // markConsumed until the child has committed the signal and the
              // run parks or reaches a terminal event. Another step's park ends
              // this wait too, and a run that ends may never have taken the
              // signal, so only the child's answer says who holds the mail. A
              // signal it declined fails the dispatch, which puts the mail back
              // in the inbox, or is rejected if the run ended. A crash
              // before the child commits the signal leaves the claim-check entry
              // in processing/ for replayProcessingToInbox to re-deliver; after
              // it, the resumed run owns the mail and the supervisor consumes it
              // once the run next parks or ends. On cohort abort the wait returns
              // and the post-loop guard skips markConsumed. A standby attempt
              // does not wait out this wait, for the same reason: once the
              // child has committed the signal, the run owns the mail.
              waitEntered = true;
              const declined = new AbortController();
              void answer.promise.then((committed) => {
                if (!committed) declined.abort();
              });
              const outcome = await whileDispatchWaits(
                cohortAbort,
                waitForRunTerminalOrPark(
                  iter,
                  AbortSignal.any([cohortAbort.signal, declined.signal]),
                  runId,
                  sinceGen,
                ),
              );
              const committed = await waitForSignalAnswer(
                cohortAbort,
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
              // waitForRunTerminalOrPark finalizes the iterator it consumes; the
              // only leak is when `sender.send` throws before the wait is
              // entered, so finalize only in that case.
              if (!waitEntered && typeof iter.return === "function") {
                await iter.return(undefined).catch(() => {
                  /* best-effort finalisation of the watcher iterator. */
                });
              }
            }
            break;
          }
          if (!cohortRunIds.has(runId)) {
            // Resolve the inbound mail to the run's input before firing. A
            // DETERMINISTICALLY malformed first trigger cannot start the run:
            // record the rejection on the consumed entry and drop it (break to
            // the post-loop markConsumed), since replay would fail identically.
            // A TRANSIENT write failure instead propagates from
            // `prepareMail` as a dispatch fault, leaving the mail
            // reclaimable. Unlike a turn-2 parse failure (which leaves a live
            // run parked), a malformed first trigger produces no run at all --
            // the rejection surfaces on the consumed entry, not as a RunFailed
            // terminal event.
            const prepared = await prepareMail(envelope, runId);
            if (!prepared.ok) {
              if (rejection === undefined) rejection = prepared.rejection;
              logger.error`trigger.fire for run ${runId}: rejecting malformed inbound mail ${envelope.messageId}: ${prepared.rejection.message}`;
              break;
            }
            // Subscribe the terminal watcher BEFORE the trigger fires. The
            // broadcaster drops a notify that has no listener (its subscribe-
            // before-fire contract), so a terminal that lands while
            // forwardDispatchedEntry is in flight would be lost and the wait
            // would hang to the backstop.
            if (!(await deliveryAllowed(cohortAbort))) break;
            const iter = broadcaster.source(runId)[Symbol.asyncIterator]();
            let waitEntered = false;
            try {
              await forwardDispatchedEntry(
                sender,
                envelope.deliveryKey !== undefined
                  ? { deliveryKey: envelope.deliveryKey }
                  : { messageId: envelope.messageId },
                envelope.receivedAt,
                runId,
                prepared.mail,
              );
              // The message was dispatched as a turn: mark its eager mailbox
              // entry \Seen/$Processed. Fire-and-forget off the dispatch path.
              markMailboxProcessed(claimCheckIdentity(envelope));

              // Wait for the child to durably take up this trigger (RunStarted
              // committed, then the run parks or terminates) before allowing
              // `markConsumed` to move the claim-check entry out of
              // `processing/`. The payload now rides the frame, so the child no
              // longer reads it from the entry -- but the durable-consume
              // contract still holds markConsumed until the run's uptake is
              // committed, so a crash before RunStarted leaves the entry in
              // processing/ for replayProcessingToInbox to re-deliver. On cohort
              // abort the wait returns and the post-loop guard skips
              // markConsumed. As on the signal path, a standby attempt does not
              // wait this out once the child has committed `RunStarted`.
              waitEntered = true;
              await whileDispatchWaits(
                cohortAbort,
                waitForRunTerminalOrPark(
                  iter,
                  cohortAbort.signal,
                  runId,
                  sinceGen,
                ),
              );
            } finally {
              // waitForRunTerminalOrPark finalizes the iterator it consumes; the
              // only leak is when forward throws before the wait is
              // entered, so finalize only in that case.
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
              cohortAbort,
              waitForRunTerminalOrPark(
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
            // This message was waiting for an already-live run to expose its
            // next input correlation. The run terminated first, so the mail
            // was never delivered and must not fall through to trigger.fire.
            rejectTerminalRun();
            break;
          }
          // Continue loop: re-evaluate runInputChannels / cohortRunIds
        }
      }
    }
    if (cohortAbort.signal.aborted || gaveWay) {
      currentDispatchMessageId = null;
      return false;
    }
    emitDispatchTiming(messageId, "reply-produced", performance.now());
    // D2 leg: `markConsumed` is paid AFTER `reply-produced`, so its growth
    // is invisible to the 4.7 round-trip bracket -- the leg mark makes the
    // out-of-window cost visible.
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
      // A markConsumed failure is fatal:
      // swallowing it treats the dispatch as complete while the mail is NOT
      // durably recorded consumed, hiding the failure and leaving a mail that
      // is neither cleanly consumed nor visibly failed. Propagate into the
      // dispatch fault handler so the failure surfaces and the mail stays
      // reclaimable.
      throw new Error(`failed to markConsumed for run ${runId}`, { cause });
    }
    legMarkEnd(messageId, "markconsumed");
    dispatchFailures.delete(claimCheckIdentity(envelope));
    maybeRepack(runId);
    currentDispatchMessageId = null;
    return true;
  }

  /**
   * Wait until the run's terminal event lands on the cohort
   * broadcaster's iterator or the cohort aborts. The caller is
   * responsible for minting the iterator before forwarding the
   * `trigger.fire` so the listener is already armed when the child's
   * upstream `terminal.event` frame arrives.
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
        // A terminal event for this runId arrived; stop waiting.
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
   * Wait until the run's terminal event lands on the cohort
   * broadcaster's iterator, the child parks the run (bumping the park
   * generation past `sinceGen`), or the cohort aborts. Returns `"terminal"`
   * when a terminal event arrived, `"parked"` when the run parked,
   * and `"aborted"` when the cohort tore down. Throws when the backstop
   * fires (see `TERMINAL_OR_PARK_BACKSTOP_MS`).
   *
   * `sinceGen` is the park generation the CALLER captured before its pre-wait
   * awaits; the wait accepts only a STRICTLY NEWER park (`generation >
   * sinceGen`). Keying on that edge -- not `runInputChannels`' level state --
   * makes the wait's correctness local: a park during the pre-wait awaits is
   * observed even though its `resolveParkNotifyWaiter` no-op'd, and a stale
   * channel entry from a prior run or incarnation cannot false-positive.
   */
  async function waitForRunTerminalOrPark(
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
      parkNotifyWaiters.set(runId, parkResolve);
    });

    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
    const timeoutPromise = new Promise<{ source: "timeout" }>((resolve) => {
      timeoutHandle = setTimeout(
        () => resolve({ source: "timeout" }),
        dispatchWaitBackstopMs,
      );
    });

    try {
      if (abortSignal.aborted) return "aborted";
      // Check-after-register: read the generation now that the waiter above is
      // armed, SYNCHRONOUSLY (no await between arming and this read, so no
      // `park.notify` can interleave). A generation past `sinceGen` means the
      // run already parked -- during the caller's pre-wait awaits, before the
      // waiter armed, so `resolveParkNotifyWaiter` no-op'd and the armed
      // parkPromise would never fire -- and this catches it rather than hanging
      // to the backstop.
      if ((parkGenerations.get(runId) ?? 0) > sinceGen) return "parked";
      const result = await Promise.race([
        iter.next().then((r) => ({ source: "iter" as const, r })),
        abortPromise,
        parkPromise,
        timeoutPromise,
      ]);
      if (result.source === "abort") return "aborted";
      if (result.source === "park") return "parked";
      if (result.source === "timeout") {
        // Backstop against a lost wake or a wedged child: the run neither
        // parked, terminated, nor aborted within a generous window. Surface it
        // LOUDLY and throw so the dispatch fails -- the caller does not
        // markConsumed on a throw, so the mail is never consumed on the
        // assumption the run progressed. The dispatch loop puts mail no run
        // took back in the inbox.
        logger.error`waitForRunTerminalOrPark backstop fired for run ${runId} after ${String(dispatchWaitBackstopMs)}ms; failing the dispatch so the mail stays reclaimable`;
        throw new DispatchWaitTimeoutError(
          `waitForRunTerminalOrPark backstop: run ${runId} did not park or terminate within ${String(dispatchWaitBackstopMs)}ms`,
        );
      }
      if (result.r.done === true) return "aborted";
      // A terminal event for this runId arrived; stop waiting.
      return "terminal";
    } finally {
      if (timeoutHandle !== undefined) {
        clearTimeout(timeoutHandle);
      }
      if (parkResolve !== null) {
        parkNotifyWaiters.delete(runId);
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
    cohortAbort: AbortController,
    answered: Promise<boolean>,
    runId: string,
  ): Promise<boolean | undefined> {
    let timeoutHandle: ReturnType<typeof setTimeout> | undefined;
    const backstop = new Promise<"timeout">((resolve) => {
      timeoutHandle = setTimeout(
        () => resolve("timeout"),
        dispatchWaitBackstopMs,
      );
    });
    bindings.onDispatchAnswerWait?.(runId);
    try {
      const answer = await whileDispatchWaits(
        cohortAbort,
        raceAbort(cohortAbort.signal, Promise.race([answered, backstop])),
      );
      if (answer === "timeout") {
        throw new Error(
          `the workflow child did not answer for a signal to run ${runId} within ${String(dispatchWaitBackstopMs)}ms`,
        );
      }
      return answer;
    } finally {
      clearTimeout(timeoutHandle);
    }
  }

  /**
   * The dispatch loop body. Runs until the cohort aborts; each
   * iteration drains one inbox entry through the FIFO claim-check
   * pipeline. The loop is restarted by `installNewChild` after a
   * recycle and torn down by `shutdownInternal` and on cohort abort.
   *
   * `replayGate` is the promise the spawn-time
   * `replayProcessingToInbox` settles on. The loop awaits it before
   * its first `dequeueToProcessing`: a fresh `mail.inbound` that
   * enqueues during the replay window must not ship ahead of an
   * orphaned `processing/` entry the replay is still moving back to
   * `inbox/`. The gate is `null` for the recycle path's restart,
   * where `triggerRecycle` already awaited its own replay before
   * calling `installNewChild`.
   */
  async function runDispatchLoop(
    sender: ControlChannelSender,
    cohortAbort: AbortController,
    broadcaster: TerminalBroadcaster,
    replayGate: Promise<void> | null,
  ): Promise<void> {
    if (replayGate !== null) {
      await replayGate;
      if (cohortAbort.signal.aborted) return;
    }
    // Belongs to this loop, so a recycled child's loop starts without the
    // failures of the one it replaced.
    let loopFailures = 0;
    let dequeueFailingSince: number | null = null;
    while (!cohortAbort.signal.aborted) {
      // Capture the wake BEFORE the dispatch iteration (capture-before-check,
      // same discipline as the park-generation latch). `wakeDispatch` resolves
      // the CURRENT promise and swaps in a fresh one, so a mail that enqueues
      // DURING dispatchOne resolves THIS captured promise; capturing it after
      // dispatchOne would await the fresh, unresolved promise and strand that
      // mail until some later wake.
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
      if (unsettledMail.size > 0) {
        await settleFailedMail(cohortAbort);
        continue;
      }
      let dispatched: boolean;
      let failed = false;
      let dequeueFailure: string | null = null;
      dispatching = cohortAbort;
      try {
        dispatched = await dispatchOne(sender, cohortAbort, broadcaster);
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.error`dispatch loop iteration failed: ${message}`;
        if (cause instanceof DequeueFailedError) dequeueFailure = message;
        // A stopped child leaves its untaken mail for the respawn's replay.
        if (!cohortAbort.signal.aborted && untakenMail !== null) {
          takeOverFailedMail(untakenMail, cause);
        }
        // A failure deep inside the substrate is one the operator
        // must see. The loop continues -- a transient failure should
        // not wedge the deployment -- and tries again after a growing
        // wait, so mail a failed dequeue left in the inbox is not stranded
        // and a persistent fault is not busy-spun against.
        failed = true;
        dispatched = false;
      } finally {
        if (dispatching === cohortAbort) dispatching = null;
        // Between messages, so a long run of mail does not hold folds back.
        // A recycle's other loop can still be dispatching.
        if (dispatching === null) startQueuedFolds();
        // A stopped child leaves its untaken mail for the wake.
        if (!cohortAbort.signal.aborted) {
          untakenMail = null;
          dispatchRequestId = null;
          dispatchAnswer = null;
        }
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
      if (dispatched || unsettledMail.size > 0) continue;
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

  // Take over mail whose dispatch failed before the child committed it. Mail
  // the child was handed and has not answered for stays in processing/ until
  // it answers, since it can still commit it. Any other is owed a way back.
  function takeOverFailedMail(mail: UntakenMail, cause: unknown): void {
    if (dispatchRequestId !== null) {
      unansweredMail.set(dispatchRequestId, mail);
      return;
    }
    oweSettlement(mail, cause);
  }

  // Mail can be owed a way back while this dispatch waited on the run, as when
  // the child declines mail after its dispatch gave up on the answer. This mail
  // then goes back behind it instead of overtaking it.
  function giveWayToUnsettledMail(mail: UntakenMail): boolean {
    if (unsettledMail.size === 0) return false;
    logger.info`mail ${mail.messageId} goes back behind mail a failed dispatch left`;
    oweSettlement(
      mail,
      new DispatchGaveWayError(
        `mail ${mail.messageId} gave way to mail a failed dispatch left`,
      ),
    );
    return true;
  }

  // A wait that ran out says the run was busy, and giving way says earlier mail
  // goes first. Neither is the mail's or its dispatch's fault, so neither counts
  // against the mail.
  function oweSettlement(mail: UntakenMail, cause: unknown): void {
    const counts = !(
      cause instanceof DispatchWaitTimeoutError ||
      cause instanceof DispatchGaveWayError
    );
    const failures =
      (dispatchFailures.get(mail.identity) ?? 0) + (counts ? 1 : 0);
    dispatchFailures.set(mail.identity, failures);
    unsettledMail.set(mail.identity, { ...mail, failures, counts });
    // The declined delivery used up the input channel the dispatch knew, and
    // a run still parked on it sends no new park notice.
    if (cause instanceof MailDeclinedError) {
      void reEmitParkedCorrelations().catch((reEmitCause: unknown) => {
        logger.warn`asking the child what it is parked on after it declined mail ${mail.messageId} failed: ${reEmitCause instanceof Error ? reEmitCause.message : String(reEmitCause)}`;
      });
    }
  }

  // The child's answer for mail whose dispatch had already failed.
  function settleUnansweredMail(requestId: string, committed: boolean): void {
    const mail = unansweredMail.get(requestId);
    if (mail === undefined) return;
    unansweredMail.delete(requestId);
    if (committed) {
      // The run took it, so it is consumed once the run next parks or ends.
      dispatchFailures.delete(mail.identity);
      ownedMessages.add(mail.identity);
      return;
    }
    oweSettlement(
      mail,
      new MailDeclinedError(
        `the workflow child declined mail ${mail.messageId} for run ${mail.runId}`,
      ),
    );
    wakeDispatch();
  }

  // Put the first mail a failed dispatch left back in the inbox for another
  // try, or reject it once its tries are spent, and then wait out its backoff.
  // A write that fails is tried again after a wait of its own: the dispatch
  // takes no other mail meanwhile, since that mail would overtake this one.
  async function settleFailedMail(cohortAbort: AbortController): Promise<void> {
    const mail = unsettledMail.values().next().value;
    if (mail === undefined) return;
    const spent = mail.failures >= DISPATCH_ATTEMPTS;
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
              message: `Workflow run ${mail.runId} could not take the mail in ${String(mail.failures)} attempts`,
            },
          },
        );
        logger.error`rejected inbound mail ${mail.messageId}: its dispatch to run ${mail.runId} failed ${String(mail.failures)} times`;
        dispatchFailures.delete(mail.identity);
      } else {
        await inboxPrimitives.replayProcessingToInbox(
          bindings.repoStore,
          inboxWritePrincipal,
          bindings.workflowRunRepoId,
          bindings.deploymentMailAddress,
          { onlyIdentities: new Set([mail.identity]) },
        );
        if (mail.counts) {
          waitMs = dispatchRetryBackoffMs * 4 ** (mail.failures - 1);
        }
      }
      unsettledMail.delete(mail.identity);
      settleWriteFailures = 0;
    } catch (cause) {
      // Something else consumed it already, so nothing is left to settle.
      if (cause instanceof NotInProcessingError) {
        unsettledMail.delete(mail.identity);
        dispatchFailures.delete(mail.identity);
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
    const sender = cohort.controlSender;

    const requestId = `cancel-${String((cancellationSeq += 1))}`;
    const prepared = Promise.withResolvers<string | undefined>();
    pendingCancellations.set(requestId, {
      broadcaster: cohort.terminalBroadcaster,
      resolve: prepared.resolve,
    });
    try {
      await sender.send({
        type: "cancel.prepare",
        data: { requestId, runId: opts.runId, reason: opts.reason },
      });
      const error = await prepared.promise;
      if (error !== undefined) throw new Error(error);
      cohort.terminalCohortAbort.signal.throwIfAborted();
      if (activeControlSender() !== sender)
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
      pendingCancellations.delete(requestId);
      noteStandbyProgress();
    }
  }

  async function shutdown(): Promise<void> {
    await shutdownInternal({ reason: "shutdown requested" });
  }

  type ShutdownOptions = {
    reason: string;
    // Terminal phase the teardown lands in. Defaults to `stopped` (a clean
    // shutdown); the crash-loop latch passes `crash-looping` so the terminal
    // state records why the deployment is down.
    terminalPhase?: "stopped" | "crash-looping";
    // True when the supervisor is driving ITSELF to a terminal phase (the
    // crash-loop latch, a channel crash off `running`, a recycle failure) as
    // opposed to the host requesting `shutdown()`. Gates the `onSelfTerminate`
    // fire below. The terminal phase alone cannot carry this: a self-terminated
    // and a host-requested teardown both land in `stopped`.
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
    // shutdownInternal is designed to be TOTAL: when a child is up it must
    // always kill it and always reach `stopped`, no matter which teardown
    // step throws. Rather than depend on every step being individually
    // non-throwing (an approach that has already leaked an escape hatch),
    // the whole teardown body runs inside one `try`. It requests the child
    // kill before waiting for teardown; `finally` requests it if that point
    // was never reached and always completes the terminal transition.
    // This is the documented shutdown carve-out to the
    // fail-loud rule: leaking the child or wedging the supervisor in
    // `stopping` is strictly worse than logging and continuing, so the
    // steps that can throw surface at `logger.warn` and execution proceeds.
    // (`terminalCohortAbort.abort`, `rejectCohortAwaiters`, and
    // `wakeDispatch` cannot throw, and the broadcaster's `dispose` is total
    // by construction; they sit inside the `try` regardless so the
    // invariant survives if that ever changes.)
    const accumulatorsToDispose = [...drainAccumulators.values()];
    const childrenToStop = new Set(uninstalledChildren);
    if (cohort !== null) childrenToStop.add(cohort.handle);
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
      // Stop every armed drainTimeout accumulator before tearing the child
      // down. An accumulator left running would otherwise fire its
      // `setTimeout` callback (or its terminal-event watcher's settle hook)
      // against a shutdown-mid-flight supervisor.
      stopDrainAccumulators("shutdown");
      cohortRunIds.clear();
      runInputChannels.clear();
      parkNotifyWaiters.clear();
      parkGenerations.clear();
      if (cohort !== null) {
        cohort.terminalCohortAbort.abort();
        // Reject every pending merge round-trip and park-notify waiter
        // so handler closures awaiting them (including fire-and-forget
        // `handleSubstrateWriteRequest` instances) cannot outlive the
        // dying cohort. Without this, the `await new Promise` inside
        // each handler would sit forever on a resolver the dying control
        // channel will never invoke.
        rejectCohortAwaiters("shutdown");
        // Dispose the cohort broadcaster so any minted iterator settles
        // with `done: true` -- the dispatch loop's `waitForRunTerminal`
        // and any drainTimeout watcher unblock through the same shutdown
        // path the cohort abort drives.
        cohort.terminalBroadcaster.dispose();
        // Wake the dispatch loop so its `dispatchWake` await settles
        // and the loop notices the cohort abort. Without the wake, the
        // loop's `Promise.race` would sit on the wake promise until
        // some other actor woke it.
        wakeDispatch();
      }
      // A dispatch may be blocked writing to an unresponsive child. Killing
      // before awaiting its loop releases that pipe and the cancellation wait.
      killChildren();
      // An already-started signed append may finish after the child exits.
      // Own that write through teardown before the host releases its bindings.
      await Promise.allSettled([...cancellationCommits]);
      // Await every accumulator's `disposed()` so a pending escalation
      // commit or terminal-event watcher coroutine cannot outlive the
      // supervisor and fire against torn-down bindings.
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
        // Await the spawn-time replayProcessingToInbox before tearing
        // the bindings down. The replay's substrate write
        // (`processing/` -> `inbox/` rename via a tree commit) must
        // settle before the supervisor's exit; without the await the
        // substrate I/O outlives the supervisor and a subsequent boot
        // can observe a partially-applied replay.
        await held.replayDone.catch(() => {
          /* swallowed: the replay's own catch already surfaces the
             failure to the supervisor's warn channel; the shutdown
             path only waits for the substrate write to settle. */
        });
      }
      if (held !== null && held.sweepDone !== null) {
        // Await the spawn-time compaction sweep before teardown so an
        // in-flight fold's substrate commit does not outlive the supervisor
        // and interleave with the next incarnation's boot. Teardown latency
        // is bounded by the recovery backlog (see the `sweepDone` field
        // docstring); a normal boot has zero or one pending fold.
        await held.sweepDone.catch(() => {
          /* swallowed: the sweep's own catch already surfaces failures to
             the supervisor's warn channel; the shutdown path only waits for
             the in-flight fold's substrate commit to settle. */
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
      // Disarm the crash-loop stable-run reset timer so it cannot fire
      // against a torn-down supervisor. Also drop any pending child exit
      // that `maybeHandleChildExit` recorded but declined to act on -- it
      // leaves one pending when a respawn was in flight, or when the phase
      // had already left `running`. (The crash-loop latch path does NOT
      // leave one pending: `maybeHandleChildExit` nulls `pendingChildExit`
      // before invoking the handler that latches.) A shutdown-initiated
      // kill of a live child in the `finally` below resolves its
      // `handle.exited`, so the watcher may re-record a pending exit AFTER
      // this clear -- harmless: the phase is terminal, so
      // `maybeHandleChildExit` no-ops on it, and `spawn()` requires `idle`,
      // so the stale slot is never re-examined.
      clearStableRunResetTimer();
      // Cancel every armed respawn backoff wait. The phase was flipped to
      // `stopping` synchronously above, so each parked respawn coroutine
      // this unblocks re-checks the phase and bails without respawning.
      cancelRespawnBackoffWaits();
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
      // Load-bearing: the child kill and the `stopped` transition run
      // whatever happened above, so a throwing teardown step can neither
      // leak the child nor wedge the supervisor in `stopping`. The kill is
      // itself guarded so a throw here cannot re-escape the `finally`.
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
        await cohort.eventPump.catch(() => {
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
    // Surface a self-termination to the host after the terminal transition is
    // committed. Concurrent shutdown callers share this teardown. Catch sink
    // failures so they cannot escape a completed shutdown.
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
   * Internal drain implementation. The `fromRecycle` flag admits the
   * `recycling` phase for the recycle path's drain step (which runs
   * BEFORE `abortPriorCohort` and `kill`, against the still-live
   * controlSender). External callers leave it `false`, so a stray
   * drain that lands during the kill/respawn gap is dropped silently
   * at the public surface rather than writing into a controlSender
   * that `triggerRecycle` is about to tear down.
   *
   * The asymmetry with `deliverSignal`, which throws on `recycling`,
   * is intentional: `drain()` is documented as best-effort no-op for
   * `idle`/`stopping`/`stopped` so the host shutdown sequence can
   * call it unconditionally without sniffing the phase; tightening
   * `recycling` to a throw would break that contract for callers
   * that interleave drain and shutdown. The dropped frame surfaces
   * in operator logs only; callers that need a guaranteed-delivered
   * drain should consult the supervisor's phase first.
   */
  async function drainImpl(
    opts: DrainOpts,
    ctx: { fromRecycle: boolean },
  ): Promise<void> {
    // Drain is meaningful only when a workflow-process child is up;
    // calling it from any non-active phase (`idle`/`stopping`/`stopped`/
    // `crash-looping`) is a no-op so the higher-level host shutdown
    // sequence can call drain unconditionally without sniffing the phase.
    // The recycle path calls drain via `drainImpl({}, { fromRecycle: true })`
    // and admits `recycling` because the drain step runs against a
    // still-live controlSender before the kill lands.
    if (
      state.phase !== "running" &&
      state.phase !== "starting" &&
      !(ctx.fromRecycle && state.phase === "recycling")
    ) {
      return;
    }
    // Forward the `drain` control mail to the child. The child's
    // `DrainController` flips its signal on receipt; the runtime
    // body's four observation points read the change on the next
    // tick. The supervisor never blocks on the child's acknowledgement
    // -- the accumulator below is the deadline-keeper, not the round
    // trip.
    const sender = state.controlSender;
    await sender.send({
      type: "drain",
      data: { deadlineMs: opts.deadlineMs },
    });
    // A standby stop or a respawn during the send already dropped the drain
    // deadlines, and the child they were for is gone.
    const cohort = activeCohort();
    if (cohort === null || cohort.controlSender !== sender) return;
    // Arm one accumulator per in-flight run. Each accumulator's
    // `escalate` path commits a signed `CancelRequested{origin:
    // "supervisor-drain"}` against the workflow-run repo via the
    // existing `commitCancelRequested` substrate path, so the runtime
    // body's cancellation cascade tears the run down without the
    // supervisor having to thread any per-run wiring beyond what the
    // accumulator already encapsulates.
    //
    // Runs that are already parked do not need drain escalation; the
    // runtime parks the run and the supervisor simply stops delivering
    // new mail. The cohort abort on shutdown/recycle will eventually
    // tear the run down.
    const cohortSource = perCohortTerminalSource(
      cohort.terminalCohortAbort,
      cohort.terminalBroadcaster,
    );
    for (const runId of cohortRunIds) {
      if (drainAccumulators.has(runId)) continue;
      if (runInputChannels.has(runId)) continue;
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
    // The contention read (`respawnInProgress`) stays here in the caller's
    // precondition zone rather than inside `runRespawn`: an operator double-
    // recycle is an error and must throw. `runRespawn` sets the latch
    // synchronously at entry, so this read and that set are never separated
    // by an await, and no second respawn can interleave between them.
    return runRespawn({
      origin: opts.origin ?? "operator",
      reason: opts.reason,
      prior: state,
      priorContext: spawnContext,
      drain: async (deadlineMs) => {
        // The recycle path's drain step shares the drain primitive but
        // bypasses the public surface's `recycling` silent-no-op so the
        // still-live controlSender (this step runs BEFORE abortPriorCohort
        // + kill) receives the frame. The public `drain()` silently no-ops
        // on `recycling` for external callers because the kill/respawn gap
        // can leave the controlSender dying.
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
    if (state.phase !== "running" || exitedGeneration === childGeneration) {
      return Promise.reject(
        new StandbyDeferredError("the workflow child is restarting"),
      );
    }
    const done = Promise.withResolvers<StandbyOutcome>();
    const attempt: StandbyAttempt = {
      generation: childGeneration,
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
      childExited: false,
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
    if (state.phase !== "running" || exitedGeneration === childGeneration) {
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
    const generation = childGeneration;
    const abandon = new AbortController();
    const done = refuseUnlessIdle(
      {
        generation,
        abandon,
        get childExited() {
          return exitedGeneration === generation;
        },
        minQuietMs,
      },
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
    if (untakenMail !== null) {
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
    return unsettledMail.size > 0 || unansweredMail.size > 0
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
        childWrites !== final.writes ||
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
      pendingQuietQueries.set(requestId, resolve);
    });
    const deadline = now?.deadline;
    const wait = now === undefined;
    try {
      // A send fails only once the child is going away. A wedged child can
      // block it instead, which the abandon and the deadline must still end.
      const sent = cohort.controlSender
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
        return { quiet: false, writes: childWrites };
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
      pendingQuietQueries.delete(requestId);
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
      childGeneration !== attempt.generation ||
      attempt.childExited
    ) {
      throw new StandbyDeferredError(
        "the workflow child restarted while entering standby",
      );
    }
    return state;
  }

  // Nothing the supervisor drives for the child is in flight.
  function isStandbyQuiet(): boolean {
    return (
      dispatchIdle() &&
      // A frozen attempt's final check starts the queued folds.
      (standbyAttempt?.frozen === null || queuedFolds.length === 0) &&
      detachedWrites.size === 0 &&
      pendingCancellations.size === 0 &&
      cancellationCommits.size === 0 &&
      deliveringSignals === 0 &&
      inputCommits.size === 0 &&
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
    if (held === null || attempt.childExited) return;
    for (const request of held) {
      ownDetachedWrite(
        handleSubstrateWriteRequest(request).catch((cause) => {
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
    const correlations = await queryParkedCorrelations(cohort.controlSender);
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
    const exited = live.handle.exited.then(
      () => true,
      () => true,
    );
    // Not awaited: a wedged child can block the send, and the kill must not
    // wait for it.
    void live.controlSender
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
      await killChildHandle(live.handle, DEFAULT_KILL_TIMEOUT_MS, {
        setTimer: readySetTimer,
        clearTimer: readyClearTimer,
        logger,
      }).catch((cause: unknown) => {
        logger.warn`killing the child in standby failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    }
    await live.eventPump.catch(() => {
      /* the child is gone; its event channel ending is expected */
    });
    live.terminalCohortAbort.abort();
    rejectCohortAwaiters("standby");
    if (pendingChildExit?.generation === attempt.generation) {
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
        armStableRunResetTimer(childGeneration);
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
   * Shared kill/replay/respawn/install driver. The caller has already
   * snapshotted the supervisor's active state and spawn context as
   * `prior`/`priorContext`; this function transitions to `recycling`, runs the
   * six-step `triggerRecycle` sequence with the caller-supplied `drain` step,
   * and swaps in the new cohort via the inline `installNewChild` callback. A
   * recycle, a crash respawn, and the wake of a child in standby call it; the
   * last two pass a no-op drain, since their child is already dead. A restored
   * standby has no cohort: it stays in `standby` until its first child is
   * installed, and replays only mail a failed boot replay left behind.
   */
  async function runRespawn(args: {
    origin: RecycleOrigin;
    reason: string;
    prior: Extract<SupervisorState, { phase: "running" | "standby" }>;
    priorContext: SpawnContext;
    drain: (deadlineMs: number) => Promise<void>;
  }): Promise<RecycleAttempt> {
    // Set synchronously at entry (before any await) so the caller's
    // contention read and this set cannot be separated by an event-loop
    // turn; two respawns can never interleave.
    respawnInProgress = true;
    const { origin, reason, prior, priorContext, drain } = args;
    const cohort = prior.phase === "standby" && prior.restored ? null : prior;
    // The cohort abort no longer fires up-front. triggerRecycle drives
    // the drain step against a LIVE cohort first, then invokes
    // `abortPriorCohort` (the callback below) between the drain and the
    // kill, and replays the processing mail after the kill. Aborting
    // up-front would starve drain accumulators of live terminal events;
    // aborting after the kill would race the dispatch loop's next
    // iteration against the controlSender that's about to disappear.
    const priorDispatchLoop = cohort === null ? null : cohort.dispatchLoop;
    // Transition to `recycling`. Inbound mail continues to flow through
    // `enqueueInbox` unchanged; the prior dispatch loop is still alive
    // for the drain window and keeps forwarding to the dying child.
    // After triggerRecycle's `abortPriorCohort` callback fires, the
    // loop notices the abort and exits before the kill lands. The new
    // dispatch loop picks up the inbox once `installNewChild` swaps
    // the wiring.
    if (cohort !== null) {
      state = {
        phase: "recycling",
        handle: cohort.handle,
        controlSender: cohort.controlSender,
        channelId: cohort.channelId,
        eventPump: cohort.eventPump,
        onInferenceEvent: cohort.onInferenceEvent,
        mailUnsubscribe: cohort.mailUnsubscribe,
        terminalCohortAbort: cohort.terminalCohortAbort,
        terminalBroadcaster: cohort.terminalBroadcaster,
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
          current:
            cohort === null
              ? null
              : {
                  handle: cohort.handle,
                  controlSender: cohort.controlSender,
                  channelId: cohort.channelId,
                  eventPump: cohort.eventPump,
                },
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
            rejectCohortAwaiters("recycle");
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
            // Fired by triggerRecycle between the drain and the kill.
            // The prior dispatch loop notices the abort on its next
            // wake and exits before the kill drops the child.
            cohort?.terminalCohortAbort.abort();
            wakeDispatch();
          },
          // Kept inline rather than extracted: this cohort-swap closes over
          // the supervisor's full mutable cohort state (drainAccumulators,
          // cohortRunIds, runInputChannels, parkNotifyWaiters, parkGenerations,
          // rejectCohortAwaiters, spawnContext, plus `prior`/`priorContext`).
          // A standalone helper would take all of it as parameters for zero
          // reuse -- the crash-respawn path reaches this callback transitively
          // through `runRespawn`, so it needs no separate extraction.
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
            // The previous cohort was aborted inside triggerRecycle
            // by the `abortPriorCohort` callback (after drain, before
            // kill) so the prior dispatch loop did not
            // race the kill/respawn gap. Stop every armed accumulator
            // (they were tracking runs that lived inside the killed
            // child); the resumed child re-discovers any survivors
            // and the next `drain()` mints fresh accumulators
            // against the new cohort.
            stopDrainAccumulators("recycle");
            cohortRunIds.clear();
            runInputChannels.clear();
            parkNotifyWaiters.clear();
            parkGenerations.clear();
            // Reject every pending merge round-trip and park-notify
            // waiter registered against the dying cohort so handler
            // closures cannot survive the kill/respawn gap. The new
            // child will re-issue substrate writes through fresh
            // handlers under the new cohort's channel.
            rejectCohortAwaiters("recycle");
            // The respawn's replay put back every mail no run took.
            untakenMail = null;
            unsettledMail.clear();
            unansweredMail.clear();
            dispatchRequestId = null;
            dispatchAnswer = null;
            // Dispose the prior cohort's broadcaster so any minted
            // iterator still held by the aborted dispatch loop or a
            // stopped accumulator settles with `done: true`. The next
            // cohort gets a fresh broadcaster wired below.
            cohort?.terminalBroadcaster.dispose();
            // Mint a fresh cohort abort and start a new dispatch
            // loop against the new child's controlSender.
            const newCohortAbort = new AbortController();
            const newBroadcaster = createTerminalBroadcaster();
            const newDispatchLoop = runDispatchLoop(
              wiring.controlSender,
              newCohortAbort,
              newBroadcaster,
              null,
            );
            ownDispatchLoop(newDispatchLoop);
            void newDispatchLoop.catch((cause) => {
              const message =
                cause instanceof Error ? cause.message : String(cause);
              logger.error`dispatch loop (post-recycle) terminated with error: ${message}`;
            });
            // Transition back to running with the new wiring; the
            // mail subscription and registration are unchanged.
            state = {
              phase: "running",
              handle: wiring.handle,
              controlSender: wiring.controlSender,
              channelId: wiring.channelId,
              eventPump: wiring.eventPump,
              onInferenceEvent: priorContext.onInferenceEvent,
              mailUnsubscribe: prior.mailUnsubscribe,
              terminalCohortAbort: newCohortAbort,
              terminalBroadcaster: newBroadcaster,
              dispatchLoop: newDispatchLoop,
              replayDone: null,
              sweepDone: prior.sweepDone,
            };
            uninstalledChildren.delete(wiring.handle);
            // Bump the generation and arm the exit-watcher for the
            // respawned child atomically with this running transition, so
            // the predecessor's watcher (already stale by generation) never
            // drives a spurious respawn and a crash of THIS child is
            // classified against the new generation.
            armChildForRunning(wiring.handle);
            const now = bindings.recyclePolicyNow ?? defaultNow;
            spawnContext = {
              definitionHash: priorContext.definitionHash,
              onInferenceEvent: priorContext.onInferenceEvent,
              spawnedAt: now(),
            };
            armRecyclePolicy(spawnContext.spawnedAt);
            // Re-arm the upstream control pump on the new wiring's
            // iterator. The old wiring's iterator ended when the
            // recycle path killed the predecessor handle. The new
            // pump closes over the NEW cohort's broadcaster so a
            // `terminal.event` arriving on the new iterator routes
            // to the new cohort's listeners; the prior cohort's pump
            // (still draining its own iterator) closed over the
            // prior cohort's broadcaster and is unaffected by this
            // wiring swap.
            void pumpUpstreamControl(controlIncoming, newBroadcaster).catch(
              (cause) => {
                const message =
                  cause instanceof Error ? cause.message : String(cause);
                logger.error`upstream control pump (post-recycle) failed: ${message}`;
              },
            );
            // Kick the new dispatch loop so it picks up any inbox
            // entries the previous cohort's replayProcessingToInbox
            // just moved back.
            wakeDispatch();

            // Trigger A on the recycle seam: the respawned child re-parks any
            // surviving parked run without re-emitting, and a recycle leaves
            // the hub link untouched so the reconnect trigger never fires --
            // so re-drive the re-registration here too. Same fire-and-forget
            // contract as the spawn seam; the fresh cohort's controlSender is
            // in `state` now, and its pump (armed above) routes the response.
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
          // Edge-resolved once at the supervisor factory; recycle bounds
          // the respawn handshake with the same value the spawn path uses.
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
      // After the recycle, await the previous cohort's dispatch
      // loop so a teardown coroutine cannot survive past the
      // recycle's return point.
      if (priorDispatchLoop !== null) {
        await priorDispatchLoop.catch(() => {
          /* swallowed: dispatch-loop failures are surfaced by the
             loop's own logger. */
        });
      }
    } catch (cause) {
      // `triggerRecycle` failed after we transitioned to `recycling`.
      // Leaving the supervisor in `recycling` indefinitely would wedge
      // every subsequent operation; the only recovery would be a host-
      // level shutdown. Tear the prior cohort down through the same
      // path a real shutdown uses so the supervisor reaches a clean
      // `stopped` state, then re-throw so the operator sees the
      // failure and can redeploy.
      //
      // This teardown-to-`stopped` is shared by both callers, and that is
      // deliberate. A crash-origin respawn whose spawn/wire/handshake fails
      // is a broken deploy (a bad binary, unreadable credentials), NOT a
      // flapping child, so it does NOT feed the crash-loop exit counter and
      // does NOT reach `crash-looping`; conflating a mechanism failure with
      // a flap would muddy what that counter means. It reaches `stopped`,
      // the same terminal a failed operator recycle reaches. (Consequence:
      // this path leaves no `RunFailed` tombstone, unlike the exit-count
      // latch; the crash-respawn happy path -- a clean child death whose
      // respawn succeeds -- is what the crash-loop guard bounds.)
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
      // Drain any child exit observed during the respawn. A crash of the
      // freshly-installed child that raced this respawn's completion was
      // deferred (respawnInProgress was set); handle it now that the latch
      // is clear. A pending exit for a superseded generation drops as stale.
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
    // The supervisor is the single producer of `signal.deliver` control
    // IPC frames. Routing every signal delivery through the same child
    // makes the workflow-process the single writer of `runs/<runId>/events/`
    // on the sidecar side; the pack-push pipeline that propagates the
    // commit to the hub never observes a concurrent writer at the
    // same ref.
    //
    // `recycling` is rejected: during recycle, `state.controlSender`
    // still points at the dying child's sender, so a `signal.deliver`
    // either buffers behind the SIGTERM (best case) or writes into a
    // closed pipe and is silently lost (worst case). Rejecting here
    // surfaces the race to the caller so they can retry after the
    // recycle completes.
    if (state.phase !== "running" && state.phase !== "starting") {
      throw new Error(
        `supervisor: deliverSignal called in phase ${state.phase}; expected starting/running`,
      );
    }
    // Refresh the run's grant floor on the SAME control channel immediately
    // before the signal, so a standing ("always") approval resolved for a
    // parked run lowers the floor for the resumed run's later calls. Ordering
    // is structural: both frames ride this single seq-ordered FIFO, so the
    // `grants-updated` is observed by the child ahead of the `signal.deliver`
    // -- no dependence on hub-side dispatch timing. Best-effort by design; a
    // failed refresh is non-fatal (the durable file still governs the next
    // barrier), and it only re-reads that file, so a signal with no standing
    // approval just re-pushes the unchanged floor.
    await deliverGrants(opts.runId);
    // `deliverGrants` awaits a substrate read, yielding the event loop. A
    // crash/recycle can land in that window and swap `state` (its
    // `controlSender` then points at the dying child). Re-assert the phase the
    // pre-await guard checked, so the signal is never written into a recycling
    // child's closing pipe; the caller retries once the recycle completes. The
    // phase is read through the full union type because the pre-await guard
    // control-flow-narrowed `state`, which the yield may have invalidated.
    const phaseAfterRefresh: SupervisorState["phase"] = state.phase;
    if (phaseAfterRefresh !== "running" && phaseAfterRefresh !== "starting") {
      throw new Error(
        `supervisor: deliverSignal raced a recycle in phase ${phaseAfterRefresh}; expected starting/running`,
      );
    }
    const requestId = nextInputRequest(null);
    try {
      await state.controlSender.send({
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
      inputCommits.delete(requestId);
      throw cause;
    }
  }

  function nextInputRequest(input: RunInput | null): string {
    const requestId = `input-${String((inputSeq += 1))}`;
    inputCommits.set(requestId, input);
    return requestId;
  }

  function releaseTakenInput(input: RunInput): void {
    if (takenInputs.get(input.runId) === input.correlationId)
      takenInputs.delete(input.runId);
  }

  // A dispatch sends no input during a standby attempt's final check. The
  // attempt refuses while the dispatch holds mail the child has not taken, so
  // the input goes out once the check ends.
  async function deliveryAllowed(cohortAbort: AbortController) {
    for (;;) {
      const frozen = standbyAttempt === null ? null : standbyAttempt.frozen;
      if (frozen === null) return !cohortAbort.signal.aborted;
      bindings.onStandbyWait?.("input");
      await whileDispatchWaits(
        cohortAbort,
        raceAbort(cohortAbort.signal, frozen.promise),
      );
      if (cohortAbort.signal.aborted) return false;
    }
  }

  async function whileDispatchWaits<T>(
    cohortAbort: AbortController,
    wait: Promise<T>,
  ): Promise<T> {
    dispatchWaiting = cohortAbort;
    noteStandbyProgress();
    try {
      return await wait;
    } finally {
      if (dispatchWaiting === cohortAbort) dispatchWaiting = null;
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
    for (const identity of identities) ownedMessages.add(identity);
    const runId = deriveWorkflowRunId(bindings.deploymentMailAddress);
    const parked = opts.childRunning && parkGenerations.has(runId);
    if (parked || terminalRunIds.has(runId)) consumeOwnedMessages(runId);
  }

  function consumeOwnedMessages(runId: string): void {
    if (runId !== deriveWorkflowRunId(bindings.deploymentMailAddress)) return;
    // The mail stays in processing/ for the next boot's scan, which keeps it
    // for a run still live.
    if (detachedWritesClosed) return;
    for (const identity of [...ownedMessages]) {
      ownedMessages.delete(identity);
      consumeOwnedMessage(runId, identity, 1);
    }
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
    // Compute the next mirror first. It must advance regardless of phase so the
    // NEXT spawn/barrier re-asserts this update: a credential revoked while the
    // supervisor holds no live child (a crash-loop retry, a recycle transient)
    // must still be gone when the child (re)starts, not resurrected from the
    // frozen deploy delivery. This is what makes an offline-revoke reconcile
    // durable even when it arrives at a supervisor without a running child.
    const next = mergeCredentialDelivery(
      currentCredentialDelivery,
      opts.delivery,
      opts.revoke,
    );
    // Advance the mirror and the authority revision BEFORE the send. An
    // `authority.set` resend builds its frame from the mirror when it sends,
    // and it re-reads when the revision moved during its grants read. So a
    // resend either queues its frame ahead of this update's, or carries this
    // update itself; it never replaces the child's cell with an older mirror
    // after this frame. A whole-object swap via the same merge the child
    // applies, so a concurrent reader sees a coherent object. If the send
    // below throws, the mirror is ahead of a child that is already gone; the
    // next child gets the mirror in its `authority.set`.
    currentCredentialDelivery = next;
    authorityRevision += 1;
    // Send to the live child ONLY in starting/running. Outside those the control
    // sender points at a dying/absent child, so a frame would buffer behind a
    // SIGTERM or write into a closed pipe; the mirror advance above is the sole
    // effect, and the child that eventually spawns is seeded from it. The
    // supervisor is the single producer of `credentials-updated` frames.
    if (state.phase === "running" || state.phase === "starting") {
      await state.controlSender.send({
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
      await sendAuthority(state.controlSender, failed ? "keep" : snapshot);
      return;
    }
  }

  /**
   * Refresh a live run's grant floor mid-run: re-read this run's durable
   * `runs/<runId>/grants.json` (via `onRunStart`, the same read the pre-trigger
   * barrier uses) and push it to the child as a `grants-updated` frame. The
   * enforcement path for a standing (`scope: "always"`) approval, which lowers
   * a tool's `ask` to `allow` in that file: the barrier only runs before a
   * trigger/signal dispatch, so a run already executing (or being resumed
   * without a fresh barrier) needs this to observe the change now.
   *
   * Distinct from `pushRunGrants` on two axes, both deliberate:
   * - It NEVER synthesizes a `RunFailed`. A refresh for a run whose child is
   *   not live is normal (the durable file already carries the change and the
   *   next barrier or respawn re-reads it), so it no-ops (`skipped`) rather
   *   than failing the run, and a send failure to a live child is logged
   *   loudly but stays non-fatal (the file still wins at the next barrier).
   * - It only ever pushes the durable file's contents through `onRunStart`; it
   *   accepts no caller-supplied grants, so it can only tighten or refresh a
   *   floor, never inject one a deploy did not approve.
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
      await state.controlSender.send({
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
  // Terminal: the crash-loop guard latched after too many unexpected child
  // exits. Distinct from `stopped` (a clean shutdown) so the supervisor
  // does not respawn and a re-entrant `shutdown()` is idempotent. The
  // durable external signal is the run's `RunFailed` status, not this
  // in-memory phase.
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

type ActiveState = {
  handle: SubprocessHandle;
  controlSender: ControlChannelSender;
  channelId: string;
  eventPump: Promise<void>;
  onInferenceEvent: (event: EventPayload) => void;
  mailUnsubscribe: (() => void) | null;
  /**
   * Per-spawn cohort abort controller for terminal-event watchers
   * and the dispatch loop. Each watcher the supervisor mints inside
   * `drain()` (via the accumulator) borrows this controller's
   * signal; the dispatch loop borrows the same signal so its
   * `dispatchOne` iteration tears down cleanly on shutdown / recycle.
   * `shutdownInternal` aborts the controller alongside
   * `mailUnsubscribe`; `installNewChild` mints a fresh controller
   * for the recycled cohort so a watcher / loop iteration minted in
   * the previous cohort cannot survive into the next.
   */
  terminalCohortAbort: AbortController;
  /**
   * Per-cohort terminal-run event broadcaster. The supervisor's
   * upstream control pump fans `terminal.event` frames into this
   * broadcaster; the dispatch loop and any armed drainTimeout
   * accumulator subscribe through its `source` accessor. Lifetime
   * matches `terminalCohortAbort`: shutdown / recycle dispose the
   * broadcaster so every minted iterator settles with `done: true`.
   */
  terminalBroadcaster: TerminalBroadcaster;
  /**
   * Promise the dispatch loop's body resolves with on exit. The
   * `starting`-phase ActiveState carries `null` because the loop is
   * not started until the child emits `ready`; once `spawn()`
   * transitions to `running` the field carries the live loop
   * promise. The recycle that replaces this cohort awaits it.
   * `shutdownInternal` waits on every running loop through the
   * supervisor's `dispatchLoops`, including one a recycle has already
   * cleared from this field, so an iteration that is mid-await settles
   * before the supervisor tears the bindings down.
   */
  dispatchLoop: Promise<void> | null;
  /**
   * Settles when the spawn-time `replayProcessingToInbox` resolves
   * (or rejects, swallowed via the supervisor's warn log). Tracked
   * on the active-state record so `shutdownInternal` awaits the
   * replay's substrate write before tearing the bindings down. The
   * dispatch loop borrows the same promise as its first-iteration
   * gate, so any inbound mail that enqueues during the replay
   * window cannot dispatch ahead of an orphaned `processing/`
   * entry. The recycle-path ActiveState carries `null` because
   * `triggerRecycle` awaits its own replay inline before
   * `installNewChild` transitions back to `running`.
   */
  replayDone: Promise<void> | null;
  /**
   * Settles when the spawn-time compaction recovery sweep resolves (or
   * rejects, swallowed via the supervisor's warn log). Tracked on the
   * active-state record so `shutdownInternal` awaits its settlement before
   * tearing the bindings down. Unlike `replayDone`, the dispatch loop does
   * NOT borrow this promise: re-sealing interrupted folds is housekeeping and
   * must not gate the first dequeue. The recycle-path ActiveState carries
   * `prior.sweepDone` forward -- the sweep runs only at spawn, never on
   * recycle -- so the last incarnation still awaits the original sweep.
   *
   * Awaiting full settlement couples teardown latency to the recovery
   * backlog: the sweep is O(pending) serial substrate commits. This is
   * acceptable because each fold is an idempotent atomic commit, so a fold
   * abandoned at shutdown is simply re-proposed on the next boot; a normal
   * boot has zero or one pending run.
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

/**
 * Drain the event-channel receive iterator into the host-supplied
 * sink. The function resolves when the iterator ends (child exit or
 * crash callback fired). Any thrown error is logged and surfaced
 * to the supervisor's shutdown path.
 */
async function pumpEvents(
  iter: AsyncGenerator<EventPayload, void, void>,
  onInferenceEvent: (event: EventPayload) => void,
): Promise<void> {
  for await (const event of iter) {
    onInferenceEvent(event);
  }
}

/**
 * Project the wire shape of a `terminal.event` upstream control frame
 * into the workflow-vocabulary `TerminalRunEvent` discriminated union
 * the supervisor's downstream consumers (dispatch loop, drainTimeout
 * accumulators) reason about. The control-channel IPC validator
 * narrows `kind` and `error` upstream; the supervisor preserves that
 * narrowing here without re-validating.
 */
function terminalEventFromPayload(
  data: Extract<ControlPayload, { type: "terminal.event" }>["data"],
): TerminalRunEvent {
  if (data.kind === "RunCompleted") {
    return { kind: "RunCompleted", seq: data.seq, at: data.at };
  }
  if (data.kind === "RunCancelled") {
    return { kind: "RunCancelled", seq: data.seq, at: data.at };
  }
  // The wire schema makes `error.message` required when `kind` is
  // `RunFailed` (see control-channel `terminal.event` validator). A
  // missing message here would mean the upstream validator was bypassed
  // or the producer is non-conforming; surface that loudly rather than
  // silently coercing to an empty string.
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
 * Reconstruct a runtime `OutboundMessage` from the IPC wire projection.
 * The wire shape (`OutboundMessagePayload`) carries attachment bytes
 * base64-encoded and spells every optional field with a `"?"` suffix; an
 * absent field is omitted on the wire and stays omitted on the
 * reconstructed message so `exactOptionalPropertyTypes` is honored (an
 * `undefined`-valued optional would violate it). The wire validator
 * narrows `type` to the `InterchangeType` union (see
 * `OutboundMessagePayload` in the control-channel module), so it carries
 * straight onto the message without a cast.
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
