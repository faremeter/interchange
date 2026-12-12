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

import { getLogger } from "@intx/log";

import {
  claimCheckIdentity,
  scanRunsForBoot,
  StaleInboxEnqueueError,
  WriteNotDurableError,
} from "@intx/hub-sessions/substrate";
import { base64Encode } from "@intx/types/base64";
import {
  deriveDeliveryKey,
  deriveMessageId,
  type InboundDelivery,
} from "@intx/types/message-id";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type { WorkflowProjectionDefinition } from "@intx/types/sidecar";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { CancelOrigin } from "@intx/workflow";
import type { TerminalRunEvent } from "@intx/workflow/state-machine";

import type { ControlChannelSender } from "../ipc/control-sender";
import type { EventPayload } from "../ipc/event-channel";
import type { ControlPayload } from "../ipc/control-payloads";

import { toCredentialsSnapshotPayload } from "./credentials";
import { waitForReady } from "./child-handshake";
import { type LaunchedChild, launchChild } from "./child-launch";
import {
  createChild,
  createChildRoundTrips,
  pumpUpstreamControl,
  type Child,
  type PumpedFrameHandlers,
} from "./child-connection";
import { commitCancelRequested } from "./cancel-signing";
import { commitRunFailed } from "./terminal-commit";
import { recoverInterruptedCompactions } from "./run-event-recovery";
import type { DrainTimeoutAccumulator } from "./drain-timeout";
import {
  createRecyclePolicy,
  triggerRecycle,
  type RecycleAttempt,
  type RecycleOrigin,
  type RecyclePolicy,
} from "./recycle";
import type {
  RecordedStandby,
  SubprocessHandle,
  SuspensionRelease,
  TerminalEventSource,
  WorkflowSupervisorBindings,
} from "./types";
import type { TerminalBroadcaster } from "./terminal-broadcaster";
import {
  createAuthority,
  type DeliverCredentialsOpts,
  type ReadAuthority,
} from "./authority";
import {
  activeChild,
  childOf,
  lastRunningChild,
  hasLiveChild,
  holdsChild,
  isDown,
  type PendingSpawn,
  type SupervisorState,
} from "./lifecycle";
import { createCrashPolicy } from "./crash-policy";
import { createDispatchTelemetry } from "./dispatch-telemetry";
import { createMailLedger, type LedgerMail } from "./mail-ledger";
import { createMailDispatcher, trackRun } from "./mail-dispatcher";
import { standbyHistoryMatches } from "./recorded-standby";
import {
  createMailboxService,
  type MailboxCallRequest,
} from "./mailbox-service";
import {
  DEFAULT_KILL_TIMEOUT_MS,
  killChildHandle,
  waitDeadline,
} from "./child-termination";
import { createOutboundMail } from "./outbound-mail";
import {
  createSubstrateProxy,
  type ProxiedWriteRequest,
} from "./substrate-proxy";
import {
  CANCELLATION_WAKE,
  createStandby,
  type ParkedCorrelations,
  type StandbyOutcome,
} from "./standby";
import { resolveSupervisorConfig } from "./supervisor-config";

const logger = getLogger(["workflow-host", "supervisor"]);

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
   * ends, or mail needs the child.
   *
   * A signal, cancellation, the earliest timer or `wake` respawns the child.
   * Mail also wakes it unless its run is parked without a mail input.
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

/** How `restoreInStandby` restored a deployment. */
export type StandbyRestore =
  | { inStandby: true }
  | {
      inStandby: false;
      /** Why the child started, worded to follow "woken by". */
      reason: string;
    };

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

export type RecycleOpts = {
  reason: string;
  /**
   * Defaults to `"operator"`; the policy timer passes `"policy"` and the
   * child's `recycle.request` frame passes `"self"`.
   */
  origin?: RecycleOrigin;
};

/** Construct a per-deployment supervisor; every host dependency comes through `bindings`. */
export function createWorkflowSupervisor(
  bindings: WorkflowSupervisorBindings,
): WorkflowSupervisor {
  const config = resolveSupervisorConfig(bindings);
  const {
    accumulatorFactory,
    drainNow,
    drainSetTimer,
    drainClearTimer,
    drainTimeoutMs,
    inboxPrimitives,
    supervisorPrincipal,
    inboxWritePrincipal,
    readyTimeoutMs,
    readySetTimer,
    readyClearTimer,
    crashLoopMaxCount,
    crashLoopWindowMs,
    crashLoopStableResetMs,
    respawnBackoffInitialMs,
    respawnBackoffMaxMs,
    recyclePolicyNow,
    recyclePolicySetTimer,
    recyclePolicyClearTimer,
  } = config;
  let state: SupervisorState = { phase: "idle", launch: null };
  let shutdownPromise: Promise<void> | null = null;
  // Replacement processes belong to shutdown before their ready handshake
  // transfers ownership to the active state.
  const uninstalledChildren = new Set<SubprocessHandle>();
  const {
    credentialDelivery,
    authorityRevision,
    bumpAuthorityRevision,
    deliverCredentials,
    readAuthority,
    authorityData,
    sendAuthority,
    resendAuthority,
  } = createAuthority({ bindings, requireStepIds, liveControlSender });
  /**
   * Runs observed terminal in this process. Holding the observation covers the
   * window before the working tree shows the terminal commit. Membership is
   * permanent: the top-level run is never fired again.
   */
  const terminalRunIds = new Set<string>();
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
  const dispatchTelemetry = createDispatchTelemetry(bindings);
  const { legMarkStart, legMarkEnd } = dispatchTelemetry;
  /**
   * Step ids from the first child's verified definition, kept for the
   * deployment's life: every later child reports the same approved hash.
   */
  let stepIds: readonly string[] | null = null;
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
  let deliveringSignals = 0;
  // An exit seen while a respawn was in flight, handled once `runRespawn`
  // clears the latch.
  let pendingChildExit: { child: Child; reason: string } | null = null;
  const {
    recordCrash,
    currentRespawnBackoffMs,
    raiseRespawnBackoff,
    respawnBackoffRaised,
    clearStableRunResetTimer,
    armStableRunReset,
    waitRespawnBackoff,
    cancelRespawnBackoffWaits,
  } = createCrashPolicy({
    now: recyclePolicyNow,
    setTimer: readySetTimer,
    clearTimer: readyClearTimer,
    crashLoopMaxCount,
    crashLoopWindowMs,
    crashLoopStableResetMs,
    respawnBackoffInitialMs,
    respawnBackoffMaxMs,
  });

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
    const current = childOf(state);
    if (current === null) return false;
    if (current.handle === handle) return current.cohortAbort.signal.aborted;
    return !uninstalledChildren.has(handle);
  }

  // Reset the crash counter and backoff once the current cohort stays live
  // (or in standby) for `crashLoopStableResetMs`.
  function armStableRunResetTimer(): void {
    const child = lastRunningChild(state);
    armStableRunReset(
      () =>
        child === lastRunningChild(state) &&
        (state.phase === "running" || state.phase === "standby"),
    );
  }

  // Only a crash respawn and a wake arm the stable-run timer, after they swap
  // a child in.
  function armChildForRunning(child: Child): void {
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
    if (child !== lastRunningChild(state)) return;
    child.exited = true;
    standbyController.noteChildExited(child);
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
    if (pending.child !== lastRunningChild(state)) {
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
    if (state.phase !== "running") {
      // Raced a shutdown or recycle, which owns teardown.
      return;
    }
    // During the backoff below the phase is still `running` with this dead
    // child current, which the timer would read as stable.
    clearStableRunResetTimer();
    const { nowMs, crashCount, crashLooped } = recordCrash();
    if (crashLooped) {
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
    const thisBackoffMs = currentRespawnBackoffMs();
    logger.warn`workflow-process exited unexpectedly; respawning after ${String(thisBackoffMs)}ms backoff (${reason})`;
    await waitRespawnBackoff(thisBackoffMs);
    // A recycle or shutdown may have run during the backoff. No await
    // separates this re-check from `runRespawn`'s synchronous
    // `respawnInProgress` set, so nothing can interleave.
    if (state.phase !== "running" || state.child !== child) {
      // The backoff log promised a respawn; say why none came.
      logger.info`respawn backoff elapsed but the crashed cohort is no longer the running one; skipping respawn (phase=${state.phase}, crashed pid ${String(child.handle.pid)}, current pid ${String(lastRunningChild(state)?.handle.pid)}): ${reason}`;
      return;
    }
    // Only now, so a bail above does not inflate the next wait.
    raiseRespawnBackoff();
    await runRespawn({
      origin: "crash",
      reason,
      prior: state,
      // The child is already dead, so there's nothing to drain.
      drain: async () => undefined,
    });
    armStableRunResetTimer();
  }

  const mailboxService = createMailboxService({
    bindings,
    activeControlSender,
  });
  const { commitInboundToMailbox, mutateMailbox, callMailbox } = mailboxService;

  // Resolves once the mail is durably accepted and rejects otherwise. The host
  // acks on resolve and withholds on reject, so the hub redelivers.
  async function onMailMessage(delivery: InboundDelivery): Promise<void> {
    if (isDown(state)) {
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
    // Standby decides whether to wake for queued mail. A redelivery of mail
    // the run already took leaves nothing to wake for.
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

  function handleChildWrite(child: Child, request: ProxiedWriteRequest): void {
    child.writes += 1;
    if (!standbyController.holdWrite(child, request))
      proxy.submitWrite(child, request);
  }

  // Each handler runs before the pump reads the next frame and starts any
  // async work detached.
  function upstreamHandlers(child: Child): PumpedFrameHandlers {
    return {
      ...replyHandlers(child),
      "input.taken": (payload): undefined => {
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
      },
      "recycle.request": (payload) => {
        if (!acceptsRequestsFrom(child)) {
          // It would recycle the child that took over, or one already going.
          logger.warn`recycle.request from a child that is no longer active dropped: ${payload.data.reason}`;
          return;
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
        return "stop";
      },
      "substrate.write.request": (payload): undefined => {
        handleChildWrite(child, { kind: "prefix", data: payload.data });
      },
      "substrate.write-delta.request": (payload): undefined => {
        handleChildWrite(child, { kind: "delta", data: payload.data });
      },
      "outbound.message": (payload): undefined => {
        // The supervisor owns mail and does the signed send. Not awaited, so
        // the pump keeps draining; the handler sends `outbound.result`.
        void handleOutboundMessage(child, payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`outbound.message handler crashed: ${message}`;
        });
      },
      "mail.compose.request": (payload): undefined => {
        // Run code asked for a signed message to post to the hub itself. Not
        // awaited; the handler sends `mail.compose.response`.
        void handleMailCompose(child, payload.data).catch((cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`mail.compose.request handler crashed: ${message}`;
        });
      },
      "mailbox.mutate.request": (payload): undefined => {
        // The supervisor is the only mailbox writer. Not awaited, so the pump
        // keeps draining; the handler sends `mailbox.mutate.response`.
        ownDetachedWrite(
          handleMailboxMutation(child, payload.data).catch((cause) => {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`mailbox.mutate.request handler crashed: ${message}`;
          }),
        );
      },
      "mailbox.call.request": (payload): undefined => {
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
      },
      "terminal.event": (payload): undefined => {
        // This pump's own cohort's broadcaster, never `state`'s: old and new
        // cohorts share the stable runId, so a stale frame from a killed
        // child would settle the new cohort's wait and consume mail for a
        // run still in flight.
        const event = terminalEventFromPayload(payload.data);
        child.broadcaster.notify(payload.data.runId, event);
        terminalRunIds.add(payload.data.runId);
        consumeOwnedMessages(payload.data.runId);
        child.runs.delete(payload.data.runId);
        forgetTakenInput(payload.data.runId);
      },
      "park.release": (payload): undefined => {
        // The replacement speaks for these runs' waits now: it releases what
        // it retires. A late release would stop the resends for a wait that
        // is still open, since its write cannot land without the child that
        // sent it.
        if (cohortReplaced(child)) return;
        // Handled before the pump takes the next payload, so the write the
        // child sent after this release cannot commit first.
        releaseSuspensions({
          runId: payload.data.runId,
          ...(payload.data.correlationId !== undefined
            ? { correlationId: payload.data.correlationId }
            : {}),
        });
      },
      "park.notify": (payload): undefined => {
        // The replacement speaks for these runs' waits now: it registers what
        // is still parked. A late park would register a wait the replacement
        // has retired.
        if (cohortReplaced(child)) return;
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
      },
      "resumed.runs": (payload): undefined => {
        // Runs the child found after a reconnect or recycle, which this
        // supervisor did not fire.
        for (const runId of payload.data.runIds) trackRun(child, runId);
      },
    };
  }

  let cancellationSeq = 0;
  const cancellationCommits = new Set<Promise<CancelCommitInfo>>();
  // Drain deadlines' cancellations, which outlive the accumulator a standby
  // stop or a recycle drops.
  const drainCancellations = new Set<Promise<void>>();
  // A spawn's replay of `processing/` still running: mail it moves to the
  // inbox after a standby attempt stopped the child would reach no child.
  let processingReplayPending = false;
  // Unsettled mail from a failed dispatch blocks both standby and pause.
  // A pause can leave untaken mail in `processing/` for replay on wake.
  // Standby can do so only with `deferMail` while the dispatch waits for input.
  const mailLedger = createMailLedger();
  // A failed replay can leave mail in processing/ until the next respawn. A
  // standby stop would end those respawns, so standby is refused until then;
  // a pause is allowed since its wake is such a respawn.
  let replayLeftMail = false;
  // The boot replay, and whether it went through. It read history from
  // before any respawn, so a respawn waits for it.
  let bootReplay: Promise<boolean> | null = null;
  // A respawn's replay of `processing/`, which shutdown waits for.
  const respawnReplays = new Set<Promise<void>>();
  const {
    replyHandlers,
    settleChildAwaiters,
    queryParkedCorrelations,
    childRoundTrip,
  } = createChildRoundTrips({
    config,
    host: {
      acceptsRequestsFrom,
      releaseTakenInput: (input) => releaseTakenInput(input),
      noteStandbyProgress: () => noteStandbyProgress(),
    },
  });
  const proxy = createSubstrateProxy<Child>({
    bindings,
    telemetry: dispatchTelemetry,
    host: {
      acceptsRequestsFrom,
      onChildCrash,
      roundTrip: childRoundTrip,
      isDispatching: () => dispatch.isDispatching(),
      noteStandbyProgress: () => noteStandbyProgress(),
    },
  });
  const { detachedWrites, ownDetachedWrite, closeDetachedWrites } = proxy;
  const dispatch = createMailDispatcher({
    bindings,
    config,
    mailLedger,
    telemetry: dispatchTelemetry,
    mailbox: mailboxService,
    terminalRunIds,
    host: {
      standbyFrozen: () => standbyFrozen(),
      noteStandbyProgress: () => noteStandbyProgress(),
      stateChild: () => childOf(state),
      shuttingDown: () =>
        state.phase === "stopping" || state.phase === "stopped",
      writesClosed: proxy.writesClosed,
      ownDetachedWrite,
      startQueuedFolds: proxy.startQueuedFolds,
      pushRunGrants,
      askParkedAfterDecline,
      stopOnFailedDequeue,
    },
  });
  const {
    wakeDispatch,
    runDispatchLoop,
    keepOwnedMessages,
    consumeOwnedMessages,
    cancelOwnedConsumeRetries,
    nextInputRequest,
    releaseTakenInput,
    forgetTakenInput,
    showInputChannel,
  } = dispatch;
  const standbyController = createStandby({
    bindings,
    config,
    mailLedger,
    dispatch,
    proxy,
    host: {
      lifecycle: () => state,
      respawnInProgress: () => respawnInProgress,
      beginStandby(live) {
        state = { ...live, phase: "standby", restored: false };
        stopRecyclePolicy();
        // A drain deadline does not carry across standby, as it does not across
        // a recycle. One that already passed wakes the child for its cancel.
        stopDrainAccumulators("standby");
      },
      finishStandby(child) {
        child.cohortAbort.abort();
        settleChildAwaiters("standby", child);
        if (pendingChildExit?.child === child) pendingChildExit = null;
      },
      respawn: (prior, reason) =>
        runRespawn({
          origin: "wake",
          reason,
          prior,
          // There is no child to drain. It stopped for standby or never
          // started on this host after a restore.
          drain: async () => undefined,
        }),
      onWake(reason, requested) {
        // A planned stop does not forfeit the chance to reset crash backoff.
        if (respawnBackoffRaised()) armStableRunResetTimer();
        try {
          bindings.onWake?.({ reason, requested });
        } catch (cause) {
          logger.error`onWake sink threw: ${cause instanceof Error ? cause.message : String(cause)}`;
        }
      },
      readHistoryTip,
      inboxHoldsMail,
      queryParkedCorrelations,
      supervisorBusy: () =>
        deliveringSignals > 0 ||
        processingReplayPending ||
        cancellationCommits.size > 0,
      pendingCancellations: () => [
        ...cancellationCommits,
        ...drainCancellations,
      ],
      replayLeftMail: () => replayLeftMail,
    },
  });
  const {
    noteStandbyProgress,
    standbyFrozen,
    abandonWithoutWake,
    pendingWake,
    wakeFromStandby,
  } = standbyController;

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

  async function reEmitParkedCorrelations(): Promise<void> {
    // A child in standby, or one being stopped for it, cannot be asked;
    // re-send what it was parked on.
    if (state.phase === "standby") {
      const parked = standbyController.parkedWhileStopped();
      if (parked !== null) registerParkedCorrelations(parked);
      return;
    }
    // Unlike `deliverSignal`, skip rather than throw: the next spawn's
    // re-emit covers it.
    if (!hasLiveChild(state)) {
      logger.info`reEmitParkedCorrelations: child not addressable (phase=${state.phase}); skipping`;
      return;
    }
    // Registered from the pump as the answer lands, before it reads the
    // child's next payload: a `park.release` the child sent after its answer
    // then finds these registers to cancel. A failed query is re-driven by
    // the next re-establishment.
    await queryParkedCorrelations(state.child, registerParkedCorrelations);
  }

  function registerParkedCorrelations(outcome: ParkedCorrelations): void {
    for (const entry of outcome) {
      if (entry.parkKind === "input") {
        // A supervisor in standby has no cohort to route input to; the
        // respawned child's own re-emit registers the channel.
        if (state.phase === "standby") continue;
        const child = childOf(state);
        if (child === null) continue;
        showInputChannel(child, entry.runId, entry.correlationId);
      } else {
        registerSuspension({ ...entry, parkKind: "approval" });
      }
    }
  }

  function resolveParkNotifyWaiter(child: Child, runId: string): void {
    const resolve = child.parkNotifyWaiters.get(runId);
    if (resolve === undefined) return;
    child.parkNotifyWaiters.delete(runId);
    resolve();
  }

  const { sendOutboundMessage, composeMail } = createOutboundMail(bindings);

  function handleOutboundMessage(
    child: Child,
    data: Extract<ControlPayload, { type: "outbound.message" }>["data"],
  ): Promise<void> {
    if (!acceptsRequestsFrom(child)) {
      // The mail must not go out for a child that is gone or going.
      logger.warn`outbound.message from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return Promise.resolve();
    }
    return sendOutboundMessage(child.controlSender, data);
  }

  function handleMailCompose(
    child: Child,
    data: Extract<ControlPayload, { type: "mail.compose.request" }>["data"],
  ): Promise<void> {
    if (!acceptsRequestsFrom(child)) {
      logger.warn`mail.compose.request from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return Promise.resolve();
    }
    return composeMail(child, data);
  }

  function handleMailboxMutation(
    child: Child,
    data: Extract<ControlPayload, { type: "mailbox.mutate.request" }>["data"],
  ): Promise<void> {
    if (!acceptsRequestsFrom(child)) {
      // The mutation must not land for a child that is gone or going.
      logger.warn`mailbox.mutate.request from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return Promise.resolve();
    }
    return mutateMailbox(child.controlSender, data, () =>
      acceptsRequestsFrom(child),
    );
  }

  function handleMailboxCall(
    child: Child,
    data: MailboxCallRequest,
  ): Promise<void> {
    if (!acceptsRequestsFrom(child)) {
      logger.warn`mailbox.call.request from a child that is no longer active; requestId=${data.requestId} dropped (child awaiter will fail on pipe close)`;
      return Promise.resolve();
    }
    return callMailbox(child.controlSender, data, () =>
      acceptsRequestsFrom(child),
    );
  }

  function activeControlSender(): ControlChannelSender | null {
    return activeChild(state)?.controlSender ?? null;
  }

  // The child that takes authority updates now: a recycling child's pipe is
  // closing, and the next one is seeded from the mirror.
  function liveControlSender(): ControlChannelSender | null {
    return hasLiveChild(state) ? state.child.controlSender : null;
  }

  // A child stops speaking for its runs once another takes over or its cohort
  // is aborted for a stop: the runs resume on the next child, which redoes
  // whatever a late request would have done.
  function acceptsRequestsFrom(child: Child): boolean {
    return !child.cohortAbort.signal.aborted && activeChild(state) === child;
  }

  // Whether another child has taken over from `child`. A cohort that was only
  // shut down has no successor.
  function cohortReplaced(child: Child): boolean {
    const live = activeChild(state);
    return live !== null && live !== child;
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
    state = { phase: "idle", launch: pending };
    const settlePending = () => {
      if (state.phase === "idle") state = { phase: "idle", launch: null };
      pending.done.resolve(undefined);
    };
    let launched: LaunchedChild;
    try {
      launched = await launchChild({
        bindings,
        spawn: (spawnArgs) => {
          if (pending.cancelled) {
            throw new Error(
              "workflow-host supervisor: shut down before the spawn started its child",
            );
          }
          return bindings.subprocessSpawner(spawnArgs);
        },
        definitionHash: opts.definitionHash,
        onInferenceEvent: opts.onInferenceEvent,
        onCrash: onChildCrash,
        setTimer: readySetTimer,
        clearTimer: readyClearTimer,
      });
    } catch (cause) {
      settlePending();
      throw cause;
    }
    const { wiring, controlIncoming, definitionPromise } = launched;
    const { handle, channelId } = wiring;
    const readyPromise = definitionPromise.then(() =>
      waitForReady(controlIncoming),
    );
    // A teardown before the ready handshake kills the child, which rejects
    // this promise; keep that rejection from going unhandled.
    void readyPromise.catch(() => {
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
    let definition: WorkflowProjectionDefinition;
    let authority: ReadAuthority;
    try {
      try {
        // Bounded: a child that neither reports nor exits must not park the
        // spawn, or a shutdown waiting on it.
        const definitionOutcome = definitionPromise.then(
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
        definition = definitionRace.report.projection;
        stepIds = await bindings.layoutSteps(definition);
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

    const child = createChild(wiring);
    const deployment = {
      definition,
      definitionHash: opts.definitionHash,
      onInferenceEvent: opts.onInferenceEvent,
    };
    state = {
      phase: "starting",
      child,
      deployment,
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
      wiring.controlSender,
      authority.snapshot,
    );
    void authoritySent.catch(() => {
      /* handled by the ready-handshake fold when the handshake runs */
    });
    if (authorityRevision() !== authority.revision) {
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
      const readyOutcome = Promise.all([readyPromise, authoritySent]).then(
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
        await killChildHandle(handle, DEFAULT_KILL_TIMEOUT_MS, {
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
        deployment,
        mailUnsubscribe,
        dispatchLoop,
        replayDone,
        sweepDone,
      };
      armChildForRunning(child);
      // Mail may have landed before the loop first waits.
      wakeDispatch();

      const spawnedAt = recyclePolicyNow();
      void pumpUpstreamControl(controlIncoming, upstreamHandlers(child)).catch(
        (cause) => {
          const message =
            cause instanceof Error ? cause.message : String(cause);
          logger.error`upstream control pump failed: ${message}`;
        },
      );

      // A resumed parked run re-parks without a `park.notify`, and the hub may
      // have missed the original one while down. After the pump starts, which
      // routes the answer.
      void reEmitParkedCorrelations().catch((cause) => {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`re-emit of parked correlations on re-establishment failed: ${message}`;
      });

      armRecyclePolicy(spawnedAt);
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
    state = { phase: "idle", launch: pending };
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
      }
    } finally {
      if (state.phase === "idle") state = { phase: "idle", launch: null };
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
    const { replayed, sweepDone } = recoverAtBoot({ childRunning: false });
    state = {
      phase: "standby",
      restored: true,
      deployment: {
        definition: standby.definition,
        definitionHash: opts.definitionHash,
        onInferenceEvent: opts.onInferenceEvent,
      },
      mailUnsubscribe: null,
      replayDone: replayed.then(() => undefined),
      sweepDone,
    };
    standbyController.restoreRecorded(standby);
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
    // A failed replay can leave mail behind even if the inbox looks empty.
    void replayed
      .then(async (ok) => {
        // A shutdown during the replay leaves nothing to wake.
        if (state.phase !== "standby") return;
        if (!ok) {
          await wakeFromStandby(
            "its restart, which could not recover its mail",
          );
          return;
        }
        if (standby.deferMail || standby.paused) return;
        const mailWaiting = await inboxHoldsMail().catch((cause: unknown) => {
          if (state.phase !== "standby") return false;
          logger.error`reading the inbox of a deployment restored in standby failed; requesting a wake in case mail waits there: ${cause instanceof Error ? cause.message : String(cause)}`;
          return true;
        });
        if (mailWaiting) await wakeFromStandby("mail");
      })
      .catch((cause: unknown) => {
        logger.error`waking a deployment restored in standby for its mail failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    return { inStandby: true };
  }

  async function readHistoryRoot(commit: string) {
    const reads = await bindings.repoStore.openCommittedReadsAtCommit(
      supervisorPrincipal,
      bindings.workflowRunRepoId,
      commit,
    );
    return reads === null ? null : reads.listDir("");
  }

  // A child that ran again or a cancellation can make the recorded parks stale.
  async function whyRestoreStartsChild(
    opts: SpawnOpts,
    standby: RecordedStandby,
  ): Promise<string | null> {
    try {
      const tip = await readHistoryTip();
      if (!(await standbyHistoryMatches(standby, tip, readHistoryRoot))) {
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
    recyclePolicy = createRecyclePolicy({
      bounds: bindings.recyclePolicy,
      now: recyclePolicyNow,
      spawnedAt,
      ...(bindings.readRssBytes !== undefined
        ? { readRssBytes: bindings.readRssBytes }
        : {}),
      ...(bindings.readGrantsAgeMs !== undefined
        ? { readGrantsAgeMs: bindings.readGrantsAgeMs }
        : {}),
      setTimer: recyclePolicySetTimer,
      clearTimer: recyclePolicyClearTimer,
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
      const delivery = credentialDelivery();
      if (delivery !== null) {
        await sender.send({
          type: "credentials-updated",
          data: { delivery },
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
      const settled = abandonWithoutWake("the drain deadline passed");
      if (settled !== null) await settled;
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
    const settled = abandonWithoutWake("a cancellation was requested");
    if (settled !== null) await settled;
    // A wake in progress has no child to ask yet; the woken one is.
    const waking = pendingWake();
    if (waking !== null) await waking;
    if (
      state.phase === "stopping" ||
      state.phase === "stopped" ||
      state.phase === "crash-looping"
    ) {
      throw new Error("Cannot cancel a stopped workflow supervisor");
    }
    if (state.phase === "standby") {
      // A child in standby cannot settle the run; the respawned one applies the
      // committed cancellation when it resumes.
      const committed = await commitCancellation(opts);
      void wakeFromStandby(CANCELLATION_WAKE).catch((cause: unknown) => {
        logger.error`waking a child in standby for a cancellation failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
      return committed;
    }
    const child = activeChild(state);
    if (child === null) return commitCancellation(opts);
    const sender = child.controlSender;

    const requestId = `cancel-${String((cancellationSeq += 1))}`;
    const prepared = child.pendingCancellations.open(requestId);
    try {
      await sender.send({
        type: "cancel.prepare",
        data: { requestId, runId: opts.runId, reason: opts.reason },
      });
      const error = await prepared.promise;
      if (error !== undefined) throw new Error(error);
      child.cohortAbort.signal.throwIfAborted();
      if (activeChild(state) !== child)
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
      child.pendingCancellations.drop(requestId);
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
    if (state.phase === "idle" && state.launch !== null) {
      state.launch.cancelled = true;
      state.launch.cancel.resolve(undefined);
      return state.launch.done.promise;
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
    state = { phase: "stopping", lastChild: lastRunningChild(prior) };
    // The child's cohort, if any, and what the deployment holds either way: a
    // restored standby holds the mail subscription and boot recovery alone.
    const cohort = holdsChild(prior) ? prior : null;
    const held = cohort ?? (prior.phase === "standby" ? prior : null);
    // A stop or pause may already be writing its record. Start teardown
    // now, but wait for those writes before shutdown resolves.
    const { abandonedAttempt, pausing } = standbyController.shutdown();
    cancelOwnedConsumeRetries();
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
        await abandonedAttempt;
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
      closeDetachedWrites();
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
      state = {
        phase: opts.terminalPhase ?? "stopped",
        lastChild: lastRunningChild(state),
      };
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
      !hasLiveChild(state) &&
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
    if (activeChild(state) !== child) return;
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
    // Checked here, not in `runRespawn`, because a double recycle must throw.
    // `runRespawn` sets the latch with no await after this check.
    return runRespawn({
      origin: opts.origin ?? "operator",
      reason: opts.reason,
      prior: state,
      drain: async (deadlineMs) => {
        await drainImpl({ deadlineMs }, { fromRecycle: true });
      },
    });
  }

  function inboxHoldsMail(): Promise<boolean> {
    return inboxPrimitives.hasInboxEntries(
      bindings.repoStore,
      inboxWritePrincipal,
      bindings.workflowRunRepoId,
      bindings.deploymentMailAddress,
    );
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
    drain: (deadlineMs: number) => Promise<void>;
  }): Promise<RecycleAttempt> {
    // Before any await, so the caller's check and this set cannot be split.
    respawnInProgress = true;
    const { origin, reason, prior, drain } = args;
    const { deployment } = prior;
    const cohort = holdsChild(prior) ? prior : null;
    // The prior cohort is aborted between drain and kill
    // (`abortPriorCohort`): earlier would starve drain accumulators of
    // terminal events, later would race the dispatch loop against a sender
    // about to disappear.
    const priorDispatchLoop = cohort === null ? null : cohort.dispatchLoop;
    if (cohort !== null) {
      state = {
        phase: "recycling",
        child: cohort.child,
        deployment,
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
          bindings,
          spawn: (spawnArgs) => {
            if (!respawning()) {
              throw new Error(
                `Cannot spawn a replacement in supervisor phase ${state.phase}`,
              );
            }
            const handle = bindings.subprocessSpawner(spawnArgs);
            uninstalledChildren.add(handle);
            const forgetExitedChild = () => uninstalledChildren.delete(handle);
            void handle.exited.then(forgetExitedChild, forgetExitedChild);
            return handle;
          },
          definitionHash: deployment.definitionHash,
          onInferenceEvent: deployment.onInferenceEvent,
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
              deployment,
              mailUnsubscribe: prior.mailUnsubscribe,
              dispatchLoop: newDispatchLoop,
              replayDone: null,
              sweepDone: prior.sweepDone,
            };
            uninstalledChildren.delete(wiring.handle);
            armChildForRunning(newChild);
            armRecyclePolicy(recyclePolicyNow());
            void pumpUpstreamControl(
              controlIncoming,
              upstreamHandlers(newChild),
            ).catch((cause) => {
              const message =
                cause instanceof Error ? cause.message : String(cause);
              logger.error`upstream control pump (post-recycle) failed: ${message}`;
            });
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
            if (authorityRevision() !== sentRevision) {
              void resendAuthority().catch((cause: unknown) => {
                const message =
                  cause instanceof Error ? cause.message : String(cause);
                logger.error`authority.set resend to the recycled child failed: ${message}`;
              });
            }
          },
          onCrash: onChildCrash,
          readyTimeoutMs,
          setTimer: recyclePolicySetTimer,
          clearTimer: recyclePolicyClearTimer,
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
    const frozen = standbyFrozen();
    if (frozen !== null) {
      bindings.onStandbyWait?.("input");
      await frozen;
    }
    // A child in standby, or one a wake is starting, takes the signal once it
    // runs.
    if (state.phase === "standby" || pendingWake() !== null) {
      await wakeFromStandby("signal");
    }
    if (standbyController.controls.isPaused()) {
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
    if (!hasLiveChild(state)) {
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

  /**
   * Unlike `pushRunGrants` this never fails the run: the durable file already
   * holds the change and governs the next barrier or respawn.
   */
  async function deliverGrants(runId: string): Promise<"pushed" | "skipped"> {
    bumpAuthorityRevision();
    if (!hasLiveChild(state)) {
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
    credentialDelivery,
    ...standbyController.controls,
  };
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
