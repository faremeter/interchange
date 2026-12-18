import { getLogger } from "@intx/log";
import { decodeMail } from "@intx/mime";

import {
  claimCheckIdentity,
  readCommittedWorkflowRunLifecycle,
  NotInProcessingError,
  type ClaimCheckEnvelope,
  type WorkflowRunSupervisorPrincipal,
} from "@intx/hub-sessions/substrate";
import { base64Decode } from "@intx/types/base64";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";
import { signalName } from "@intx/types/signals";
import type { Mail } from "@intx/types/mail-transport";
import type { ConsumedMailIdentity } from "@intx/workflow";

import type { ControlChannelSender } from "../ipc/control-sender";
import { commitMail, InvalidMailError } from "../adapters/mail-part-store";

import type { createDispatchTelemetry } from "./dispatch-telemetry";
import type { createMailLedger, LedgerMail } from "./mail-ledger";
import type { createMailboxService } from "./mailbox-service";
import { raceAbort } from "./race-abort";
import {
  DEQUEUE_FAILURE_LIMIT_MS,
  DISPATCH_ATTEMPTS,
  failureBackoffMs,
  OWNED_CONSUME_ATTEMPTS,
  ownedConsumeBackoffMs,
  pause,
  redispatchBackoffMs,
} from "./retry-policy";
import {
  type Backstop,
  DispatchWaitTimeoutError,
  openRunWatch,
  withRunWatch,
  type RunWatchChild,
  type RunWatchOutcome,
} from "./run-watch";
import type { resolveSupervisorConfig } from "./supervisor-config";
import type { TerminalBroadcaster } from "./terminal-broadcaster";
import type { WorkflowSupervisorBindings } from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/** The child declined mail a dispatch handed it for a run that is still live. */
class MailDeclinedError extends Error {
  override name = "MailDeclinedError";
}

/** A dispatch could not take mail out of the inbox. */
class DequeueFailedError extends Error {
  override name = "DequeueFailedError";
}

// A run's input a mail was delivered on.
export type RunInput = { runId: string; correlationId: string };

/** What the dispatch reads and writes of the child it hands mail to. */
export type DispatchChild = RunWatchChild & {
  readonly cohortAbort: AbortController;
  readonly broadcaster: TerminalBroadcaster;
  readonly controlSender: ControlChannelSender;
  readonly runs: Map<string, ChildRun>;
  readonly inputCommits: Map<string, RunInput | null>;
};

/**
 * What the dispatch needs of the supervisor around it. Every read is
 * synchronous, so a check and the step it guards stay in one turn.
 */
export interface DispatchHost {
  /** The current standby attempt's final-check hold, if it is frozen. */
  readonly standbyFrozen: () => Promise<void> | null;
  readonly noteStandbyProgress: () => void;
  /** The child the supervisor's state holds, in any phase that has one. */
  readonly stateChild: () => DispatchChild | null;
  /** Shutdown has begun or finished. */
  readonly shuttingDown: () => boolean;
  /** Shutdown waited for the last detached write; no new one may start. */
  readonly writesClosed: () => boolean;
  readonly ownDetachedWrite: (write: Promise<unknown>) => void;
  readonly startQueuedFolds: () => void;
  /** The run's grants barrier; `true` if it failed. */
  readonly pushRunGrants: (
    sender: ControlChannelSender,
    runId: string,
    broadcaster: TerminalBroadcaster,
  ) => Promise<boolean>;
  readonly askParkedAfterDecline: (mail: LedgerMail) => void;
  readonly stopOnFailedDequeue: (atMs: number, reason: string) => void;
}

/**
 * The inbox dispatch: the loop each child runs, the settling of mail a failed
 * dispatch left, and the consume of mail a run took.
 */
export function createMailDispatcher(deps: {
  bindings: WorkflowSupervisorBindings;
  config: Pick<
    ReturnType<typeof resolveSupervisorConfig>,
    | "drainNow"
    | "inboxPrimitives"
    | "supervisorPrincipal"
    | "inboxWritePrincipal"
    | "consumedRetentionMs"
    | "readySetTimer"
    | "readyClearTimer"
    | "dispatchRetryBackoffMs"
    | "dispatchWaitBackstopMs"
  >;
  mailLedger: ReturnType<typeof createMailLedger>;
  telemetry: ReturnType<typeof createDispatchTelemetry>;
  mailbox: Pick<
    ReturnType<typeof createMailboxService>,
    "markMailboxProcessed"
  >;
  /** Runs observed terminal in this process; the control pump adds to it. */
  terminalRunIds: ReadonlySet<string>;
  host: DispatchHost;
}) {
  const { bindings, mailLedger, terminalRunIds } = deps;
  const {
    drainNow,
    inboxPrimitives,
    supervisorPrincipal,
    inboxWritePrincipal,
    consumedRetentionMs,
    readySetTimer,
    readyClearTimer,
    dispatchRetryBackoffMs,
    dispatchWaitBackstopMs,
  } = deps.config;
  const dispatchBackstop: Backstop = {
    ms: dispatchWaitBackstopMs,
    setTimer: readySetTimer,
    clearTimer: readyClearTimer,
  };
  const {
    setDispatchMessage,
    emitDispatchTiming,
    markDequeueStart,
    legMarkStart,
    legMarkEnd,
    maybeRepack,
    dispatchTimingEnabled,
  } = deps.telemetry;
  const { markMailboxProcessed } = deps.mailbox;
  const {
    standbyFrozen,
    noteStandbyProgress,
    stateChild,
    shuttingDown,
    writesClosed,
    ownDetachedWrite,
    startQueuedFolds,
    pushRunGrants,
    askParkedAfterDecline,
    stopOnFailedDequeue,
  } = deps.host;
  const retryTimers = {
    setTimer: readySetTimer,
    clearTimer: readyClearTimer,
  };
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
  // The cohort whose dispatch loop is delivering mail.
  let dispatching: DispatchChild | null = null;
  // The cohort whose dispatch is waiting on its run or on a standby attempt,
  // neither of which a standby attempt has to wait out.
  let dispatchWaiting: DispatchChild | null = null;
  // Retries of a failed consume, which a run that has ended would not
  // trigger again.
  const ownedConsumeRetries = new Set<unknown>();
  // The input of each run that mail was last delivered to. History the child
  // read before it committed that input still shows the run waiting on it, so
  // a re-registration must not register it again.
  const takenInputs = new Map<string, string>();
  let inputSeq = 0;
  let settleWriteFailures = 0;
  // Mail waiting for a live run to show its input channel, by run. A
  // re-registration can show it: a run parked before its child started sends no
  // park notice.
  const inputChannelWaiters = new Map<string, () => void>();

  // No message is in dispatch, or the dispatch waits on its run.
  function dispatchIdle(): boolean {
    return dispatching === null || dispatchWaiting === dispatching;
  }

  // Standby can defer mail here because the run has no open input yet.
  function waitingForInput(child: DispatchChild): boolean {
    return dispatching === child && inputChannelWaiters.size > 0;
  }

  /** Forward one dequeued entry to the child as `trigger.fire` and track the run. */
  async function forwardDispatchedEntry(
    child: DispatchChild,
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
   * Return a rejection for malformed mail because replay would fail again.
   * A substrate write failure throws so the mail stays reclaimable.
   */
  async function prepareMail(
    envelope: ClaimCheckEnvelope,
    runId: string,
  ): Promise<
    { ok: true; mail: Mail } | { ok: false; rejection: MailRejection }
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
   * Dequeue the oldest inbox entry, deliver it as a signal or a trigger, and
   * `markConsumed` once the child has taken it up -- for a trigger, once the
   * run ends or parks, since the child reads the claim-check entry until
   * then. Returns `false` when the inbox was empty.
   */
  async function dispatchOne(child: DispatchChild): Promise<boolean> {
    if (child.cohortAbort.signal.aborted) return false;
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
    const { envelope } = dequeued;
    const { messageId } = envelope;
    const mail = {
      messageId,
      identity: claimCheckIdentity(envelope),
      runId: deriveWorkflowRunId(bindings.deploymentMailAddress),
    };
    mailLedger.dequeued(mail, child);
    setDispatchMessage(messageId);
    emitDispatchTiming(messageId, "dispatch-start", beforeDequeueMs);
    // The dequeue leg starts at the pre-dequeue sample, emitted only now
    // because the messageId is known only after the dequeue.
    markDequeueStart(messageId, beforeDequeueMs);
    legMarkEnd(messageId, "dequeue");
    const dispatch = { child, mail, envelope };
    return await applyVerdict(dispatch, await decideDispatch(dispatch));
  }

  // Where every dispatch that took mail and did not fail ends.
  async function applyVerdict(
    { child, mail }: Dispatch,
    verdict: DispatchVerdict,
  ): Promise<boolean> {
    const { messageId, runId } = mail;
    if (verdict.kind !== "consume") {
      setDispatchMessage(null);
      return false;
    }
    const { rejection } = verdict;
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
          identity: mail.identity,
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
        setDispatchMessage(null);
        return true;
      }
      // Mail the run never took goes back to the inbox or is rejected again.
      throw new Error(`failed to markConsumed for run ${runId}`, { cause });
    }
    legMarkEnd(messageId, "markconsumed");
    mailLedger.dispatchConsumed(child);
    maybeRepack(runId);
    setDispatchMessage(null);
    return true;
  }

  // A parked run gets the mail as a signal, a missing run is started with it,
  // and a run still working is waited on until it parks or ends. A failure
  // throws, so the dispatch loop settles the mail.
  async function decideDispatch(dispatch: Dispatch): Promise<DispatchVerdict> {
    const { child, mail } = dispatch;
    const { runId } = mail;
    // The child's in-memory runs are not the lifecycle authority: they are
    // empty for a new run, after a terminal frame, and while a restarted child
    // rediscovers a live run. Read the committed log, as boot recovery and the
    // child do; a failed write can leave a run's start in the checkout alone.
    if (!child.runs.has(runId)) {
      const lifecycle = terminalRunIds.has(runId)
        ? "terminal"
        : await readRunLifecycle(runId);
      if (lifecycle === "terminal")
        return consumeUnlessStopped(child, terminalRunRejection(mail));
      if (lifecycle === "live") trackRun(child, runId);
    }
    // Subscribe to the terminal broadcaster BEFORE the grants barrier so
    // a synthetic `RunFailed` from a barrier failure can be captured. The
    // barrier never throws, so the watch needs no scope.
    const barrierWatch = openRunWatch(child, runId);
    // Same channel as the trigger, so the child has the grants first.
    if (await pushRunGrants(child.controlSender, runId, child.broadcaster)) {
      // Wait for the synthetic RunFailed before consuming the message.
      await barrierWatch.untilEnded(child.cohortAbort.signal);
      // Clean up for synthetic barrier failure (real terminal events are
      // cleaned up by pumpUpstreamControl, but synthetic ones are not).
      child.runs.delete(runId);
      takenInputs.delete(runId);
      return consumeUnlessStopped(child, {
        code: "workflow_dispatch_failed",
        message:
          "The supervisor could not prepare or deliver the run's grants or credentials",
      });
    }
    await barrierWatch.release();
    while (!child.cohortAbort.signal.aborted) {
      if (terminalRunIds.has(runId))
        return consumeUnlessStopped(child, terminalRunRejection(mail));
      // Captured before this iteration's awaits so the wait accepts a newer
      // park that lands during them; re-captured each iteration so a
      // "parked" result is not counted twice.
      const sinceGen = child.parkGenerations.get(runId) ?? 0;
      const inputCorrelationId =
        child.runs.get(runId)?.inputCorrelationId ?? null;
      if (inputCorrelationId !== null)
        return await deliverAsSignal(dispatch, inputCorrelationId, sinceGen);
      if (!child.runs.has(runId)) return await startRun(dispatch, sinceGen);
      const verdict = await waitForInputChannel(dispatch, sinceGen);
      if (verdict !== null) return verdict;
    }
    return STOPPED;
  }

  async function deliverAsSignal(
    { child, mail, envelope }: Dispatch,
    inputCorrelationId: string,
    sinceGen: number,
  ): Promise<DispatchVerdict> {
    const { messageId, runId } = mail;
    const prepared = await prepareMail(envelope, runId);
    if (!prepared.ok) {
      // Consume rather than throw, or replay would redeliver the poison
      // mail forever. The run stays parked for the next valid mail.
      logger.error`signal.deliver for run ${runId}: rejecting malformed inbound mail ${messageId}: ${prepared.rejection.message}`;
      return consumeUnlessStopped(child, prepared.rejection);
    }
    if (!(await deliveryAllowed(child))) return STOPPED;
    // Mail can be owed a way back while this dispatch waited on the
    // run, as when the child declines mail after its dispatch gave up
    // on the answer. This mail then goes back behind it.
    if (mailLedger.hasOwed()) {
      logger.info`mail ${messageId} goes back behind mail a failed dispatch left`;
      mailLedger.gaveWay(child);
      return GAVE_WAY;
    }
    // Minted before the send, so a terminal right after the signal is
    // not missed.
    return await withRunWatch(child, runId, async (watch) => {
      const input = {
        runId,
        correlationId: inputCorrelationId,
      };
      const requestId = nextInputRequest(child, input);
      const answer = Promise.withResolvers<boolean>();
      mailLedger.sent(child, requestId, answer.resolve);
      takenInputs.set(runId, input.correlationId);
      await child.controlSender
        .send({
          type: "signal.deliver",
          data: {
            runId,
            signalName: signalName(inputCorrelationId),
            signalId: mail.identity,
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
      markMailboxProcessed(mail.identity);
      // Durable consume: hold markConsumed until the child committed
      // the signal and the run parks or ends. Another step's park or a
      // run end can also end the wait, so only the child's answer says
      // who holds the mail; a declined signal fails the dispatch, or is
      // rejected if the run ended. A crash before the commit leaves the
      // entry in processing/ for replay; after it the run owns the
      // mail, which is also why a standby attempt does not wait this out.
      const declined = new AbortController();
      void answer.promise.then((committed) => {
        if (!committed) declined.abort();
      });
      const outcome = await whileDispatchWaits(
        child,
        watch.untilParkedOrEnded(
          AbortSignal.any([child.cohortAbort.signal, declined.signal]),
          sinceGen,
          dispatchBackstop,
        ),
      );
      const committed = await waitForSignalAnswer(child, answer.promise, runId);
      if (committed !== false) return consumeUnlessStopped(child);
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
      return consumeUnlessStopped(child, terminalRunRejection(mail));
    });
  }

  async function startRun(
    { child, mail, envelope }: Dispatch,
    sinceGen: number,
  ): Promise<DispatchVerdict> {
    const { runId } = mail;
    // A malformed first trigger starts no run: the rejection is
    // recorded on the consumed entry, since replay would fail the same
    // way.
    const prepared = await prepareMail(envelope, runId);
    if (!prepared.ok) {
      logger.error`trigger.fire for run ${runId}: rejecting malformed inbound mail ${envelope.messageId}: ${prepared.rejection.message}`;
      return consumeUnlessStopped(child, prepared.rejection);
    }
    if (!(await deliveryAllowed(child))) return STOPPED;
    // Subscribe before the trigger fires: the broadcaster drops a
    // notify with no listener, so a terminal during the forward would
    // be lost and the wait would hang to the backstop.
    return await withRunWatch(child, runId, async (watch) => {
      await forwardDispatchedEntry(
        child,
        envelope.deliveryKey !== undefined
          ? { deliveryKey: envelope.deliveryKey }
          : { messageId: envelope.messageId },
        envelope.receivedAt,
        runId,
        prepared.mail,
      );
      markMailboxProcessed(mail.identity);

      // Durable consume: hold markConsumed until RunStarted is committed
      // and the run parks or ends, so a crash before RunStarted leaves
      // the entry in processing/ for replay. As on the signal path, a
      // standby attempt does not wait this out.
      await whileDispatchWaits(
        child,
        watch.untilParkedOrEnded(
          child.cohortAbort.signal,
          sinceGen,
          dispatchBackstop,
        ),
      );
      return consumeUnlessStopped(child);
    });
  }

  // Null once the run parked or showed its input channel, so the dispatch
  // looks at it again.
  function waitForInputChannel(
    { child, mail }: Dispatch,
    sinceGen: number,
  ): Promise<DispatchVerdict | null> {
    const { runId } = mail;
    const { cohortAbort } = child;
    // A re-registration can show the input channel instead of a park notice.
    const channelShown = new AbortController();
    return withRunWatch(child, runId, async (watch) => {
      inputChannelWaiters.set(runId, () => channelShown.abort());
      bindings.onDispatchWait?.(runId);
      let outcome: RunWatchOutcome;
      try {
        outcome = await whileDispatchWaits(
          child,
          watch.untilParkedOrEnded(
            AbortSignal.any([cohortAbort.signal, channelShown.signal]),
            sinceGen,
            dispatchBackstop,
          ),
        );
      } finally {
        inputChannelWaiters.delete(runId);
      }
      if (outcome === "aborted") {
        // A channel shown first re-evaluates the run, now with its input.
        if (channelShown.signal.aborted && !cohortAbort.signal.aborted)
          return null;
        return consumeUnlessStopped(child);
      }
      if (outcome === "terminal") {
        // The run ended before showing its next input, so the mail was
        // never delivered and must not fall through to trigger.fire.
        return consumeUnlessStopped(child, terminalRunRejection(mail));
      }
      // The run parked, so the loop delivers on the channel it shows now.
      return null;
    });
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
    child: DispatchChild,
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
    child: DispatchChild,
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
      const frozen = standbyFrozen();
      if (frozen !== null) {
        // A standby attempt's final check takes no new mail: the child takes it
        // once the check fails, or is respawned for it once stopped.
        bindings.onStandbyWait?.("input");
        await raceAbort(cohortAbort.signal, frozen);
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
        await pause(
          retryTimers,
          failureBackoffMs(dispatchRetryBackoffMs, loopFailures),
          cohortAbort.signal,
          dispatchWake.promise,
        );
        continue;
      }
      bindings.onDispatchIdle?.();
      await raceAbort(cohortAbort.signal, wake);
    }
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
          waitMs = redispatchBackoffMs(dispatchRetryBackoffMs, failures);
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
      waitMs = failureBackoffMs(dispatchRetryBackoffMs, settleWriteFailures);
      logger.error`could not ${spent ? "reject" : "put back"} mail ${mail.messageId} after its dispatch failed; trying again in ${String(waitMs)}ms: ${cause instanceof Error ? cause.message : String(cause)}`;
    } finally {
      noteStandbyProgress();
    }
    if (waitMs === 0) return;
    await pause(retryTimers, waitMs, cohortAbort.signal);
  }

  function nextInputRequest(
    child: DispatchChild,
    input: RunInput | null,
  ): string {
    const requestId = `input-${String((inputSeq += 1))}`;
    child.inputCommits.set(requestId, input);
    return requestId;
  }

  function releaseTakenInput(input: RunInput): void {
    if (takenInputs.get(input.runId) === input.correlationId)
      takenInputs.delete(input.runId);
  }

  // Mail here is ready to send, so an explicit standby waits for the child to
  // take it, a conditional one is refused, and delivery resumes after the final
  // check. A pause keeps the mail for replay on wake.
  async function deliveryAllowed(child: DispatchChild) {
    const { signal } = child.cohortAbort;
    for (;;) {
      const frozen = standbyFrozen();
      if (frozen === null) return !signal.aborted;
      bindings.onStandbyWait?.("input");
      await whileDispatchWaits(child, raceAbort(signal, frozen));
      if (signal.aborted) return false;
    }
  }

  async function whileDispatchWaits<T>(
    child: DispatchChild,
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
    if (writesClosed()) return;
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
          if (shuttingDown()) return;
          const message =
            cause instanceof Error ? cause.message : String(cause);
          if (attempt >= OWNED_CONSUME_ATTEMPTS) {
            logger.error`gave up consuming ${identity}, which the resumed run ${runId} took, after ${String(attempt)} attempts; it stays in processing/ until the next respawn: ${message}`;
            return;
          }
          logger.warn`consuming ${identity}, which the resumed run ${runId} took, failed; retrying: ${message}`;
          const retry = readySetTimer(() => {
            ownedConsumeRetries.delete(retry);
            consumeOwnedMessage(runId, identity, attempt + 1);
          }, ownedConsumeBackoffMs(attempt));
          ownedConsumeRetries.add(retry);
        }),
    );
  }
  // A dispatch holds a message now, waiting on its run or not.
  function isDispatching(): boolean {
    return dispatching !== null;
  }

  function cancelOwnedConsumeRetries(): void {
    for (const retry of ownedConsumeRetries) readyClearTimer(retry);
    ownedConsumeRetries.clear();
  }

  function forgetTakenInput(runId: string): void {
    takenInputs.delete(runId);
  }

  // A re-registration reports `runId` waiting on `correlationId`. Ignored if
  // mail was already delivered on it; otherwise a dispatch waiting for the
  // run's input channel delivers on it.
  function showInputChannel(
    child: DispatchChild,
    runId: string,
    correlationId: string,
  ): void {
    if (takenInputs.get(runId) === correlationId) return;
    trackRun(child, runId).inputCorrelationId = correlationId;
    inputChannelWaiters.get(runId)?.();
  }

  return {
    wakeDispatch,
    runDispatchLoop,
    dispatchIdle,
    waitingForInput,
    isDispatching,
    keepOwnedMessages,
    consumeOwnedMessages,
    cancelOwnedConsumeRetries,
    nextInputRequest,
    releaseTakenInput,
    forgetTakenInput,
    showInputChannel,
  };
}

export type ChildRun = {
  /**
   * The correlation of the input channel the run is parked on, from the
   * child's `park.notify`, so later mail fires `signal.deliver` without
   * re-reading the substrate. Null until it parks, and again once a delivery
   * consumes the channel.
   */
  inputCorrelationId: string | null;
};

type MailRejection = { code: string; message: string };

/** A mail a dispatch took out of the inbox, and the child it goes to. */
type Dispatch = {
  readonly child: DispatchChild;
  readonly mail: LedgerMail;
  readonly envelope: ClaimCheckEnvelope;
};

/** What a dispatch that did not fail does with the mail it took. */
type DispatchVerdict =
  /** Mark it consumed, recording `rejection` on the entry if set. */
  | { readonly kind: "consume"; readonly rejection?: MailRejection }
  /** Earlier owed mail goes first; the ledger owes this one back. */
  | { readonly kind: "gave-way" }
  /** The cohort stopped, so the respawn's replay takes the mail. */
  | { readonly kind: "stopped" };

const CONSUME: DispatchVerdict = { kind: "consume" };
const GAVE_WAY: DispatchVerdict = { kind: "gave-way" };
const STOPPED: DispatchVerdict = { kind: "stopped" };

// Read right after the dispatch's last wait: a cohort that stopped during it
// leaves the mail in processing/ for the respawn's replay.
function consumeUnlessStopped(
  child: DispatchChild,
  rejection?: MailRejection,
): DispatchVerdict {
  if (child.cohortAbort.signal.aborted) return STOPPED;
  return rejection === undefined ? CONSUME : { kind: "consume", rejection };
}

function terminalRunRejection(mail: LedgerMail): MailRejection {
  logger.warn`rejecting inbound mail ${mail.messageId}: workflow run ${mail.runId} is terminal`;
  return {
    code: "workflow_run_terminal",
    message: `Workflow run ${mail.runId} is terminal and cannot be fired again`,
  };
}

export function trackRun(
  child: Pick<DispatchChild, "runs">,
  runId: string,
): ChildRun {
  let run = child.runs.get(runId);
  if (run === undefined) {
    run = { inputCorrelationId: null };
    child.runs.set(runId, run);
  }
  return run;
}

function forgetInputChannel(
  child: Pick<DispatchChild, "runs">,
  runId: string,
): void {
  const run = child.runs.get(runId);
  if (run !== undefined) run.inputCorrelationId = null;
}
