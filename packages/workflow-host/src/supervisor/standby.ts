import { getLogger } from "@intx/log";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";

import type { ParkedCorrelation } from "../ipc/control-payloads";

import type { Child, QuietAnswer } from "./child-connection";
import {
  DEFAULT_KILL_TIMEOUT_MS,
  killChildHandle,
  waitDeadline,
} from "./child-termination";
import type { createMailDispatcher } from "./mail-dispatcher";
import { childOf, isDown, type SupervisorState } from "./lifecycle";
import type { createMailLedger } from "./mail-ledger";
import { raceAbort } from "./race-abort";
import type {
  createSubstrateProxy,
  ProxiedWriteRequest,
} from "./substrate-proxy";
import type { resolveSupervisorConfig } from "./supervisor-config";
import type { RecordedStandby, WorkflowSupervisorBindings } from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

// The wake reason of a respawn `wake()` asked for.
const REQUESTED_WAKE = "wake";
// The wake reason of a respawn that lets the child apply a cancellation.
export const CANCELLATION_WAKE = "cancel";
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

// `setTimeout` fires at once past this many ms, so a far wake is re-armed.
const MAX_TIMER_MS = 2_147_483_647;

/** A standby attempt that stopped the child. */
export type StandbyOutcome = {
  /** The earliest timer the child had queued: the supervisor wakes for it. */
  wakeAt?: string;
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

// An explicit attempt's final check found mail the child must take first. The
// attempt waits for the dispatch instead of refusing. It is a refusal so that
// a path that does not wait for it still refuses.
class StandbyMailWaitingError extends StandbyRefusedError {
  override name = "StandbyMailWaitingError";
}

type Cohort = Extract<SupervisorState, { phase: "running" }>;

/**
 * What standby needs of the supervisor around it. Every read of the
 * supervisor's state is synchronous, so a check and the step it guards stay
 * in one turn.
 */
export interface StandbyHost {
  readonly lifecycle: () => SupervisorState;
  readonly respawnInProgress: () => boolean;
  readonly beginStandby: (live: Cohort) => void;
  readonly finishStandby: (child: Child) => void;
  readonly respawn: (
    prior: Extract<SupervisorState, { phase: "standby" }>,
    reason: string,
  ) => Promise<unknown>;
  readonly onWake: (reason: string, requested: boolean) => void;
  readonly readHistoryTip: () => Promise<string | null>;
  readonly inboxHoldsMail: () => Promise<boolean>;
  readonly queryParkedCorrelations: (
    child: Child,
  ) => Promise<ParkedCorrelation[] | "timeout" | "unreachable">;
  readonly supervisorBusy: () => boolean;
  readonly pendingCancellations: () => Promise<unknown>[];
  readonly replayLeftMail: () => boolean;
}

/**
 * Standby: the attempt that stops a quiet child, the idle check, the pause,
 * and the record of a child in standby with the timer that wakes it.
 */
export function createStandby(deps: {
  bindings: Pick<
    WorkflowSupervisorBindings,
    "deploymentMailAddress" | "recordStandby" | "onStandbyWait"
  >;
  config: Pick<
    ReturnType<typeof resolveSupervisorConfig>,
    "drainNow" | "readySetTimer" | "readyClearTimer"
  >;
  mailLedger: Pick<
    ReturnType<typeof createMailLedger>,
    "holdsUntaken" | "hasFailedMail"
  >;
  dispatch: Pick<
    ReturnType<typeof createMailDispatcher>,
    "dispatchIdle" | "waitingForInput" | "wakeDispatch"
  >;
  proxy: Pick<
    ReturnType<typeof createSubstrateProxy<Child>>,
    "detachedWrites" | "hasQueuedFolds" | "startQueuedFolds" | "submitWrite"
  >;
  host: StandbyHost;
}) {
  const { bindings, mailLedger, host } = deps;
  const { drainNow, readySetTimer, readyClearTimer } = deps.config;
  const { dispatchIdle, waitingForInput, wakeDispatch } = deps.dispatch;
  const { detachedWrites, hasQueuedFolds, startQueuedFolds, submitWrite } =
    deps.proxy;
  const { readHistoryTip, inboxHoldsMail, queryParkedCorrelations } = host;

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
    correlations: ParkedCorrelation[] | null;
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
  let waking: Promise<void> | null = null;
  let quietQuerySeq = 0;
  // While in standby: the correlations the stopped child was parked on, re-sent
  // on a hub re-establishment, and the timer for its earliest pending timer.
  let inStandby: {
    correlations: ParkedCorrelation[];
    deferMail: boolean;
    outcome: StandbyOutcome;
    wakeTimer: unknown;
    // What the host recorded for this standby, rewritten when it is paused.
    recorded: RecordedStandby | null;
    paused: boolean;
    // The write of the pause's mark, which a repeated pause waits for.
    pausing: Promise<void> | null;
  } | null = null;

  function noteStandbyProgress(): void {
    const attempt = standbyAttempt;
    if (attempt === null) return;
    const reached = attempt.progress;
    attempt.progress = Promise.withResolvers<undefined>();
    reached.resolve(undefined);
  }

  function noteChildExited(child: Child): void {
    if (standbyAttempt?.child === child) noteStandbyProgress();
  }

  function abortAttempt(attempt: StandbyAttempt, reason: string): void {
    if (!attempt.abandon.signal.aborted) {
      attempt.abandon.abort(new StandbyAbandonedError(reason));
    }
  }

  // Why neither a standby attempt nor an idle check can start, if none can.
  function standbyUnavailable(): StandbyRefusedError | null {
    const s = host.lifecycle();
    if (isDown(s)) {
      return new StandbyRefusedError(`the workflow child is ${s.phase}`);
    }
    // A child being woken is past the standby attempt it had.
    if (waking !== null || host.respawnInProgress()) {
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
      if (inStandbyPhase()) {
        if (pause) standbyAttempt.pause = true;
        return standbyAttempt.outcome;
      }
      // An explicit standby calls off a conditional attempt before the stop
      // begins and defers until it settles, so only one cancellable attempt
      // runs at a time and the caller retries cleanly.
      if (minQuietMs === undefined && standbyAttempt.minQuietMs !== undefined) {
        abortAttempt(standbyAttempt, "superseded by a standby request");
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
      if (pause && !standbyAttempt.pause) {
        standbyAttempt.pause = true;
        // A pause keeps mail for the wake, so an attempt that waits for the
        // dispatch to take mail checks again at once.
        noteStandbyProgress();
      }
      return standbyAttempt.outcome;
    }
    const held = enteredStandby();
    if (held !== null) {
      return Promise.resolve(held.outcome);
    }
    // A child that exited is replaced once its respawn backoff passes.
    const running = stoppableCohort();
    if (running === null) {
      return Promise.reject(
        new StandbyDeferredError("the workflow child is restarting"),
      );
    }
    const done = Promise.withResolvers<StandbyOutcome>();
    const attempt: StandbyAttempt = {
      child: running.child,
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
    if (enteredStandby() !== null) {
      return Promise.resolve();
    }
    const running = stoppableCohort();
    if (running === null) {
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
    const { child } = running;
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

  function abandonStandby(reason: string): void {
    if (standbyAttempt === null) return;
    standbyAttempt.wakeIfStopped = true;
    abortAttempt(standbyAttempt, reason);
  }

  // Turns the standby the child is in into a pause: from here only the Hub's
  // wake or a cancellation runs the child again. Where the host records
  // standbys, the mark is durable before this returns, also for a repeated
  // pause, so a restart keeps the pause. A child that runs again first puts
  // the pause off, as work after it went quiet does, so the caller asks again.
  async function holdStandby(): Promise<void> {
    const held = restingStandby();
    if (held === null) {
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
    clearStandbyWakeTimer();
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
        if (enteredStandby() === held) {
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
      if (restingStandby() !== held) {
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
    return restingStandby()?.paused === true;
  }

  // The standby the child is in, once the stop that put it there finished.
  function enteredStandby(): NonNullable<typeof inStandby> | null {
    return inStandbyPhase() ? inStandby : null;
  }

  // The standby the child rests in: entered, and no wake is ending it.
  function restingStandby(): NonNullable<typeof inStandby> | null {
    return waking !== null ? null : enteredStandby();
  }

  function inStandbyPhase(): boolean {
    return host.lifecycle().phase === "standby";
  }

  function runningCohort(): Cohort | null {
    const s = host.lifecycle();
    return s.phase === "running" ? s : null;
  }

  // The running cohort, unless its child exited and waits out the respawn
  // backoff: the child a standby attempt or idle check asks.
  function stoppableCohort(): Cohort | null {
    const running = runningCohort();
    return running !== null && !running.child.exited ? running : null;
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
        const progress = attempt.progress.promise;
        let outcome: StandbyOutcome | null;
        try {
          outcome = await stopChildIfQuiet(attempt, runId);
        } catch (cause) {
          if (!(cause instanceof StandbyMailWaitingError)) throw cause;
          // Mail under a retry backoff gives no progress until the dispatch
          // takes it, so the attempt does not check again before then.
          bindings.onStandbyWait?.("mail");
          await untilStandbyProgress(attempt, progress);
          continue;
        }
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
    if (!isStandbyQuiet() || hasQueuedFolds()) {
      throw new StandbyNotIdleError(0, "the deployment is busy");
    }
    // The probe only admits a candidate. The frozen check needs the child's
    // durable waits before it can actually leave mail for a later wake.
    const mayDeferMail =
      check.child.runs.get(runId)?.inputCorrelationId === null;
    refuseForHeldMail(check, mayDeferMail);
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
    if (!mayDeferMail) await refuseForInboxMail(check);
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

  function refuseForHeldMail(attempt: QuietCheck, deferMail: boolean): void {
    const fail = (
      message: string,
      Refusal: typeof StandbyRefusedError = StandbyRefusedError,
    ): never => {
      throw attempt.minQuietMs !== undefined
        ? new StandbyNotIdleError(0, message)
        : new Refusal(message);
    };
    const { child } = attempt;
    if (
      mailLedger.holdsUntaken(child) &&
      !(deferMail && waitingForInput(child))
    ) {
      fail(
        "mail the dispatch took is still waiting for the child",
        StandbyMailWaitingError,
      );
    }
    const failed = failedDispatchMail();
    if (failed !== null) fail(failed);
    if (host.replayLeftMail()) {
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
      try {
        return await stopChildForStandby(
          attempt,
          final.wakeAt === undefined ? {} : { wakeAt: final.wakeAt },
          final.deferMail === true,
        );
      } catch (cause) {
        if (!(cause instanceof StandbyMailWaitingError)) throw cause;
        // The child's held writes land before the thaw lets the dispatch
        // deliver the mail, as when the check finds work.
        releaseStandbyFence(attempt);
        throw cause;
      }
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
    Extract<QuietAnswer, { quiet: true }> | { quiet: false; writes: number }
  > {
    const cohort = currentStandbyCohort(attempt);
    const requestId = `quiet-${String((quietQuerySeq += 1))}`;
    const answered = cohort.child.pendingQuietQueries.open(requestId).promise;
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
      cohort.child.pendingQuietQueries.drop(requestId);
    }
  }

  // The cohort a standby attempt or idle check is for, or a refusal when it
  // has been abandoned or the child it was for is gone.
  function currentStandbyCohort(attempt: QuietCheck): Cohort {
    attempt.abandon.signal.throwIfAborted();
    const running = runningCohort();
    if (
      running === null ||
      running.child !== attempt.child ||
      attempt.child.exited
    ) {
      throw new StandbyDeferredError(
        "the workflow child restarted while entering standby",
      );
    }
    return running;
  }

  // Nothing the supervisor drives for the child is in flight.
  function isStandbyQuiet(): boolean {
    const child = childOf(host.lifecycle());
    return (
      dispatchIdle() &&
      // A frozen attempt's final check starts the queued folds.
      (standbyAttempt?.frozen === null || !hasQueuedFolds()) &&
      detachedWrites.size === 0 &&
      (child === null || child.pendingCancellations.size === 0) &&
      (child === null || child.inputCommits.size === 0) &&
      !host.supervisorBusy()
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
    for (const request of held) submitWrite(attempt.child, request, "standby");
  }

  // When mail can wake this run, a nonempty inbox would undo the stop.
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
        : new StandbyMailWaitingError(
            "mail is waiting in the deployment's inbox",
          );
    }
  }

  async function stopChildForStandby(
    attempt: StandbyAttempt,
    outcome: StandbyOutcome,
    deferMail: boolean,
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
    // The next wake replays mail the dispatch held for an input channel.
    // A pause can join while the inbox is read and keep that mail too.
    if (!attempt.pause) {
      refuseForHeldMail(attempt, deferMail);
      if (!deferMail) {
        await refuseForInboxMail(attempt).catch((cause: unknown) => {
          if (!attempt.pause) throw cause;
        });
      }
    }
    if (attempt.pause) {
      const failed = failedDispatchMail();
      if (failed !== null) throw new StandbyDeferredError(failed);
    }
    const live = currentStandbyCohort(attempt);
    // From here the child's exit is planned, not a crash.
    host.beginStandby(live);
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
    host.finishStandby(live.child);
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
        recorded = {
          parked: correlations,
          ...(deferMail ? { deferMail: true as const } : {}),
          ...(outcome.wakeAt !== undefined ? { wakeAt: outcome.wakeAt } : {}),
          tip,
          definition: live.deployment.definition,
          ...(paused ? { paused: true as const } : {}),
        };
        await record(recorded);
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        if (inStandbyPhase()) {
          inStandby = {
            correlations,
            deferMail: false,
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
    if (!inStandbyPhase()) {
      throw new StandbyAbandonedError(
        "the workflow supervisor shut down while entering standby",
      );
    }
    const entered = {
      correlations,
      deferMail,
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
    // Cover mail that arrived between the last check and the stop. Later
    // arrivals see standby directly. A pause can join during this read.
    const mailWaiting =
      !deferMail &&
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
        const held = enteredStandby();
        if (held === null) return;
        if (delay > MAX_TIMER_MS) {
          held.wakeTimer = armStandbyWakeTimer(wakeAt);
          return;
        }
        void wakeFromStandby("timer").catch((cause: unknown) => {
          logger.error`waking a child in standby for its timer failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
      },
      Math.min(delay, MAX_TIMER_MS),
    );
  }

  // The current standby attempt's final-check hold, if it is frozen.
  function standbyFrozen(): Promise<void> | null {
    return standbyAttempt?.frozen?.promise ?? null;
  }

  // The caller decides whether to wake a child the attempt already stopped.
  function abandonWithoutWake(reason: string): Promise<void> | null {
    const attempt = standbyAttempt;
    if (attempt === null) return null;
    abortAttempt(attempt, reason);
    return attempt.settled;
  }

  async function wake(): Promise<void> {
    const settled = abandonWithoutWake("the deployment was woken");
    if (settled !== null) await settled;
    // A standby attempt past its final check stops the child anyway.
    await wakeFromStandby(REQUESTED_WAKE);
  }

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
    for (;;) {
      const pending = host.pendingCancellations();
      if (pending.length === 0) break;
      bindings.onStandbyWait?.("cancellation");
      await Promise.allSettled(pending);
    }
    if (waking !== null) return waking;
    const prior = host.lifecycle();
    if (prior.phase !== "standby") return;
    // An arrival during the stop has to use the decision that actually landed.
    if (reason === "mail" && inStandby?.deferMail === true) return;
    // Input that reaches a paused child waits for the wake that ends the pause.
    if (inStandby?.paused === true && !WAKES_A_PAUSED_CHILD.has(reason)) {
      logger.info`a paused workflow child stays stopped: ${reason} does not wake it`;
      return;
    }
    clearStandbyWakeTimer();
    const woken = host.respawn(prior, reason).then(() => {
      const state = host.lifecycle();
      // A shutdown that began during the respawn left the child uninstalled.
      if (state.phase === "stopping" || state.phase === "stopped") {
        throw new Error(
          "the workflow supervisor shut down before the woken child ran",
        );
      }
      inStandby = null;
      host.onWake(reason, reason === REQUESTED_WAKE);
    });
    waking = woken.finally(() => {
      waking = null;
    });
    return waking;
  }

  // Hold a write `child` asked for while an attempt's fence is up.
  function holdWrite(child: Child, request: ProxiedWriteRequest): boolean {
    const attempt = standbyAttempt;
    if (attempt === null || attempt.child !== child || attempt.fence === null)
      return false;
    attempt.fence.push(request);
    return true;
  }

  // What a stopped child, or one being stopped, reported it is parked on.
  function parkedWhileStopped(): ParkedCorrelation[] | null {
    return inStandby?.correlations ?? standbyAttempt?.correlations ?? null;
  }

  function restoreRecorded(standby: RecordedStandby): void {
    const paused = standby.paused === true;
    inStandby = {
      correlations: standby.parked,
      deferMail: standby.deferMail === true,
      outcome: standby.wakeAt === undefined ? {} : { wakeAt: standby.wakeAt },
      wakeTimer:
        standby.wakeAt === undefined || paused
          ? null
          : armStandbyWakeTimer(standby.wakeAt),
      recorded: standby,
      paused,
      pausing: null,
    };
  }

  function clearStandbyWakeTimer(): void {
    if (inStandby !== null && inStandby.wakeTimer !== null) {
      readyClearTimer(inStandby.wakeTimer);
      inStandby.wakeTimer = null;
    }
  }

  function shutdown() {
    const abandonedAttempt = abandonWithoutWake(
      "the workflow supervisor is shutting down",
    );
    const pausing = inStandby?.pausing ?? null;
    clearStandbyWakeTimer();
    inStandby = null;
    return { abandonedAttempt, pausing };
  }

  return {
    controls: {
      enterStandby,
      checkIdle,
      holdStandby,
      isPaused,
      wake,
      abandonStandby,
    },
    noteStandbyProgress,
    noteChildExited,
    standbyFrozen,
    abandonWithoutWake,
    holdWrite,
    parkedWhileStopped,
    restoreRecorded,
    wakeFromStandby,
    pendingWake: () => waking,
    shutdown,
  };
}
