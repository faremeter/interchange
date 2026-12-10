import {
  enqueueInbox as defaultEnqueueInbox,
  dequeueToProcessing as defaultDequeueToProcessing,
  hasInboxEntries as defaultHasInboxEntries,
  markConsumed as defaultMarkConsumed,
  replayProcessingToInbox as defaultReplayProcessingToInbox,
  DEFAULT_CONSUMED_RETENTION_MS,
  type Principal,
  type WorkflowRunSupervisorPrincipal,
} from "@intx/hub-sessions/substrate";

import {
  DEFAULT_READY_TIMEOUT_MS,
  defaultClearTimer,
  defaultSetTimer,
} from "./child-termination";
import {
  createDrainTimeoutAccumulator,
  DEFAULT_DRAIN_TIMEOUT_MS,
} from "./drain-timeout";
import type { InboxPrimitives, WorkflowSupervisorBindings } from "./types";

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

/**
 * Backstop for `waitForRunTerminalOrPark`: a lost park wake or a wedged child
 * would otherwise hang the dispatch loop forever. Far beyond any healthy
 * dispatch; when it fires the dispatch fails loudly and the mail stays
 * reclaimable, never consumed.
 */
export const TERMINAL_OR_PARK_BACKSTOP_MS = 300_000;

/** Wait (ms) before the first new try of a mail whose dispatch failed. */
export const DEFAULT_DISPATCH_RETRY_BACKOFF_MS = 1_000;

function defaultNow(): number {
  return Date.now();
}

/** The supervisor's bindings with every default resolved. */
export function resolveSupervisorConfig(bindings: WorkflowSupervisorBindings) {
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
  const recyclePolicyNow = bindings.recyclePolicyNow ?? defaultNow;
  const recyclePolicySetTimer =
    bindings.recyclePolicySetTimer ?? defaultSetTimer;
  const recyclePolicyClearTimer =
    bindings.recyclePolicyClearTimer ?? defaultClearTimer;
  return {
    accumulatorFactory,
    drainNow,
    drainSetTimer,
    drainClearTimer,
    drainTimeoutMs,
    parkedQueryWatchdogMs,
    inboxPrimitives,
    supervisorPrincipal,
    inboxWritePrincipal,
    consumedRetentionMs,
    readyTimeoutMs,
    readySetTimer,
    readyClearTimer,
    crashLoopMaxCount,
    crashLoopWindowMs,
    crashLoopStableResetMs,
    respawnBackoffInitialMs,
    dispatchRetryBackoffMs,
    dispatchWaitBackstopMs,
    respawnBackoffMaxMs,
    recyclePolicyNow,
    recyclePolicySetTimer,
    recyclePolicyClearTimer,
  };
}
