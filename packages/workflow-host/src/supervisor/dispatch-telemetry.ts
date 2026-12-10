import { getLogger } from "@intx/log";

import type {
  DispatchStructuralCounters,
  DispatchSubstrateLeg,
  WorkflowSupervisorBindings,
} from "./types";

// The supervisor's category, so log filters keyed on it keep matching.
const logger = getLogger(["workflow-host", "supervisor"]);

/** The supervisor's dispatch timing marks and forced repacks: measurement only. */
export function createDispatchTelemetry(
  bindings: Pick<
    WorkflowSupervisorBindings,
    | "onDispatchTiming"
    | "onDispatchLegTiming"
    | "dispatchDiagnostics"
    | "repoStore"
    | "workflowRunRepoId"
  >,
) {
  // Measurement only: the message the dispatch loop is servicing. Dispatch is
  // serial, so a child-proxied `substrate.write-delta.request` belongs to
  // it; the step-state and run-event legs take their per-message key from
  // here because their paths do not name the message.
  let currentDispatchMessageId: string | null = null;

  function setDispatchMessage(messageId: string | null): void {
    currentDispatchMessageId = messageId;
  }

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

  function markDequeueStart(messageId: string, atMs: number): void {
    if (bindings.onDispatchLegTiming !== undefined) {
      try {
        bindings.onDispatchLegTiming({
          messageId,
          leg: "dequeue",
          phase: "start",
          atMs,
        });
      } catch (cause) {
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`onDispatchLegTiming observer threw for ${messageId} (dequeue start): ${message}`;
      }
    }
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

  return {
    setDispatchMessage,
    emitDispatchTiming,
    markDequeueStart,
    legMarkStart,
    legMarkEnd,
    maybeRepack,
    classifyProxiedWriteLeg,
    dispatchTimingEnabled,
  };
}
