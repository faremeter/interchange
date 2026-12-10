import { getLogger } from "@intx/log";
import type { TerminalRunEvent } from "@intx/workflow/state-machine";

import type { TerminalBroadcaster } from "./terminal-broadcaster";

const logger = getLogger(["workflow-host", "supervisor"]);

/** A dispatch gave up waiting for its run to park or end. */
export class DispatchWaitTimeoutError extends Error {
  override name = "DispatchWaitTimeoutError";
}

/** What a run watch reads of the child whose run it watches. */
export type RunWatchChild = {
  readonly broadcaster: Pick<TerminalBroadcaster, "source">;
  readonly parkNotifyWaiters: Map<string, () => void>;
  readonly parkGenerations: Map<string, number>;
};

export type RunWatchOutcome = "terminal" | "parked" | "aborted";

/** How long a wait holds before it fails, on the caller's timer. */
export type Backstop = {
  readonly ms: number;
  readonly setTimer: (cb: () => void, ms: number) => unknown;
  readonly clearTimer: (handle: unknown) => void;
};

/** A run's terminal-event subscription. Its one wait finalizes it. */
export interface RunWatch {
  /** Until the run's terminal event or `signal` aborts. */
  untilEnded(signal: AbortSignal): Promise<void>;
  /**
   * Until the run's terminal event, a park newer than `sinceGen`, or `signal`
   * aborts. Throws `DispatchWaitTimeoutError` once `backstop` passes.
   *
   * The caller captures `sinceGen` before its own awaits. Keying on that edge
   * rather than the input channel catches a park that landed during them, and
   * a stale channel entry cannot false-positive.
   */
  untilParkedOrEnded(
    signal: AbortSignal,
    sinceGen: number,
    backstop: Backstop,
  ): Promise<RunWatchOutcome>;
}

/** A run watch its opener ends: with one wait, or with `release`. */
export interface OpenRunWatch extends RunWatch {
  /** Ends the watch without a wait. */
  release(): Promise<unknown>;
}

/**
 * Subscribe to `runId`'s terminal event. The broadcaster drops a notify with
 * no listener, so the caller opens the watch before it sends to the child.
 */
export function openRunWatch(
  child: RunWatchChild,
  runId: string,
): OpenRunWatch {
  const iter = child.broadcaster.source(runId)[Symbol.asyncIterator]();
  return {
    untilEnded: (signal) => waitForRunTerminal(iter, signal),
    untilParkedOrEnded: (signal, sinceGen, backstop) =>
      waitForRunTerminalOrPark(child, iter, signal, runId, sinceGen, backstop),
    release: () =>
      typeof iter.return === "function" ? iter.return() : Promise.resolve(),
  };
}

/**
 * Open a watch on `runId` and run `use` with it. A wait on the watch ends it;
 * if `use` ends before it waits, as when its send throws, this releases it.
 */
export async function withRunWatch<T>(
  child: RunWatchChild,
  runId: string,
  use: (watch: RunWatch) => Promise<T>,
): Promise<T> {
  const opened = openRunWatch(child, runId);
  let waited = false;
  const watch: RunWatch = {
    untilEnded(signal) {
      waited = true;
      return opened.untilEnded(signal);
    },
    untilParkedOrEnded(signal, sinceGen, backstopMs) {
      waited = true;
      return opened.untilParkedOrEnded(signal, sinceGen, backstopMs);
    },
  };
  try {
    return await use(watch);
  } finally {
    if (!waited) {
      await opened.release().catch(() => {
        /* best-effort finalisation of the watcher iterator. */
      });
    }
  }
}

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
    if (abortSignal.aborted) return;
    await Promise.race([iter.next(), abortPromise]);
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

async function waitForRunTerminalOrPark(
  child: RunWatchChild,
  iter: AsyncIterator<TerminalRunEvent>,
  abortSignal: AbortSignal,
  runId: string,
  sinceGen: number,
  backstop: Backstop,
): Promise<RunWatchOutcome> {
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
    timeoutHandle = backstop.setTimer(
      () => resolve({ source: "timeout" }),
      backstop.ms,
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
      logger.error`waitForRunTerminalOrPark backstop fired for run ${runId} after ${String(backstop.ms)}ms; failing the dispatch so the mail stays reclaimable`;
      throw new DispatchWaitTimeoutError(
        `waitForRunTerminalOrPark backstop: run ${runId} did not park or terminate within ${String(backstop.ms)}ms`,
      );
    }
    if (result.r.done === true) return "aborted";
    return "terminal";
  } finally {
    if (timeoutHandle !== undefined) {
      backstop.clearTimer(timeoutHandle);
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
