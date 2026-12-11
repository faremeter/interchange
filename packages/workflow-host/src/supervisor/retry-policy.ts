import { waitDeadline } from "./child-termination";
import { raceAbort } from "./race-abort";

// Attempts to consume mail a resumed run took, a second and then four apart.
export const OWNED_CONSUME_ATTEMPTS = 3;
const OWNED_CONSUME_BACKOFF_MS = 1_000;
// A mail whose dispatch failed before any run took it goes back to the inbox
// and is tried again, this many times in all, before it is rejected. The wait
// before each new try is four times the one before it.
export const DISPATCH_ATTEMPTS = 5;
// The longest wait before a failed write that puts mail back or rejects it is
// tried again.
const DISPATCH_SETTLE_BACKOFF_MAX_MS = 30_000;
// Dequeues that keep failing this long stop the deployment: no mail can leave
// its inbox. Mail that arrives meanwhile ends a retry's wait early, so a count
// of tries alone could stop it within seconds of a passing fault.
export const DEQUEUE_FAILURE_LIMIT_MS = 120_000;

/** The wait after the `failures`th failure in a row: doubling, capped. */
export function failureBackoffMs(baseMs: number, failures: number): number {
  return Math.min(DISPATCH_SETTLE_BACKOFF_MAX_MS, baseMs * 2 ** (failures - 1));
}

/** The wait before a mail's next dispatch after its `failures`th failure. */
export function redispatchBackoffMs(baseMs: number, failures: number): number {
  return baseMs * 4 ** (failures - 1);
}

/** The wait before the next try of a consume that failed on `attempt`. */
export function ownedConsumeBackoffMs(attempt: number): number {
  return OWNED_CONSUME_BACKOFF_MS * 4 ** (attempt - 1);
}

export type PauseTimers = {
  readonly setTimer: (cb: () => void, ms: number) => unknown;
  readonly clearTimer: (handle: unknown) => void;
};

/**
 * Wait `ms`, ending early once `signal` aborts or `early` settles. The timer is
 * cleared either way.
 */
export async function pause(
  timers: PauseTimers,
  ms: number,
  signal: AbortSignal,
  early?: Promise<unknown>,
): Promise<void> {
  const deadline = waitDeadline(timers.setTimer, ms);
  try {
    await raceAbort(
      signal,
      early === undefined
        ? deadline.promise
        : Promise.race([deadline.promise, early]),
    );
  } finally {
    timers.clearTimer(deadline.handle);
  }
}
