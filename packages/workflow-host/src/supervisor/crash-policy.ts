/**
 * The crash counter, the respawn backoff and the timer that resets both once a
 * child stays up. Which exit counts as a crash, and what the supervisor does
 * about it, stay with the supervisor.
 */
export function createCrashPolicy(deps: {
  now: () => number;
  setTimer: (cb: () => void, ms: number) => unknown;
  clearTimer: (handle: unknown) => void;
  crashLoopMaxCount: number;
  crashLoopWindowMs: number;
  crashLoopStableResetMs: number;
  respawnBackoffInitialMs: number;
  respawnBackoffMaxMs: number;
}) {
  const {
    now,
    setTimer,
    clearTimer,
    crashLoopMaxCount,
    crashLoopWindowMs,
    crashLoopStableResetMs,
    respawnBackoffInitialMs,
    respawnBackoffMaxMs,
  } = deps;
  // Recent unexpected exits (ms, from `now`), pruned to the window.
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

  function pruneCrashTimestamps(nowMs: number): void {
    const cutoff = nowMs - crashLoopWindowMs;
    while (true) {
      const oldest = crashTimestamps[0];
      if (oldest === undefined || oldest > cutoff) break;
      crashTimestamps.shift();
    }
  }

  // Counts an unexpected exit, and says whether the crashes within the window
  // reached the crash-loop latch.
  function recordCrash(): {
    nowMs: number;
    crashCount: number;
    crashLooped: boolean;
  } {
    const nowMs = now();
    crashTimestamps.push(nowMs);
    pruneCrashTimestamps(nowMs);
    const crashCount = crashTimestamps.length;
    return { nowMs, crashCount, crashLooped: crashCount >= crashLoopMaxCount };
  }

  function currentRespawnBackoffMs(): number {
    return respawnBackoffMs;
  }

  function raiseRespawnBackoff(): void {
    respawnBackoffMs = Math.min(respawnBackoffMs * 2, respawnBackoffMaxMs);
  }

  function respawnBackoffRaised(): boolean {
    return respawnBackoffMs !== respawnBackoffInitialMs;
  }

  function clearStableRunResetTimer(): void {
    if (stableRunResetTimer !== null) {
      clearTimer(stableRunResetTimer);
      stableRunResetTimer = null;
    }
  }

  // Reset the crash counter and backoff after `crashLoopStableResetMs`, if
  // `stillStable` then holds.
  function armStableRunReset(stillStable: () => boolean): void {
    clearStableRunResetTimer();
    stableRunResetTimer = setTimer(() => {
      stableRunResetTimer = null;
      if (stillStable()) {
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
      entry.timer = setTimer(() => {
        respawnBackoffWaits.delete(entry);
        resolve();
      }, ms);
      respawnBackoffWaits.add(entry);
    });
  }

  function cancelRespawnBackoffWaits(): void {
    for (const entry of respawnBackoffWaits) {
      clearTimer(entry.timer);
      entry.resolve();
    }
    respawnBackoffWaits.clear();
  }

  return {
    recordCrash,
    currentRespawnBackoffMs,
    raiseRespawnBackoff,
    respawnBackoffRaised,
    clearStableRunResetTimer,
    armStableRunReset,
    waitRespawnBackoff,
    cancelRespawnBackoffWaits,
  };
}
