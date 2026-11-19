import type { NormalizedStorageRuntime } from "./runtime";

// A Map iterates in insertion order, so re-inserting a key on each use keeps
// the key used least recently first.

/** The value `map` holds for `key`, which becomes the one used most recently. */
export function touchEntry<K, V>(map: Map<K, V>, key: K): V | undefined {
  const value = map.get(key);
  if (value !== undefined) {
    map.delete(key);
    map.set(key, value);
  }
  return value;
}

/**
 * Drop the entries of `map` used least recently, except those `kept`
 * names, until one more fits under `cap`. Returns how many it dropped.
 */
export function evictLeastRecent<K, V>(
  map: Map<K, V>,
  cap: number,
  kept: (key: K) => boolean = () => false,
): number {
  let dropped = 0;
  for (const key of map.keys()) {
    if (map.size < cap) break;
    if (kept(key)) continue;
    map.delete(key);
    dropped += 1;
  }
  return dropped;
}

// An entry a cap drops costs its repository a repeat of the syncs it
// recorded, which adds up when more repositories than the cap are in use,
// so the drops are counted per runtime and reported at most once in this
// interval.
const EVICTION_REPORT_INTERVAL_MS = 60_000;

/**
 * Count the drops of a capped cache per runtime and pass the count to
 * `report` at most once per interval. A drop after a quiet interval is
 * reported at once, and the drops that follow it within the interval when
 * the interval ends.
 */
export function createEvictionReporter(
  report: (dropped: number) => void,
  intervalMs = EVICTION_REPORT_INTERVAL_MS,
): (runtime: NormalizedStorageRuntime, dropped: number) => void {
  type Count = { dropped: number; reportedAt: number; scheduled: boolean };
  const counts = new WeakMap<NormalizedStorageRuntime, Count>();
  function flush(count: Count): void {
    if (count.dropped === 0) return;
    report(count.dropped);
    count.dropped = 0;
    count.reportedAt = Date.now();
  }
  return (runtime, dropped) => {
    let count = counts.get(runtime);
    if (count === undefined) {
      count = { dropped: 0, reportedAt: -Infinity, scheduled: false };
      counts.set(runtime, count);
    }
    count.dropped += dropped;
    const wait = count.reportedAt + intervalMs - Date.now();
    if (wait <= 0) {
      flush(count);
      return;
    }
    if (count.scheduled) return;
    count.scheduled = true;
    const pending = count;
    const timer = setTimeout(() => {
      pending.scheduled = false;
      flush(pending);
    }, wait);
    // Only a report waits on it, which must not keep the process alive.
    timer.unref?.();
  };
}
