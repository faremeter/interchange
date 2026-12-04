import { expect, setSystemTime, test } from "bun:test";

import { createNodeStorageRuntime } from "./node-runtime";
import {
  createEvictionReporter,
  evictLeastRecent,
  touchEntry,
} from "./recently-used";
import { normalizeRuntime } from "./runtime";

test("a touched entry is the last one evicted", () => {
  const map = new Map([
    ["a", 1],
    ["b", 2],
    ["c", 3],
  ]);
  expect(touchEntry(map, "a")).toBe(1);
  expect(touchEntry(map, "missing")).toBeUndefined();

  expect(evictLeastRecent(map, 2)).toBe(2);
  expect([...map.keys()]).toEqual(["a"]);
});

test("eviction skips a kept entry, so the map can stay past the cap", () => {
  const map = new Map([
    ["kept", 1],
    ["b", 2],
  ]);
  expect(evictLeastRecent(map, 1, (key) => key === "kept")).toBe(1);
  expect([...map.keys()]).toEqual(["kept"]);
});

test("drops are reported per runtime at once, and not again within a minute", () => {
  const reports: number[] = [];
  const report = createEvictionReporter((dropped) => {
    reports.push(dropped);
  });
  const one = normalizeRuntime(createNodeStorageRuntime());
  const other = normalizeRuntime({ ...createNodeStorageRuntime() });
  const start = Date.now();
  try {
    setSystemTime(start);
    report(one, 1);
    setSystemTime(start + 59_999);
    report(one, 2);
    report(other, 3);
    expect(reports).toEqual([1, 3]);

    setSystemTime(start + 60_000);
    report(one, 4);
    expect(reports).toEqual([1, 3, 6]);
  } finally {
    setSystemTime();
  }
});

test("drops within the interval are reported when it ends, though none follow", async () => {
  const reports: number[] = [];
  const trailing = Promise.withResolvers<undefined>();
  const report = createEvictionReporter((dropped) => {
    reports.push(dropped);
    if (reports.length === 2) trailing.resolve(undefined);
  }, 20);
  const runtime = normalizeRuntime(createNodeStorageRuntime());

  report(runtime, 1);
  report(runtime, 2);
  report(runtime, 3);
  expect(reports).toEqual([1]);

  await trailing.promise;
  expect(reports).toEqual([1, 5]);
});
