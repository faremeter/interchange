import { describe, test, expect, beforeEach, afterEach, spyOn } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import ssri from "ssri";
import * as tar from "tar";

import { base64Decode } from "@intx/types/base64";
import { hexEncode } from "@intx/types/hex";

import {
  TarballIntegrityMismatchError,
  createTarballCache as createCache,
  type TarballCache,
  type TarballCacheConfig,
} from "./cache";

let scratch: string;
let caches: TarballCache[];

beforeEach(async () => {
  caches = [];
  scratch = await fs.mkdtemp(path.join(os.tmpdir(), "tool-packaging-cache-"));
});

afterEach(async () => {
  await Promise.all(caches.map((cache) => cache.size()));
  await fs.rm(scratch, { recursive: true, force: true });
});

function createTarballCache(config: TarballCacheConfig): TarballCache {
  const cache = createCache(config);
  caches.push(cache);
  return cache;
}

function makeBytes(seed: string): { bytes: Uint8Array; integrity: string } {
  const bytes = new TextEncoder().encode(`tarball-bytes-${seed}`);
  const integrity = ssri.fromData(bytes, { algorithms: ["sha512"] }).toString();
  return { bytes, integrity };
}

// Settles once the cache has removed `dir`, which a deferred reclaim does after
// the call that triggers it returns.
function removalOf(dir: string): Promise<void> {
  const rm = fs.rm.bind(fs);
  const removed = Promise.withResolvers<undefined>();
  const spy = spyOn(fs, "rm").mockImplementation(async (target, options) => {
    try {
      return await rm(target, options);
    } finally {
      if (target === dir) removed.resolve(undefined);
    }
  });
  return removed.promise.finally(() => {
    spy.mockRestore();
  });
}

describe("createTarballCache", () => {
  test("rejects non-positive maxBytes", () => {
    expect(() => createTarballCache({ rootDir: scratch, maxBytes: 0 })).toThrow(
      /maxBytes must be positive/,
    );
  });
});

describe("get / put round-trip", () => {
  test("put stores bytes and get returns them", async () => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    const { bytes, integrity } = makeBytes("a");
    await cache.put(integrity, bytes);
    const fetched = await cache.get(integrity);
    expect(fetched).not.toBeNull();
    expect(fetched).toEqual(bytes);
  });

  test("get returns null on miss", async () => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    const { integrity } = makeBytes("not-stored");
    expect(await cache.get(integrity)).toBeNull();
  });

  test("put with mismatched bytes throws TarballIntegrityMismatchError", async () => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    const { integrity } = makeBytes("a");
    const wrongBytes = new TextEncoder().encode("not the right bytes");
    let caught: unknown;
    try {
      await cache.put(integrity, wrongBytes);
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(TarballIntegrityMismatchError);
    expect(await cache.get(integrity)).toBeNull();
  });
});

describe("evict", () => {
  test("explicit evict removes the entry", async () => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    const { bytes, integrity } = makeBytes("a");
    await cache.put(integrity, bytes);
    expect(await cache.get(integrity)).not.toBeNull();
    await cache.evict(integrity);
    expect(await cache.get(integrity)).toBeNull();
  });

  test("evict on a missing entry is a no-op", async () => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    const { integrity } = makeBytes("never-stored");
    await cache.evict(integrity);
  });
});

describe("LRU eviction when over cap", () => {
  // The cap-driven sweep fires inside `extractTarball`, not inside
  // `put`. Sweeping in `put` would charge an entry's bytes-on-disk
  // total against `maxBytes` using only the tarball size — extraction
  // hasn't run yet, so the half-sized entry's true footprint is
  // not knowable. Tests below put + extractTarball each entry so the
  // sweep runs against the entry's full tarball + extracted total.
  test("oldest entries are evicted to bring total under maxBytes", async () => {
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const c = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "c", version: "1.0.0" }),
    });

    const cache = createTarballCache({
      rootDir: scratch,
      // Cap sized empirically: probe one entry's actual on-disk
      // footprint (tarball + extracted tree, including filesystem
      // overhead) and set the cap to 2.5x — between two-entry total
      // and three-entry total — so the third put+extract tips the
      // LRU sweep and evicts the oldest.
      maxBytes: Math.floor((await probeEntrySize(scratch)) * 2.5),
    });

    await cache.put(a.integrity, a.bytes);
    (await cache.extractTarball(a.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(b.integrity, b.bytes);
    (await cache.extractTarball(b.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(c.integrity, c.bytes);
    (await cache.extractTarball(c.integrity)).release();

    // After unpacking c, we are over cap; oldest (a) should be evicted.
    expect(await cache.get(a.integrity)).toBeNull();
    expect(await cache.get(b.integrity)).not.toBeNull();
    expect(await cache.get(c.integrity)).not.toBeNull();
  });

  test("a tarball larger than maxBytes survives its own extract-eviction sweep", async () => {
    // A single entry bigger than the cap would, without protection,
    // be the only candidate the LRU sweep finds: the just-written
    // tarball + just-extracted tree would be deleted before the
    // materialization could read it back, and the next apply would re-fetch
    // and re-evict — perpetual churn. The just-written entry is
    // exempt from the sweep that its own extractTarball triggers.
    const big = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "big", version: "1.0.0" }),
      "payload.bin": "big-payload-".repeat(64),
    });

    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 32, // far below big.bytes.length
    });

    await cache.put(big.integrity, big.bytes);
    (await cache.extractTarball(big.integrity)).release();

    // The entry survives the immediate sweep.
    expect(await cache.get(big.integrity)).not.toBeNull();
  });

  test.each(["extraction", "pin"])(
    "releasing %s holds brings an oversized closure back under the cap",
    async (hold) => {
      const maxBytes = 2000;
      const cache = createTarballCache({
        rootDir: path.join(scratch, "cache"),
        maxBytes,
      });
      const releases: (() => void)[] = [];
      try {
        for (const name of ["a", "b", "c"]) {
          const fixture = await packFixtureTarball(scratch, {
            "package.json": JSON.stringify({ name, version: "1.0.0" }),
            "payload.txt": name.repeat(1500),
          });
          const unpin = await cache.pin(fixture.integrity);
          releases.push(unpin);
          await cache.put(fixture.integrity, fixture.bytes);
          const handle = await cache.extractTarball(fixture.integrity);
          releases.push(handle.release);
          if (hold === "extraction") unpin();
          else handle.release();
        }
        expect(await cache.size()).toBeGreaterThan(maxBytes);
      } finally {
        for (const release of releases) release();
      }
      expect(await cache.size()).toBeLessThanOrEqual(maxBytes);
    },
  );

  test("a release during a sweep retries an entry the sweep already skipped", async () => {
    const maxBytes = 2000;
    const cache = createTarballCache({
      rootDir: path.join(scratch, "cache"),
      maxBytes,
    });
    const handles: { dir: string; release: () => void }[] = [];
    for (const name of ["a", "b", "c"]) {
      const fixture = await packFixtureTarball(scratch, {
        "package.json": JSON.stringify({ name, version: "1.0.0" }),
        "payload.txt": name.repeat(1500),
      });
      await cache.put(fixture.integrity, fixture.bytes);
      handles.push(await cache.extractTarball(fixture.integrity));
    }
    const [oldest, second, latest] = handles;
    if (oldest === undefined || second === undefined || latest === undefined)
      throw new Error("expected three held entries");
    const secondTarball = path.join(path.dirname(second.dir), "tarball.tgz");
    await fs.utimes(
      path.join(path.dirname(oldest.dir), "tarball.tgz"),
      new Date(1000),
      new Date(1000),
    );
    await fs.utimes(secondTarball, new Date(2000), new Date(2000));

    const unlinkStarted = Promise.withResolvers<undefined>();
    const resumeUnlink = Promise.withResolvers<undefined>();
    const unlink = fs.unlink.bind(fs);
    const spy = spyOn(fs, "unlink").mockImplementation(async (target) => {
      if (target === secondTarball) {
        unlinkStarted.resolve(undefined);
        await resumeUnlink.promise;
      }
      await unlink(target);
    });
    try {
      second.release();
      await unlinkStarted.promise;
      // The pass skipped the older held entry before reaching this unlink.
      // Releasing it now must arrange another pass, without touching c.
      await fs.access(oldest.dir);
      oldest.release();
      resumeUnlink.resolve(undefined);
      expect(await cache.size()).toBeLessThanOrEqual(maxBytes);
      expect(
        await fs.readFile(path.join(latest.dir, "payload.txt"), "utf8"),
      ).toBe("c".repeat(1500));
    } finally {
      resumeUnlink.resolve(undefined);
      for (const handle of handles) handle.release();
      await cache.size();
      spy.mockRestore();
    }
  });

  test("entries whose base64 payloads start with case-folded equal characters stay distinct while held", async () => {
    const [a, b] = await packCaseClashingFixtures(scratch);
    const c = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "c", version: "1.0.0" }),
      "payload.txt": "c".repeat(1500),
    });
    const maxBytes = 2000;
    const cache = createTarballCache({
      rootDir: path.join(scratch, "cache"),
      maxBytes,
    });
    const handles: { dir: string; release: () => void }[] = [];
    try {
      for (const fixture of [a, b, c]) {
        await cache.put(fixture.integrity, fixture.bytes);
        handles.push(await cache.extractTarball(fixture.integrity));
      }
      expect(await cache.has(a.integrity)).toBe(true);
      expect(await cache.has(b.integrity)).toBe(true);
      for (const handle of handles) {
        await fs.access(path.join(path.dirname(handle.dir), "tarball.tgz"));
        await fs.access(path.join(handle.dir, "payload.txt"));
      }
    } finally {
      for (const handle of handles) handle.release();
    }
    expect(await cache.size()).toBeLessThanOrEqual(maxBytes);
  });

  test("getting an entry updates atime so it survives eviction", async () => {
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const c = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "c", version: "1.0.0" }),
    });

    const cache = createTarballCache({
      rootDir: scratch,
      // Cap sized empirically: probe one entry's actual on-disk
      // footprint (tarball + extracted tree, including filesystem
      // overhead) and set the cap to 2.5x — between two-entry total
      // and three-entry total — so the third put+extract tips the
      // LRU sweep and evicts the oldest.
      maxBytes: Math.floor((await probeEntrySize(scratch)) * 2.5),
    });

    await cache.put(a.integrity, a.bytes);
    (await cache.extractTarball(a.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(b.integrity, b.bytes);
    (await cache.extractTarball(b.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));
    // Touch a so its atime is now newer than b's.
    await cache.get(a.integrity);
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(c.integrity, c.bytes);
    (await cache.extractTarball(c.integrity)).release();

    // Now b should be the oldest and get evicted, not a.
    expect(await cache.get(a.integrity)).not.toBeNull();
    expect(await cache.get(b.integrity)).toBeNull();
    expect(await cache.get(c.integrity)).not.toBeNull();
  });

  test("cap-driven eviction skips an entry a reader holds until it is released", async () => {
    // A concurrent `copyTree` walk against the LRU victim would observe
    // ENOENT mid-readdir if the sweep reclaimed a held extraction, so the
    // sweep leaves an entry in use alone, over the cap if it must.
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const c = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "c", version: "1.0.0" }),
    });
    // Room for one entry: every extract sweeps the older ones.
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: Math.max(a.bytes.length, b.bytes.length, c.bytes.length),
    });
    await cache.put(a.integrity, a.bytes);
    const handle = await cache.extractTarball(a.integrity);

    await new Promise((r) => setTimeout(r, 25));
    await cache.put(b.integrity, b.bytes);
    (await cache.extractTarball(b.integrity)).release();

    expect(await cache.has(a.integrity)).toBe(true);
    await fs.access(handle.dir);

    handle.release();
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(c.integrity, c.bytes);
    (await cache.extractTarball(c.integrity)).release();

    expect(await cache.has(a.integrity)).toBe(false);
    expect(
      await fs.access(handle.dir).then(
        () => true,
        () => false,
      ),
    ).toBe(false);
  });

  test("a pinned entry survives a sweep between its presence check and its extraction", async () => {
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: Math.max(a.bytes.length, b.bytes.length),
    });
    await cache.put(a.integrity, a.bytes);

    const unpin = await cache.pin(a.integrity);
    expect(await cache.has(a.integrity)).toBe(true);
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(b.integrity, b.bytes);
    (await cache.extractTarball(b.integrity)).release();
    const handle = await cache.extractTarball(a.integrity);
    unpin();

    await fs.access(path.join(handle.dir, "package.json"));
    handle.release();
  });

  test.each([
    ["cap", "without"],
    ["cap", "with"],
    ["poison", "without"],
    ["poison", "with"],
  ])(
    "pin waits for a %s eviction already unlinking its tarball (%s extraction)",
    async (eviction, extracted) => {
      const a = await packFixtureTarball(scratch, {
        "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
      });
      const b = await packFixtureTarball(scratch, {
        "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
      });
      const cache = createTarballCache({
        rootDir: scratch,
        maxBytes: Math.max(a.bytes.length, b.bytes.length),
      });
      await cache.put(a.integrity, a.bytes);
      if (extracted === "with")
        (await cache.extractTarball(a.integrity)).release();
      await cache.put(b.integrity, b.bytes);

      const unlinkStarted = Promise.withResolvers<undefined>();
      const resumeUnlink = Promise.withResolvers<undefined>();
      let unlinked = false;
      const unlink = fs.unlink.bind(fs);
      const spy = spyOn(fs, "unlink").mockImplementation(async (target) => {
        unlinkStarted.resolve(undefined);
        await resumeUnlink.promise;
        await unlink(target);
        unlinked = true;
      });
      const evicting =
        eviction === "cap"
          ? cache.extractTarball(b.integrity)
          : cache.evict(a.integrity);
      void evicting.catch(() => undefined);
      let reader: Promise<{ dir: string; release: () => void }> | undefined;
      try {
        await unlinkStarted.promise;
        reader = (async () => {
          const unpin = await cache.pin(a.integrity);
          try {
            // Acquisition starts before the blocked unlink resumes. It must
            // not finish until that unlink can no longer invalidate has().
            expect(unlinked).toBe(true);
            expect(await cache.has(a.integrity)).toBe(false);
            await cache.put(a.integrity, a.bytes);
            return await cache.extractTarball(a.integrity);
          } finally {
            unpin();
          }
        })();
        void reader.catch(() => undefined);
        resumeUnlink.resolve(undefined);
        const [, handle] = await Promise.all([evicting, reader]);
        expect(
          await fs.readFile(path.join(handle.dir, "package.json"), "utf8"),
        ).toBe(JSON.stringify({ name: "a", version: "1.0.0" }));
      } finally {
        resumeUnlink.resolve(undefined);
        const results = await Promise.allSettled([
          evicting,
          ...(reader === undefined ? [] : [reader]),
        ]);
        spy.mockRestore();
        for (const [index, result] of results.entries()) {
          if (result.status === "fulfilled" && result.value !== undefined) {
            // Only a cap eviction still has a reclaim waiting on this release.
            const removed =
              index === 1 && eviction === "cap"
                ? removalOf(result.value.dir)
                : undefined;
            result.value.release();
            await removed;
          }
        }
      }
    },
  );

  test("an entry pinned while the sweep unlinks its tarball keeps its extraction", async () => {
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: Math.max(a.bytes.length, b.bytes.length),
    });
    await cache.put(a.integrity, a.bytes);
    (await cache.extractTarball(a.integrity)).release();

    let pin: Promise<() => void> | undefined;
    const unlink = fs.unlink.bind(fs);
    const spy = spyOn(fs, "unlink").mockImplementation(async (target) => {
      const unlinked = await unlink(target);
      pin ??= cache.pin(a.integrity);
      return unlinked;
    });
    try {
      await new Promise((r) => setTimeout(r, 25));
      await cache.put(b.integrity, b.bytes);
      (await cache.extractTarball(b.integrity)).release();
    } finally {
      spy.mockRestore();
    }

    const handle = await cache.extractTarball(a.integrity);
    (await pin)?.();
    await fs.access(path.join(handle.dir, "package.json"));
    const removed = removalOf(handle.dir);
    handle.release();
    await removed;
    expect(
      await fs.access(handle.dir).then(
        () => true,
        () => false,
      ),
    ).toBe(false);
  });

  test("an extraction started while the sweep removes the tree waits for the removal", async () => {
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: Math.max(a.bytes.length, b.bytes.length),
    });
    await cache.put(a.integrity, a.bytes);
    const first = await cache.extractTarball(a.integrity);
    const extractedDir = first.dir;
    first.release();

    let reader: Promise<{ dir: string; release: () => void }> | undefined;
    const rm = fs.rm.bind(fs);
    const spy = spyOn(fs, "rm").mockImplementation(async (target, options) => {
      if (reader === undefined && target === extractedDir) {
        await cache.put(a.integrity, a.bytes);
        reader = cache.extractTarball(a.integrity);
        await new Promise((r) => setTimeout(r, 25));
      }
      return rm(target, options);
    });
    try {
      await new Promise((r) => setTimeout(r, 25));
      await cache.put(b.integrity, b.bytes);
      (await cache.extractTarball(b.integrity)).release();
    } finally {
      spy.mockRestore();
    }

    if (reader === undefined) throw new Error("the sweep did not remove a");
    const handle = await reader;
    await fs.access(path.join(handle.dir, "package.json"));
    handle.release();
  });

  test("an extraction started while a deferred eviction removes the tree waits for the removal", async () => {
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: Math.max(a.bytes.length, b.bytes.length),
    });
    await cache.put(a.integrity, a.bytes);
    const first = await cache.extractTarball(a.integrity);
    const extractedDir = first.dir;
    first.release();

    let pin: Promise<() => void> | undefined;
    const unlink = fs.unlink.bind(fs);
    const unlinkSpy = spyOn(fs, "unlink").mockImplementation(async (target) => {
      const unlinked = await unlink(target);
      pin ??= cache.pin(a.integrity);
      return unlinked;
    });
    try {
      await new Promise((r) => setTimeout(r, 25));
      await cache.put(b.integrity, b.bytes);
      (await cache.extractTarball(b.integrity)).release();
    } finally {
      unlinkSpy.mockRestore();
    }
    if (pin === undefined) throw new Error("the sweep did not unlink a");
    const unpin = await pin;

    let reader: Promise<{ dir: string; release: () => void }> | undefined;
    const removed = Promise.withResolvers<undefined>();
    const rm = fs.rm.bind(fs);
    const rmSpy = spyOn(fs, "rm").mockImplementation(
      async (target, options) => {
        if (reader === undefined && target === extractedDir) {
          await fs.unlink(path.join(extractedDir, "package.json"));
          await cache.put(a.integrity, a.bytes);
          reader = cache.extractTarball(a.integrity);
          await new Promise((r) => setTimeout(r, 25));
        }
        try {
          return await rm(target, options);
        } finally {
          if (target === extractedDir) removed.resolve(undefined);
        }
      },
    );
    try {
      unpin();
      await removed.promise;
    } finally {
      rmSpy.mockRestore();
    }

    if (reader === undefined) throw new Error("the release did not remove a");
    const handle = await reader;
    await fs.access(path.join(handle.dir, "package.json"));
    handle.release();
  });

  test("extractTarball advances atime so materialization-pattern hits beat the LRU sweep", async () => {
    // Materialization's hot path is `cache.has` + `cache.extractTarball` —
    // `cache.get` is not in that flow. `cache.get` explicitly calls
    // `fs.utimes` so LRU ordering reflects access even on
    // noatime/relatime mounts; `extractTarball` must do the same or
    // the LRU sweep orders entries by initial-put time, evicting
    // heavily-used integrities preferentially while idle ones
    // linger.
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
    });
    const c = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "c", version: "1.0.0" }),
    });

    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: Math.floor((await probeEntrySize(scratch)) * 2.5),
    });

    await cache.put(a.integrity, a.bytes);
    (await cache.extractTarball(a.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));
    await cache.put(b.integrity, b.bytes);
    (await cache.extractTarball(b.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));

    // Touch `a` ONLY through the materialization-shaped path (has + extract).
    // This is the access pattern `materializeClosure` uses on a cache hit;
    // it must advance `a`'s atime so the next cap sweep treats `a`
    // as the most-recently-used.
    expect(await cache.has(a.integrity)).toBe(true);
    (await cache.extractTarball(a.integrity)).release();
    await new Promise((r) => setTimeout(r, 25));

    await cache.put(c.integrity, c.bytes);
    (await cache.extractTarball(c.integrity)).release();

    // `b` is the oldest by access pattern. If `extractTarball` does
    // not touch atime, the sweep evicts `a` instead because its put
    // time is still the oldest.
    expect(await cache.get(a.integrity)).not.toBeNull();
    expect(await cache.get(b.integrity)).toBeNull();
    expect(await cache.get(c.integrity)).not.toBeNull();
  });

  test("extractTarball's unpack path pins the refcount against a concurrent evict", async () => {
    // The invariant: IF `extractTarball` returns a handle, the
    // `handle.dir` it advertises must be readable until the handle's
    // `release` fires, regardless of what concurrent `cache.evict`
    // calls did in the meantime. Evict beating `extractTarball` to
    // the tarball-read step is documented behavior (the caller's
    // contract is `put` first), so an `extractTarball` rejection is
    // an acceptable race outcome — what is NOT acceptable is a
    // handle returned against a directory that has been reclaimed
    // out from under it. Race many extract/evict pairs and verify
    // every returned handle remains valid.
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 100_000_000,
    });
    for (let i = 0; i < 50; i += 1) {
      const fixture = await packFixtureTarball(scratch, {
        "package.json": JSON.stringify({
          name: `race-${String(i)}`,
          version: "1.0.0",
        }),
      });
      await cache.put(fixture.integrity, fixture.bytes);
      const [extractResult] = await Promise.allSettled([
        cache.extractTarball(fixture.integrity),
        cache.evict(fixture.integrity),
      ]);
      if (extractResult.status === "fulfilled") {
        const handle = extractResult.value;
        const dirStillThere = await fs
          .access(handle.dir)
          .then(() => true)
          .catch(() => false);
        expect(dirStillThere).toBe(true);
        handle.release();
      }
      // If extractTarball rejected (e.g. evict unlinked the tarball
      // before readFile could read it), that is a documented outcome
      // of the race the caller is expected to handle by re-`put`ing.
    }
  });
});

/**
 * Empirically measure the on-disk footprint of one cached entry
 * (tarball + extracted tree) so the LRU tests can size `maxBytes`
 * against the live filesystem's actual accounting. The probe builds
 * a sibling cache in a throwaway directory, puts a small tarball,
 * extracts it, and returns the cache's reported `size()`.
 */
async function probeEntrySize(scratch: string): Promise<number> {
  const probeRoot = await fs.mkdtemp(path.join(scratch, "probe-"));
  const probe = createTarballCache({ rootDir: probeRoot, maxBytes: 10_000 });
  const probeBytes = await packFixtureTarball(probeRoot, {
    "package.json": JSON.stringify({ name: "probe", version: "1.0.0" }),
  });
  await probe.put(probeBytes.integrity, probeBytes.bytes);
  (await probe.extractTarball(probeBytes.integrity)).release();
  const size = await probe.size();
  await fs.rm(probeRoot, { recursive: true, force: true });
  return size;
}

async function packFixtureTarball(
  cwd: string,
  files: Record<string, string>,
): Promise<{ bytes: Uint8Array; integrity: string }> {
  const staging = await fs.mkdtemp(path.join(cwd, "stage-"));
  const packageDir = path.join(staging, "package");
  await fs.mkdir(packageDir, { recursive: true });
  for (const [rel, contents] of Object.entries(files)) {
    const abs = path.join(packageDir, rel);
    await fs.mkdir(path.dirname(abs), { recursive: true });
    await fs.writeFile(abs, contents);
  }
  const tarballPath = path.join(staging, "out.tgz");
  // A fixed mtime makes the bytes, and so the integrity, depend only on
  // `files`.
  await tar.create(
    {
      cwd: staging,
      gzip: true,
      file: tarballPath,
      portable: true,
      mtime: new Date(0),
    },
    ["package"],
  );
  const bytes = await fs.readFile(tarballPath);
  const integrity = ssri.fromData(bytes, { algorithms: ["sha512"] }).toString();
  return { bytes, integrity };
}

/**
 * Pack two fixtures whose integrities' first two base64 payload characters
 * differ only in case. The fixed mtime in `packFixtureTarball` makes the
 * search find the same pair on every run.
 */
async function packCaseClashingFixtures(
  cwd: string,
): Promise<
  [
    { bytes: Uint8Array; integrity: string },
    { bytes: Uint8Array; integrity: string },
  ]
> {
  const prefix = "sha512-".length;
  const byFolded = new Map<string, { bytes: Uint8Array; integrity: string }>();
  for (let n = 0; n < 1000; n++) {
    const fixture = await packFixtureTarball(cwd, {
      "package.json": JSON.stringify({
        name: `clash-${String(n)}`,
        version: "1.0.0",
      }),
      "payload.txt": "z".repeat(1500),
    });
    const shard = fixture.integrity.slice(prefix, prefix + 2);
    const prior = byFolded.get(shard.toLowerCase());
    if (prior === undefined) {
      byFolded.set(shard.toLowerCase(), fixture);
    } else if (prior.integrity.slice(prefix, prefix + 2) !== shard) {
      return [prior, fixture];
    }
  }
  throw new Error("no case-clashing fixture pair found");
}

describe("extractTarball", () => {
  test("unpacks the tarball into a content-addressable directory", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
      "src/index.js": "export const x = 1;\n",
    });
    await cache.put(integrity, bytes);

    const handle = await cache.extractTarball(integrity);
    try {
      const pkg = await fs.readFile(
        path.join(handle.dir, "package.json"),
        "utf8",
      );
      expect(JSON.parse(pkg)).toEqual({ name: "foo", version: "1.0.0" });
      const body = await fs.readFile(
        path.join(handle.dir, "src/index.js"),
        "utf8",
      );
      expect(body).toBe("export const x = 1;\n");
    } finally {
      handle.release();
    }
  });

  test("idempotent: repeated calls return the same path without re-extracting", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);

    const first = await cache.extractTarball(integrity);
    const sentinel = path.join(first.dir, "sentinel");
    await fs.writeFile(sentinel, "marker");

    const second = await cache.extractTarball(integrity);
    expect(second.dir).toBe(first.dir);
    // The sentinel survives because the second call short-circuits on
    // the existing extraction rather than re-unpacking the tarball.
    expect(await fs.readFile(sentinel, "utf8")).toBe("marker");
    first.release();
    second.release();
  });

  test("throws when the cache has no bytes for the integrity", async () => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    let caught: unknown;
    try {
      await cache.extractTarball("sha512-deadbeef");
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(Error);
    expect(String(caught)).toMatch(/sha512-deadbeef/);
  });

  test("evict removes both the tarball bytes and the extraction", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);
    const handle = await cache.extractTarball(integrity);
    expect(await fs.readdir(handle.dir)).toContain("package.json");
    handle.release();

    await cache.evict(integrity);
    expect(await cache.get(integrity)).toBeNull();
    let caught: unknown;
    try {
      await fs.access(handle.dir);
    } catch (err) {
      caught = err;
    }
    expect(caught).not.toBeUndefined();
  });

  test("evict defers extraction removal while a reader still holds an unreleased handle", async () => {
    // An in-flight `copyTree` walk against an integrity's
    // extraction tree must not see the tree disappear mid-readdir when
    // another agent in the same sidecar process trips an
    // integrity-mismatch evict for the same integrity. The cache holds
    // a refcount per (integrity, extraction-dir) pair: `evict` deletes
    // the tarball blob immediately and a subsequent `extractTarball`
    // refuses the on-disk extraction, but the physical removal of
    // the extraction tree is deferred until every outstanding
    // `release` from `extractTarball` has fired.
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
      "src/index.js": "export const x = 1;\n",
    });
    await cache.put(integrity, bytes);

    const reader = await cache.extractTarball(integrity);
    expect(await fs.readdir(reader.dir)).toContain("package.json");

    // Evict races against the still-open reader. The tarball blob
    // disappears immediately, but the tree itself must remain on disk
    // so the in-flight reader's walk continues to succeed.
    await cache.evict(integrity);
    expect(await cache.get(integrity)).toBeNull();
    expect(await fs.readdir(reader.dir)).toContain("package.json");
    const body = await fs.readFile(
      path.join(reader.dir, "src/index.js"),
      "utf8",
    );
    expect(body).toBe("export const x = 1;\n");

    // Release the reader. The deferred reclaim runs after this, but
    // releaseExtraction's `fs.rm` is fire-and-forget; poll until the
    // tree disappears to avoid racing the test against the async
    // reclaim. Bound the poll so a real failure surfaces instead of
    // hanging the suite.
    reader.release();
    let cleared = false;
    for (let attempt = 0; attempt < 50; attempt++) {
      try {
        await fs.access(reader.dir);
      } catch {
        cleared = true;
        break;
      }
      await new Promise((resolve) => setTimeout(resolve, 10));
    }
    expect(cleared).toBe(true);
  });

  test("extractTarball refuses an evicted extraction a reader still holds", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);
    const reader = await cache.extractTarball(integrity);
    await cache.evict(integrity);

    // Re-fetched bytes do not make the tree still on disk reusable.
    await cache.put(integrity, bytes);
    await expect(cache.extractTarball(integrity)).rejects.toThrow(
      /was evicted/,
    );
    expect(await fs.readdir(reader.dir)).toContain("package.json");

    // The refused call gave its reference back, so this release is the last
    // one and the tree goes.
    reader.release();
    for (let attempt = 0; attempt < 50; attempt++) {
      const present = await fs.access(reader.dir).then(
        () => true,
        () => false,
      );
      if (!present) break;
      await new Promise((resolve) => setTimeout(resolve, 10));
    }

    const fresh = await cache.extractTarball(integrity);
    expect(await fs.readdir(fresh.dir)).toContain("package.json");
    fresh.release();
  });

  test("a pin alone does not keep an evicted extraction from being replaced", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);
    const stale = await cache.extractTarball(integrity);
    const marker = path.join(stale.dir, "poisoned");
    await fs.writeFile(marker, "");
    stale.release();

    // The pin holds the entry through the evict, the way a materialization
    // that hit a corrupt tarball does, but nothing is walking the tree.
    const unpin = await cache.pin(integrity);
    await cache.evict(integrity);
    await cache.put(integrity, bytes);

    const first = await cache.extractTarball(integrity);
    expect(await fs.readdir(first.dir)).toContain("package.json");
    expect(await fs.readdir(first.dir)).not.toContain("poisoned");
    await fs.writeFile(path.join(first.dir, "fresh"), "");
    // That tree came from verified bytes, so a second reader may share it.
    const second = await cache.extractTarball(integrity);
    expect(second.dir).toBe(first.dir);

    first.release();
    second.release();
    unpin();

    // Replacing the tree was the reclaim, so the last release leaves it alone.
    const next = await cache.extractTarball(integrity);
    expect(await fs.readdir(next.dir)).toContain("fresh");
    next.release();
  });

  test("refcount tracks each handle in isolation across sequential acquire/release cycles", async () => {
    // Each extractTarball acquires the refcount; each handle.release()
    // decrements it. Cycling through acquire → release → acquire →
    // release must leave the cache willing to hand out a fresh
    // handle, because every drop returned the count to zero cleanly
    // (rather than wedging it negative or accumulating leaked
    // references that would block a subsequent extractTarball from
    // re-extracting after an evict).
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);
    const handle = await cache.extractTarball(integrity);
    handle.release();
    // The returned `release` is idempotent on the handle (it tracks
    // its own released-bit), so calling it again is a no-op.
    handle.release();
    // A fresh acquire after the refcount returned to zero must
    // succeed without observing leaked state from the prior handle.
    const second = await cache.extractTarball(integrity);
    second.release();
    const third = await cache.extractTarball(integrity);
    expect(third.dir).toBe(second.dir);
    third.release();
  });
});

describe("on-disk layout", () => {
  test("entries land under algorithm/<hex[0:2]>/<hex[2:]>/tarball.tgz", async () => {
    const maxBytes = 2000;
    const cache = createTarballCache({ rootDir: scratch, maxBytes });
    const a = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "a", version: "1.0.0" }),
      "payload.txt": "a".repeat(1500),
    });
    const b = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "b", version: "1.0.0" }),
      "payload.txt": "b".repeat(1500),
    });
    await cache.put(a.integrity, a.bytes);
    expect(await cache.size()).toBe(a.bytes.length);
    const held = await cache.extractTarball(a.integrity);

    const sha512Dir = path.join(scratch, "sha512");
    const shard = (await fs.readdir(sha512Dir))[0];
    if (shard === undefined) throw new Error("expected a shard directory");
    expect(shard).toMatch(/^[0-9a-f]{2}$/);
    const leaf = (await fs.readdir(path.join(sha512Dir, shard)))[0];
    if (leaf === undefined) throw new Error("expected an entry directory");
    expect(leaf).toMatch(/^[0-9a-f]{126}$/);
    expect(shard + leaf).toBe(
      hexEncode(base64Decode(a.integrity.slice("sha512-".length))),
    );
    expect(path.dirname(held.dir)).toBe(path.join(sha512Dir, shard, leaf));
    const stat = await fs.stat(
      path.join(sha512Dir, shard, leaf, "tarball.tgz"),
    );
    expect(stat.size).toBe(a.bytes.length);

    // The sweep finds the held entry under the integrity the caller passed,
    // so it keeps it; after the release it evicts it.
    await cache.put(b.integrity, b.bytes);
    (await cache.extractTarball(b.integrity)).release();
    expect(await cache.has(a.integrity)).toBe(true);
    held.release();
    expect(await cache.size()).toBeLessThanOrEqual(maxBytes);
    expect(await cache.has(a.integrity)).toBe(false);
    expect(await cache.has(b.integrity)).toBe(true);

    for (const name of await fs.readdir(sha512Dir)) {
      expect(name).toMatch(/^[0-9a-f]{2}$/);
      for (const entry of await fs.readdir(path.join(sha512Dir, name))) {
        expect(entry).toMatch(/^[0-9a-f]{126}$/);
      }
    }
  });
});

describe("sweepOrphans", () => {
  test("removes orphan tarball.tgz.tmp and extracted.tmp dirs left by crashed puts/extracts", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);
    const initialHandle = await cache.extractTarball(integrity);
    initialHandle.release();

    // Reach into the cache's on-disk layout to simulate orphans left
    // by a crash between staging and the final rename. The shard
    // layout is implementation-detail of the cache module, but the
    // sweep contract is the only behaviour worth asserting here, and
    // the only way to construct an orphan without monkey-patching the
    // module is to write one through the same layout it walks.
    const sha512Dir = path.join(scratch, "sha512");
    const shard = (await fs.readdir(sha512Dir))[0];
    if (typeof shard !== "string") throw new Error("unreachable");
    const shardDir = path.join(sha512Dir, shard);
    const leaf = (await fs.readdir(shardDir))[0];
    if (typeof leaf !== "string") throw new Error("unreachable");
    const entryDir = path.join(shardDir, leaf);

    const orphanPut = path.join(entryDir, "tarball.tgz.tmp.99999.abcd1234");
    const orphanExtract = path.join(entryDir, "extracted.tmp.99999.beef5678");
    await fs.writeFile(orphanPut, "partial");
    await fs.mkdir(orphanExtract, { recursive: true });
    await fs.writeFile(path.join(orphanExtract, "partial.txt"), "x");

    await cache.sweepOrphans();

    await expect(fs.access(orphanPut)).rejects.toThrow();
    await expect(fs.access(orphanExtract)).rejects.toThrow();
    // The canonical entry survives.
    expect(await cache.get(integrity)).not.toBeNull();
    await fs.access(path.join(entryDir, "extracted", "package.json"));
  });

  test("is a no-op when the cache root does not exist", async () => {
    const missingRoot = path.join(scratch, "never-created");
    const cache = createTarballCache({
      rootDir: missingRoot,
      maxBytes: 10_000_000,
    });
    await cache.sweepOrphans();
  });

  test("leaves non-tmp siblings of canonical entries alone", async () => {
    const cache = createTarballCache({
      rootDir: scratch,
      maxBytes: 10_000_000,
    });
    const { bytes, integrity } = await packFixtureTarball(scratch, {
      "package.json": JSON.stringify({ name: "foo", version: "1.0.0" }),
    });
    await cache.put(integrity, bytes);
    const handle = await cache.extractTarball(integrity);
    handle.release();
    await cache.sweepOrphans();
    expect(await cache.get(integrity)).not.toBeNull();
  });
});

describe("integrity-encoding rejection", () => {
  // The cache keys entries by the exact integrity string, so it accepts only
  // the canonical `<algorithm>-<standard base64>` form of a known digest.
  // `entryDir` runs the check, and `get` reaches it without first matching
  // bytes against the integrity, as `put` does.
  const canonical = makeBytes("rejection").integrity;
  test.each([
    [
      "a base64url payload",
      `sha512-${"A".repeat(86)}_-`,
      /not standard base64/,
    ],
    ["an options suffix", `${canonical}?foo`, /not standard base64/],
    [
      "an unpadded payload",
      canonical.replace(/=+$/, ""),
      /not canonical base64/,
    ],
    [
      "a payload of the wrong length",
      `sha512-${"A".repeat(43)}=`,
      /decodes to 32 bytes; sha512 digests are 64 bytes/,
    ],
    ["an unsupported algorithm", `md5-${"A".repeat(22)}==`, /not supported/],
  ])("operations refuse %s", async (_label, integrity, reason) => {
    const cache = createTarballCache({ rootDir: scratch, maxBytes: 10_000 });
    let caught: unknown;
    try {
      await cache.get(integrity);
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(Error);
    if (caught instanceof Error) {
      expect(caught.message).toMatch(reason);
    }
  });
});
