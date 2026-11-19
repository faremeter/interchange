import { afterEach, expect, setSystemTime, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";
import { configureSync, getConfig } from "@intx/log";
import { RefNotDurableError, writeRefDurably } from "./commit-helpers";
import { initRepo } from "./init";
import { createDurableObjectWrites } from "./loose-objects";
import { initAgentRepo } from "./node";
import { createNodeStorageRuntime } from "./node-runtime";
import { normalizeRuntime, type NormalizedStorageRuntime } from "./runtime";
import {
  holdSyncRecord,
  SYNC_RECORDS_MAX,
  syncObjectsAndRefs,
} from "./sync-record";
import { recordingRuntime, treeOf } from "./sync.test-helpers";

const tempDirs: string[] = [];

async function tempDir(): Promise<string> {
  const d = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "interchange-test-"),
  );
  tempDirs.push(d);
  return d;
}

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((d) => fs.promises.rm(d, { recursive: true, force: true })),
  );
});

test("the first sync of a repository in a process syncs every object directory, then every ref", async () => {
  const dir = await tempDir();
  await initAgentRepo(dir);
  await writeRefDurably(
    normalizeRuntime(createNodeStorageRuntime()),
    dir,
    "refs/heads/events",
    "e".repeat(40),
  );
  const { runtime, steps } = recordingRuntime(dir);

  await syncObjectsAndRefs(runtime, dir);

  const objects = path.join(".git", "objects");
  const refs = await treeOf(dir, path.join(dir, ".git", "refs"));
  expect(refs).toContain(path.join(".git", "refs", "heads", "events"));
  const lastObjectSync = steps.lastIndexOf(`sync ${objects}`);
  expect(steps.slice(0, lastObjectSync)).toContain(
    `sync ${path.join(objects, "pack")}`,
  );
  expect(steps.slice(lastObjectSync + 1).sort()).toEqual(
    refs.map((entry) => `sync ${entry}`).sort(),
  );

  steps.length = 0;
  await syncObjectsAndRefs(runtime, dir);
  expect(steps).toEqual([]);
});

test("a ref write that lands but cannot sync leaves the next sync to sync every ref, and no object directory", async () => {
  const dir = await tempDir();
  await initAgentRepo(dir);
  const { runtime, steps, failing } = recordingRuntime(dir);
  await syncObjectsAndRefs(runtime, dir);
  const heads = path.join(".git", "refs", "heads");

  failing.sync = (p) => p === path.join(dir, heads);
  await expect(
    writeRefDurably(runtime, dir, "refs/heads/events", "e".repeat(40)),
  ).rejects.toBeInstanceOf(RefNotDurableError);
  failing.sync = () => false;

  steps.length = 0;
  await syncObjectsAndRefs(runtime, dir);
  expect(steps).toContain(`sync ${path.join(heads, "events")}`);
  expect(steps).toContain(`sync ${heads}`);
  expect(steps).not.toContain(`sync ${path.join(".git", "objects", "pack")}`);
});

test("after a failed sync, or once the repository is built again, the next sync lists the object directories again", async () => {
  const dir = await tempDir();
  await initAgentRepo(dir);
  const { runtime, steps } = recordingRuntime(dir);
  await syncObjectsAndRefs(runtime, dir);
  const packSync = `sync ${path.join(".git", "objects", "pack")}`;
  const dropWrite = async (text: string) => {
    const durable = createDurableObjectWrites(runtime, dir, () => false);
    return git.writeBlob({
      fs: durable.fs,
      dir,
      blob: new TextEncoder().encode(text),
    });
  };
  const objects = path.join(dir, ".git", "objects");

  const dropped = await dropWrite("its commit failed validation");
  await fs.promises.rm(path.join(objects, dropped.slice(0, 2)), {
    recursive: true,
  });
  await expect(syncObjectsAndRefs(runtime, dir)).rejects.toThrow(/ENOENT/);
  steps.length = 0;
  await syncObjectsAndRefs(runtime, dir);
  expect(steps).toContain(packSync);

  await dropWrite("dropped before the repository was removed");
  await fs.promises.rm(path.join(dir, ".git"), { recursive: true });
  await initRepo(runtime, dir);
  steps.length = 0;
  await syncObjectsAndRefs(runtime, dir);
  expect(steps).toContain(packSync);
});

// A runtime that records the paths it syncs without syncing them, and
// `count` repositories that hold only empty `objects/` and `refs/`. A sync
// of such a repository only lists those two, so the runtime lists them from
// memory: the cap takes tens of thousands of repositories.
async function manyRepos(count: number) {
  const root = await tempDir();
  const synced: string[] = [];
  const repos = Array.from({ length: count }, (_, i) =>
    path.join(root, `r${String(i)}`),
  );
  const empty = new Set(
    repos.flatMap((repo) =>
      ["objects", "refs"].map((sub) => path.join(repo, ".git", sub)),
    ),
  );
  const base = normalizeRuntime({
    ...createNodeStorageRuntime(),
    sync: async (p) => {
      synced.push(p);
    },
  });
  const runtime: NormalizedStorageRuntime = {
    ...base,
    fs: {
      ...base.fs,
      readdir: async (dir) => (empty.has(dir) ? [] : base.fs.readdir(dir)),
    },
  };
  const fullSync = (repo: string) =>
    ["objects", "refs"].map((sub) => path.join(repo, ".git", sub));
  return { runtime, synced, repos, fullSync };
}

test("past the cap the record drops the repository used least recently, and never one a caller holds", async () => {
  const { runtime, synced, repos, fullSync } = await manyRepos(
    SYNC_RECORDS_MAX + 1,
  );
  const [held, used, oldest] = repos;
  if (held === undefined || used === undefined || oldest === undefined) {
    throw new Error("expected at least 3 repos");
  }
  await syncObjectsAndRefs(runtime, held);
  const release = holdSyncRecord(runtime, held);
  try {
    await syncObjectsAndRefs(runtime, used);
    await syncObjectsAndRefs(runtime, oldest);
    // Used again, so it is no longer the one used least recently.
    await syncObjectsAndRefs(runtime, used);
    for (const repo of repos.slice(3)) await syncObjectsAndRefs(runtime, repo);

    synced.length = 0;
    await syncObjectsAndRefs(runtime, held);
    await syncObjectsAndRefs(runtime, used);
    expect(synced).toEqual([]);
    await syncObjectsAndRefs(runtime, oldest);
    expect(synced).toEqual(fullSync(oldest));
  } finally {
    release();
  }
});

test("once holds that kept the record past the cap are released, it comes back down to the cap", async () => {
  const { runtime, synced, repos, fullSync } = await manyRepos(
    SYNC_RECORDS_MAX + 2,
  );
  const releases: (() => void)[] = [];
  for (const repo of repos.slice(0, SYNC_RECORDS_MAX + 1)) {
    await syncObjectsAndRefs(runtime, repo);
    releases.push(holdSyncRecord(runtime, repo));
  }
  for (const release of releases) release();
  const [, second] = repos;
  const last = repos.at(-1);
  if (second === undefined || last === undefined)
    throw new Error("expected at least 2 repos");

  await syncObjectsAndRefs(runtime, last);
  synced.length = 0;
  await syncObjectsAndRefs(runtime, second);
  expect(synced).toEqual(fullSync(second));
});

test("the records the cap drops are reported once, with how many were dropped", async () => {
  const { runtime, repos } = await manyRepos(SYNC_RECORDS_MAX + 3);
  const saved = getConfig();
  if (saved === null) throw new Error("logging is not configured");
  const warnings: string[] = [];
  configureSync({
    reset: true,
    sinks: {
      capture: (record) => {
        warnings.push(record.message.join(""));
      },
    },
    loggers: [
      {
        category: ["storage-isogit", "sync-record"],
        lowestLevel: "warning",
        sinks: ["capture"],
      },
      {
        category: ["logtape", "meta"],
        lowestLevel: "warning",
        sinks: ["capture"],
      },
    ],
  });
  // The clock stands still, so the drops fall in one reporting interval
  // however long the syncs take.
  setSystemTime(Date.now());
  try {
    for (const repo of repos) await syncObjectsAndRefs(runtime, repo);
  } finally {
    setSystemTime();
    configureSync({ reset: true, ...saved });
  }

  // The first drop is reported at once; the next two wait for the interval
  // to end.
  expect(warnings).toEqual([
    `Sync records dropped past the cap of ${String(SYNC_RECORDS_MAX)} repositories since the last report: 1; the next write to each of those repositories syncs every object directory and ref again`,
  ]);
});
