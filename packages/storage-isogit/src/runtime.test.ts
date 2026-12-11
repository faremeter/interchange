import { afterEach, describe, expect, test } from "bun:test";
import { emptyCycleRecord } from "@intx/types/cycle-record";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import git, { type CallbackFsClient, type FsClient } from "isomorphic-git";
import { createIsogitStorage } from "./index";
import { createNodeStorageRuntime } from "./node-runtime";
import {
  normalizeRuntime,
  pathExists,
  syncPaths,
  type StorageRuntime,
} from "./runtime";

const tempDirs: string[] = [];

async function tempDir(): Promise<string> {
  const dir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "isogit-runtime-"),
  );
  tempDirs.push(dir);
  return dir;
}

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((dir) => fs.promises.rm(dir, { recursive: true, force: true })),
  );
});

function callbackFs(): CallbackFsClient {
  return {
    readFile: fs.readFile.bind(fs),
    writeFile: fs.writeFile.bind(fs),
    unlink: fs.unlink.bind(fs),
    readdir: fs.readdir.bind(fs),
    mkdir: fs.mkdir.bind(fs),
    rmdir: fs.rmdir.bind(fs),
    stat: fs.stat.bind(fs),
    lstat: fs.lstat.bind(fs),
    readlink: fs.readlink.bind(fs),
    symlink: fs.symlink.bind(fs),
    chmod: fs.chmod.bind(fs),
  };
}

function runtimeWith(fsClient: FsClient): StorageRuntime {
  return {
    fs: fsClient,
    path,
    rename: (oldPath, newPath) => fs.promises.rename(oldPath, newPath),
  };
}

describe("normalizeRuntime", () => {
  test("normalizes promise filesystem operations", async () => {
    const dir = await tempDir();
    const runtime = normalizeRuntime(createNodeStorageRuntime());
    const nested = path.join(dir, "one", "two");
    const filepath = path.join(nested, "value.txt");

    await runtime.fs.mkdir(nested, { recursive: true });
    await runtime.fs.writeFile(filepath, "promise client");

    expect(await runtime.fs.readTextFile(filepath)).toBe("promise client");
    await runtime.fs.remove(path.join(dir, "one"), {
      force: true,
      recursive: true,
    });
    await expect(runtime.fs.stat(filepath)).rejects.toMatchObject({
      code: "ENOENT",
    });
  });

  test("normalizes callback filesystem operations", async () => {
    const dir = await tempDir();
    const runtime = normalizeRuntime(runtimeWith(callbackFs()));
    const filepath = path.join(dir, "callback.txt");

    await runtime.fs.writeFile(filepath, "callback client");

    expect(await runtime.fs.readTextFile(filepath)).toBe("callback client");
  });

  test("preserves errors returned by the filesystem", async () => {
    const expected = Object.assign(new Error("permission denied"), {
      code: "EACCES",
    });
    const fsClient = callbackFs();
    fsClient.readFile = (
      _filepath: unknown,
      callback: (cause: unknown) => void,
    ) => {
      callback(expected);
    };
    const runtime = normalizeRuntime(runtimeWith(fsClient));

    await expect(runtime.fs.readFile("unreadable")).rejects.toBe(expected);
  });

  test("routes atomic rename through the host runtime", async () => {
    const calls: [string, string][] = [];
    const host = createNodeStorageRuntime();
    const runtime = normalizeRuntime({
      ...host,
      rename: (oldPath, newPath) => {
        calls.push([oldPath, newPath]);
        return Promise.resolve();
      },
    });

    await runtime.fs.rename("staging.pack", "final.pack");

    expect(calls).toEqual([["staging.pack", "final.pack"]]);
  });
});

describe("forced remove", () => {
  // A concurrent remover takes each entry right after the walk lstats it.
  function racingRuntime(): StorageRuntime {
    return runtimeWith({
      promises: {
        ...fs.promises,
        lstat: async (target: string) => {
          const stat = await fs.promises.lstat(target);
          await fs.promises.rm(target, { recursive: true });
          return stat;
        },
      },
    });
  }

  test("counts a file a concurrent remover took as removed", async () => {
    const dir = await tempDir();
    const file = path.join(dir, "record.json");
    await fs.promises.writeFile(file, "x");
    const runtime = normalizeRuntime(racingRuntime());

    await runtime.fs.remove(file, { force: true });

    expect(fs.existsSync(file)).toBe(false);
  });

  test("counts a tree a concurrent remover took as removed", async () => {
    const dir = await tempDir();
    await fs.promises.mkdir(path.join(dir, "tree"));
    await fs.promises.writeFile(path.join(dir, "tree", "f"), "x");
    const runtime = normalizeRuntime(racingRuntime());

    await runtime.fs.remove(path.join(dir, "tree"), {
      recursive: true,
      force: true,
    });

    expect(fs.existsSync(path.join(dir, "tree"))).toBe(false);
  });

  test("removes a tree through the runtime's removeTree when it has one", async () => {
    const dir = await tempDir();
    await fs.promises.mkdir(path.join(dir, "tree", "deep"), {
      recursive: true,
    });
    await fs.promises.writeFile(path.join(dir, "tree", "deep", "f"), "x");
    const removed: unknown[][] = [];
    let lstats = 0;
    const runtime = normalizeRuntime({
      ...runtimeWith({
        promises: {
          ...fs.promises,
          lstat: (target: string) => {
            lstats += 1;
            return fs.promises.lstat(target);
          },
        },
      }),
      removeTree: (target, options) => {
        removed.push([target, options]);
        return fs.promises.rm(target, { recursive: true, ...options });
      },
    });

    await runtime.fs.remove(path.join(dir, "tree"), {
      recursive: true,
      force: true,
    });

    expect(fs.existsSync(path.join(dir, "tree"))).toBe(false);
    expect(removed).toEqual([[path.join(dir, "tree"), { force: true }]]);
    expect(lstats).toBe(0);
  });

  // A runtime that maps paths but spreads Node's client would carry Node's
  // `rm`, which knows nothing of the mapping.
  test("never calls an rm the client happens to carry", async () => {
    const dir = await tempDir();
    await fs.promises.mkdir(path.join(dir, "tree"));
    await fs.promises.writeFile(path.join(dir, "tree", "f"), "x");
    let rms = 0;
    const promises = {
      ...fs.promises,
      rm: () => {
        rms += 1;
        return Promise.reject(new Error("not the runtime's"));
      },
    };
    const runtime = normalizeRuntime(runtimeWith({ promises }));

    await runtime.fs.remove(path.join(dir, "tree"), {
      recursive: true,
      force: true,
    });

    expect(fs.existsSync(path.join(dir, "tree"))).toBe(false);
    expect(rms).toBe(0);
  });

  // A concurrent remover takes the nested file right after the walk lstats it.
  function nestedRace(nested: string): StorageRuntime {
    return runtimeWith({
      promises: {
        ...fs.promises,
        lstat: async (target: string) => {
          const stat = await fs.promises.lstat(target);
          if (target === nested) await fs.promises.unlink(target);
          return stat;
        },
      },
    });
  }

  test("counts a nested entry a concurrent remover took as removed", async () => {
    const dir = await tempDir();
    const tree = path.join(dir, "tree");
    const nested = path.join(tree, "sub", "f");
    await fs.promises.mkdir(path.dirname(nested), { recursive: true });
    await fs.promises.writeFile(nested, "x");
    const runtime = normalizeRuntime(nestedRace(nested));

    await runtime.fs.remove(tree, { recursive: true, force: true });

    expect(fs.existsSync(tree)).toBe(false);
  });

  test("still reports a nested entry a concurrent remover took without force", async () => {
    const dir = await tempDir();
    const tree = path.join(dir, "tree");
    const nested = path.join(tree, "sub", "f");
    await fs.promises.mkdir(path.dirname(nested), { recursive: true });
    await fs.promises.writeFile(nested, "x");
    const runtime = normalizeRuntime(nestedRace(nested));

    await expect(
      runtime.fs.remove(tree, { recursive: true }),
    ).rejects.toMatchObject({ code: "ENOENT" });
  });

  test("still reports a missing entry without force", async () => {
    const dir = await tempDir();
    const file = path.join(dir, "record.json");
    await fs.promises.writeFile(file, "x");
    const runtime = normalizeRuntime(racingRuntime());

    await expect(runtime.fs.remove(file)).rejects.toMatchObject({
      code: "ENOENT",
    });
  });
});

describe("writeFileDurable", () => {
  test("uses the runtime's own durable write", async () => {
    const written: string[] = [];
    const runtime = normalizeRuntime({
      ...runtimeWith(fs),
      writeFileDurable: (filepath) => {
        written.push(filepath);
        return Promise.resolve();
      },
    });

    await runtime.writeFileDurable("/repo/record.json", "x", { mode: 0o600 });

    expect(written).toEqual(["/repo/record.json"]);
  });

  test("writes the file and syncs it on a runtime without its own", async () => {
    const dir = await tempDir();
    const file = path.join(dir, "record.json");
    const synced: string[] = [];
    const runtime = normalizeRuntime({
      ...runtimeWith(fs),
      sync: (target) => {
        synced.push(target);
        return Promise.resolve();
      },
    });

    await runtime.writeFileDurable(file, "x", { mode: 0o600 });

    expect(await fs.promises.readFile(file, "utf8")).toBe("x");
    expect((await fs.promises.stat(file)).mode & 0o777).toBe(0o600);
    expect(synced).toEqual([file]);
  });
});

describe("syncRemovedPath", () => {
  test("syncs the nearest surviving ancestor of a removed path", async () => {
    const dir = await tempDir();
    const synced: string[] = [];
    const node = createNodeStorageRuntime();
    const runtime = normalizeRuntime({
      ...node,
      sync: async (target) => {
        await fs.promises.stat(target);
        synced.push(target);
      },
    });

    await runtime.syncRemovedPath(path.join(dir, "removed", "tree", "file"));

    expect(synced).toEqual([dir]);
  });

  test("propagates a directory sync failure other than a missing directory", async () => {
    const runtime = normalizeRuntime({
      ...runtimeWith(fs),
      sync: () =>
        Promise.reject(Object.assign(new Error("io"), { code: "EIO" })),
    });

    await expect(runtime.syncRemovedPath("/repo/file")).rejects.toThrow("io");
  });

  test("does nothing on a runtime without sync", async () => {
    const runtime = normalizeRuntime(runtimeWith(fs));

    await runtime.syncRemovedPath("/missing/tree/file");
  });

  test("propagates ENOENT after walking every missing ancestor to root", async () => {
    const tried: string[] = [];
    const runtime = normalizeRuntime({
      ...runtimeWith(fs),
      sync: (target) => {
        tried.push(target);
        return Promise.reject(
          Object.assign(new Error(`missing: ${target}`), { code: "ENOENT" }),
        );
      },
    });

    await expect(
      runtime.syncRemovedPath("/missing/tree/file"),
    ).rejects.toMatchObject({ code: "ENOENT" });
    expect(tried).toEqual(["/missing/tree", "/missing", "/"]);
  });

  test("walks relative paths up to '.' and stops there when every ancestor is missing", async () => {
    const tried: string[] = [];
    const runtime = normalizeRuntime({
      ...runtimeWith(fs),
      sync: (target) => {
        tried.push(target);
        return Promise.reject(
          Object.assign(new Error(`missing: ${target}`), { code: "ENOENT" }),
        );
      },
    });

    await expect(
      runtime.syncRemovedPath("relative/tree/file"),
    ).rejects.toMatchObject({ code: "ENOENT" });
    expect(tried).toEqual(["relative/tree", "relative", "."]);
  });
});

test("storage flushes after completed mutation boundaries", async () => {
  const dir = await tempDir();
  let flushes = 0;
  const storage = createIsogitStorage({
    ...createNodeStorageRuntime(),
    flush: () => {
      flushes += 1;
      return Promise.resolve();
    },
  });

  await storage.initAgentRepo(dir);
  await storage.createAndSwitchBranch(dir, "flush-test");

  expect(flushes).toBe(3);

  await fs.promises.rm(path.join(dir, "state"), { recursive: true });
  await storage.initAgentRepo(dir);

  expect(flushes).toBe(4);
  await expect(fs.promises.stat(path.join(dir, "state"))).resolves.toBeTruthy();
});

test("flushes commit objects and the published branch ref exactly once", async () => {
  const dir = await tempDir();
  const refPath = path.join(dir, ".git", "refs", "heads", "main");
  const observedRefs: (string | null)[] = [];
  const storage = createIsogitStorage({
    ...createNodeStorageRuntime(),
    flush: async () => {
      const ref = await fs.promises.readFile(refPath, "utf8").catch(() => null);
      observedRefs.push(ref?.trim() ?? null);
    },
  });
  const store = await storage.createIsogitStore(dir);
  const initialRef = (await fs.promises.readFile(refPath, "utf8")).trim();
  observedRefs.length = 0;

  await store.writeTurns([
    {
      role: "user",
      content: [{ type: "text", text: "durable before publication" }],
      timestamp: 1,
    },
  ]);
  const committed = await store.commit({
    message: "durable commit",
    cycle: emptyCycleRecord(),
  });

  expect(observedRefs).toEqual([initialRef, committed.hash]);
});

test("flushes a new branch before publishing it through HEAD", async () => {
  const dir = await tempDir();
  const headPath = path.join(dir, ".git", "HEAD");
  const branchPath = path.join(dir, ".git", "refs", "heads", "durable-branch");
  const observations: { branchExists: boolean; head: string }[] = [];
  const storage = createIsogitStorage({
    ...createNodeStorageRuntime(),
    flush: async () => {
      const [head, branchExists] = await Promise.all([
        fs.promises.readFile(headPath, "utf8"),
        fs.promises
          .stat(branchPath)
          .then(() => true)
          .catch(() => false),
      ]);
      observations.push({ branchExists, head: head.trim() });
    },
  });

  await storage.initAgentRepo(dir);
  observations.length = 0;
  await storage.createAndSwitchBranch(dir, "durable-branch");

  expect(observations).toEqual([
    { branchExists: true, head: "ref: refs/heads/main" },
    { branchExists: true, head: "ref: refs/heads/durable-branch" },
  ]);
});

test.each(["add", "commit"] as const)(
  "git %s rejects an index it fails to read instead of reading it as empty",
  async (operation) => {
    const dir = await tempDir();
    const indexPath = path.join(dir, ".git", "index");
    let armed = false;
    const runtime = runtimeWith({
      promises: {
        ...fs.promises,
        async readFile(...args: Parameters<typeof fs.promises.readFile>) {
          if (armed && args[0] === indexPath) {
            throw Object.assign(new Error("injected index read failure"), {
              code: "EIO",
            });
          }
          return fs.promises.readFile(...args);
        },
      },
    });
    const store = await createIsogitStorage(runtime).createIsogitStore(dir);
    await store.writeBlob("output", new Uint8Array([1]));
    const head = (
      await store.commit({
        message: "Committed output",
        cycle: emptyCycleRecord(),
      })
    ).hash;
    await fs.promises.writeFile(path.join(dir, "turns.jsonl"), "");
    const indexBefore = await fs.promises.readFile(indexPath);
    const gitFs = normalizeRuntime(runtime).fs.git;

    armed = true;
    await expect(
      operation === "add"
        ? git.add({ fs: gitFs, dir, filepath: "turns.jsonl" })
        : git.commit({
            fs: gitFs,
            dir,
            message: "Checkpoint",
            author: { name: "test", email: "test@example.com" },
          }),
    ).rejects.toThrow("injected index read failure");
    armed = false;
    expect(await fs.promises.readFile(indexPath)).toEqual(indexBefore);
    expect(await git.resolveRef({ fs, dir, ref: "HEAD" })).toBe(head);
  },
);

test("checkpoints and their rollback run through a callback filesystem client", async () => {
  const dir = await tempDir();
  let fail = false;
  const storage = createIsogitStorage({
    ...runtimeWith(callbackFs()),
    async flush() {
      if (!fail) return;
      fail = false;
      throw new Error("injected checkpoint flush failure");
    },
  });
  const store = await storage.createIsogitStore(dir);
  await store.writeBlob("first", new Uint8Array([1]));
  const first = await store.commit({
    message: "First checkpoint",
    cycle: emptyCycleRecord(),
  });
  await store.writeBlob("second", new Uint8Array([2]));

  fail = true;
  await expect(
    store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
  ).rejects.toThrow("injected checkpoint flush failure");
  const retried = await store.commit({
    message: "Retry checkpoint",
    cycle: emptyCycleRecord(),
  });
  expect(retried.parentHash).toBe(first.hash);
  expect(await git.listFiles({ fs, dir, ref: retried.hash })).toEqual([
    ".gitignore",
    "cycle.json",
    "tool-output/first",
    "tool-output/second",
  ]);
});

// A path that cannot be checked is not known to be missing.
test("pathExists answers false only for a missing path, and throws any other failure", async () => {
  const denied = Object.assign(new Error("permission denied"), {
    code: "EACCES",
  });
  const fsClient = callbackFs();
  fsClient.lstat = (
    filepath: string,
    callback: (cause: unknown, stats?: fs.Stats) => void,
  ) => {
    if (filepath === "denied") callback(denied);
    else fs.lstat(filepath, callback);
  };
  const runtime = normalizeRuntime(runtimeWith(fsClient));
  const dir = await tempDir();

  expect(await pathExists(runtime, dir)).toBe(true);
  expect(await pathExists(runtime, path.join(dir, "missing"))).toBe(false);
  await expect(pathExists(runtime, "denied")).rejects.toBe(denied);
});

describe("syncPaths", () => {
  const withSync = (sync: (p: string) => Promise<void>) =>
    normalizeRuntime({ ...createNodeStorageRuntime(), sync });
  const paths = Array.from({ length: 40 }, (_, i) => `p${String(i)}`);

  test("syncs every path, at most 16 at once", async () => {
    let running = 0;
    let most = 0;
    const synced: string[] = [];
    await syncPaths(
      withSync(async (p) => {
        running += 1;
        most = Math.max(most, running);
        await Promise.resolve();
        running -= 1;
        synced.push(p);
      }),
      paths,
    );
    expect(most).toBe(16);
    expect(synced.sort()).toEqual([...paths].sort());
  });

  test("after a failure it starts no more, and throws once the running syncs settle", async () => {
    const started: string[] = [];
    const finished: string[] = [];
    const gate = Promise.withResolvers<undefined>();
    let finishedAtSettle: number | undefined;
    const syncing = syncPaths(
      withSync(async (p) => {
        started.push(p);
        if (p === "p3") throw new Error("sync failed");
        await gate.promise;
        finished.push(p);
      }),
      paths,
    ).finally(() => {
      finishedAtSettle = finished.length;
    });
    expect(started).toHaveLength(16);

    gate.resolve(undefined);
    await expect(syncing).rejects.toThrow("sync failed");
    expect(finishedAtSettle).toBe(15);
    expect(started).toHaveLength(16);
  });
});
