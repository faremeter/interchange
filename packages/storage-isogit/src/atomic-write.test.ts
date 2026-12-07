import { afterEach, describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  removeFileAtomicDurable,
  UncertainFileRemovalError,
  UncertainFileReplacementError,
  writeFileAtomicDurable,
} from "./atomic-write";
import {
  createNodeStorageRuntime,
  syncPathDurable,
  writeFileSynced,
} from "./node-runtime";
import { normalizeRuntime, type StorageRuntime } from "./runtime";

const runtime = normalizeRuntime(createNodeStorageRuntime());

function recordingRuntime(
  calls: string[],
  failSyncOfWrite: (target: string) => boolean = () => false,
): StorageRuntime {
  const node = createNodeStorageRuntime();
  return {
    ...node,
    writeFileDurable: async (target, data, options) => {
      calls.push(`write ${path.basename(target)}`);
      await writeFileSynced(target, data, options);
      if (failSyncOfWrite(target)) throw new Error("sync failed");
    },
    rename: async (from, to) => {
      calls.push(`rename ${path.basename(from)} -> ${path.basename(to)}`);
      await node.rename(from, to);
    },
    sync: async (target) => {
      calls.push(`sync ${path.basename(target)}`);
      await syncPathDurable(target);
    },
  };
}

function syncRecordingRuntime(synced: string[]): StorageRuntime {
  const node = createNodeStorageRuntime();
  return {
    ...node,
    sync: async (target) => {
      synced.push(target);
      await syncPathDurable(target);
    },
  };
}

// `realpath` collapses `..` before it follows a symlink, so compare what the
// paths open instead.
async function sameDirectory(a: string, b: string): Promise<boolean> {
  const [left, right] = await Promise.all([fs.stat(a), fs.stat(b)]);
  return left.dev === right.dev && left.ino === right.ino;
}

const tempDirs: string[] = [];

afterEach(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function makeDir(): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), "atomic-write-"));
  tempDirs.push(dir);
  return dir;
}

async function listNames(dir: string): Promise<string[]> {
  return (await fs.readdir(dir)).sort();
}

describe("writeFileAtomicDurable", () => {
  test("a directory sync failure fails the write and says the file was replaced", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    const failure = new Error("directory sync failed");
    const failingSyncRuntime = normalizeRuntime({
      ...createNodeStorageRuntime(),
      sync: async (target) => {
        if (target === dir) throw failure;
        await syncPathDurable(target);
      },
    });
    const write = writeFileAtomicDurable(failingSyncRuntime, file, "new", {
      mode: 0o600,
    });
    await expect(write).rejects.toThrow(UncertainFileReplacementError);
    await expect(write).rejects.toMatchObject({ cause: failure });
    expect(await fs.readFile(file, "utf8")).toBe("new");
  });

  test("round-trips contents to the target path", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");

    await writeFileAtomicDurable(runtime, file, '{"a":1}', { mode: 0o600 });
    expect(await fs.readFile(file, "utf8")).toBe('{"a":1}');

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("applies mode on the created file", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");

    await writeFileAtomicDurable(runtime, file, "x", { mode: 0o600 });
    const stat = await fs.stat(file);
    expect(stat.mode & 0o777).toBe(0o600);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test.each([
    ["0o200", 0o200],
    ["0o000", 0o000],
  ])("applies mode %s, which denies reading the file", async (_, mode) => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    try {
      await writeFileAtomicDurable(runtime, file, "x", { mode });
      expect((await fs.stat(file)).mode & 0o777).toBe(mode);
      expect(await listNames(dir)).toEqual(["record.json"]);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("re-applies mode when overwriting an existing file", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");

    // Seed a pre-existing file with a laxer mode. A plain in-place
    // overwrite keeps the original mode; the temp+rename path creates a
    // fresh file every write, so the requested mode actually lands.
    await fs.writeFile(file, "old", { mode: 0o644 });
    await writeFileAtomicDurable(runtime, file, "new", { mode: 0o600 });

    expect(await fs.readFile(file, "utf8")).toBe("new");
    const stat = await fs.stat(file);
    expect(stat.mode & 0o777).toBe(0o600);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("leaves no temp orphan after a successful write", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");

    await writeFileAtomicDurable(runtime, file, "x", { mode: 0o600 });
    expect(await listNames(dir)).toEqual(["record.json"]);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("a write that fails before staging leaves the prior file intact", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "old", { mode: 0o600 });

    // Deny writes to the directory so the temp-file creation fails
    // outright. The prior complete record must survive untouched -- an
    // interrupted rotation must never corrupt the sole restore source.
    await fs.chmod(dir, 0o500);
    try {
      await expect(
        writeFileAtomicDurable(runtime, file, "new", { mode: 0o600 }),
      ).rejects.toThrow();
      expect(await fs.readFile(file, "utf8")).toBe("old");
      expect(await listNames(dir)).toEqual(["record.json"]);
    } finally {
      await fs.chmod(dir, 0o700);
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("a write that fails at the rename unlinks its staged temp", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");

    // Occupy the target path with a directory so the rename fails after
    // the temp file has already been staged and fsynced. This exercises
    // the error-path unlink: the staged temp must be removed rather than
    // stranded as an orphan.
    await fs.mkdir(file);
    await expect(
      writeFileAtomicDurable(runtime, file, "new", { mode: 0o600 }),
    ).rejects.toThrow();
    expect(await listNames(dir)).toEqual(["record.json"]);

    await fs.rm(dir, { recursive: true, force: true });
  });
});

describe("atomic durable writes through the runtime's sync", () => {
  test("writes the temp file durably before the rename and syncs the parent after it", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    const calls: string[] = [];
    try {
      await writeFileAtomicDurable(
        normalizeRuntime(recordingRuntime(calls)),
        file,
        "x",
        { mode: 0o600 },
      );

      const tmpName = calls[0]?.replace(/^write /, "") ?? "";
      expect(tmpName.startsWith("record.json.tmp.")).toBe(true);
      expect(calls).toEqual([
        `write ${tmpName}`,
        `rename ${tmpName} -> record.json`,
        `sync ${path.basename(dir)}`,
      ]);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("a failed temp sync skips the rename, keeps the prior file and removes the temp", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "old");
    const calls: string[] = [];
    try {
      await expect(
        writeFileAtomicDurable(
          normalizeRuntime(
            recordingRuntime(calls, (target) => target.includes(".tmp.")),
          ),
          file,
          "new",
          { mode: 0o600 },
        ),
      ).rejects.toThrow("sync failed");

      expect(calls.some((call) => call.startsWith("rename"))).toBe(false);
      expect(await fs.readFile(file, "utf8")).toBe("old");
      expect(await listNames(dir)).toEqual(["record.json"]);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("a write through a symlink and `..` syncs the directory the file landed in", async () => {
    const dir = await makeDir();
    await fs.mkdir(path.join(dir, "real", "inner"), { recursive: true });
    await fs.mkdir(path.join(dir, "elsewhere"));
    await fs.symlink(
      path.join(dir, "real", "inner"),
      path.join(dir, "elsewhere", "link"),
    );
    const synced: string[] = [];
    try {
      await writeFileAtomicDurable(
        normalizeRuntime(syncRecordingRuntime(synced)),
        `${path.join(dir, "elsewhere", "link")}/../record.json`,
        "x",
        { mode: 0o600 },
      );

      expect(
        await fs.readFile(path.join(dir, "real", "record.json"), "utf8"),
      ).toBe("x");
      expect(
        await sameDirectory(synced.at(-1) ?? "", path.join(dir, "real")),
      ).toBe(true);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("a removal through a symlink and `..` syncs the directory the file left", async () => {
    const dir = await makeDir();
    await fs.mkdir(path.join(dir, "real", "inner"), { recursive: true });
    await fs.mkdir(path.join(dir, "elsewhere"));
    await fs.symlink(
      path.join(dir, "real", "inner"),
      path.join(dir, "elsewhere", "link"),
    );
    await fs.writeFile(path.join(dir, "real", "record.json"), "x");
    const synced: string[] = [];
    try {
      await removeFileAtomicDurable(
        normalizeRuntime(syncRecordingRuntime(synced)),
        `${path.join(dir, "elsewhere", "link")}/../record.json`,
      );

      expect(await listNames(path.join(dir, "real"))).toEqual(["inner"]);
      expect(synced).toHaveLength(1);
      expect(await sameDirectory(synced[0] ?? "", path.join(dir, "real"))).toBe(
        true,
      );
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("removing an absent file still syncs its parent", async () => {
    const dir = await makeDir();
    const calls: string[] = [];
    try {
      await removeFileAtomicDurable(
        normalizeRuntime(recordingRuntime(calls)),
        path.join(dir, "gone.json"),
      );

      expect(calls).toEqual([`sync ${path.basename(dir)}`]);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });
});

describe("removeFileAtomicDurable", () => {
  test("retries an unlinked file's failed directory sync before confirming removal", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "record");
    const failure = new Error("directory sync failed");
    let syncAttempts = 0;
    const retryingSyncRuntime = normalizeRuntime({
      ...createNodeStorageRuntime(),
      sync: async (target) => {
        if (target === dir) {
          syncAttempts++;
          if (syncAttempts === 1) throw failure;
        }
        await syncPathDurable(target);
      },
    });
    await expect(
      removeFileAtomicDurable(retryingSyncRuntime, file),
    ).rejects.toMatchObject({
      name: "UncertainFileRemovalError",
      cause: failure,
    });
    expect(await listNames(dir)).toEqual([]);
    await removeFileAtomicDurable(retryingSyncRuntime, file);
    expect(syncAttempts).toBe(2);
  });

  test("a removal syncs the surviving ancestor of an already-removed directory", async () => {
    const dir = await makeDir();
    const parent = path.join(dir, "workflow-runs");
    const removed = path.join(parent, "gone");
    const file = path.join(removed, "record.json");
    const synced: string[] = [];
    const tracingRuntime = normalizeRuntime({
      ...createNodeStorageRuntime(),
      sync: async (target) => {
        synced.push(target);
        await syncPathDurable(target);
      },
    });
    await removeFileAtomicDurable(tracingRuntime, file);
    expect(synced).toEqual([removed, parent, dir]);
  });

  test("a removal does not bypass an unreadable parent directory", async () => {
    const dir = await makeDir();
    const failure = Object.assign(new Error("directory unavailable"), {
      code: "EACCES",
    });
    let syncCalls = 0;
    const unreadableRuntime = normalizeRuntime({
      ...createNodeStorageRuntime(),
      sync: async (target) => {
        syncCalls++;
        if (target === dir) throw failure;
        await syncPathDurable(target);
      },
    });
    await expect(
      removeFileAtomicDurable(unreadableRuntime, path.join(dir, "record.json")),
    ).rejects.toMatchObject({
      name: "UncertainFileRemovalError",
      cause: failure,
    });
    expect(syncCalls).toBe(1);
  });

  // A runtime whose unlink rejects with `failure`, after dropping the file
  // when `dropsFirst` is set, as a runtime that removes the entry before the
  // step that fails does.
  function failingUnlinks(
    failure: Error,
    dropsFirst: boolean,
    lstat: (target: string) => Promise<unknown> = (target) => fs.lstat(target),
  ) {
    return normalizeRuntime({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs,
          lstat,
          unlink: async (target: string) => {
            if (dropsFirst) await fs.unlink(target);
            throw failure;
          },
        },
      },
    });
  }

  test("a removal that failed after the file left view reports it gone", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "x");
    const failure = new Error("body delete failed");

    await expect(
      removeFileAtomicDurable(failingUnlinks(failure, true), file),
    ).rejects.toMatchObject({
      name: "UncertainFileRemovalError",
      cause: failure,
    });
    expect(await listNames(dir)).toEqual([]);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("a removal that failed with the file still in view rethrows its error", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "x");
    const failure = new Error("unlink failed");

    await expect(
      removeFileAtomicDurable(failingUnlinks(failure, false), file),
    ).rejects.toBe(failure);
    expect(await listNames(dir)).toEqual(["record.json"]);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("a failed removal whose outcome cannot be read back rethrows its error", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "x");
    const failure = new Error("body delete failed");
    let lstats = 0;
    // The first lstat is the removal's own look at the entry.
    const lstat = (target: string): Promise<unknown> => {
      lstats += 1;
      if (lstats > 1) {
        return Promise.reject(
          Object.assign(new Error("storage unavailable"), { code: "EIO" }),
        );
      }
      return fs.lstat(target);
    };

    await expect(
      removeFileAtomicDurable(failingUnlinks(failure, true, lstat), file),
    ).rejects.toBe(failure);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("removes an existing file", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    await fs.writeFile(file, "x");

    await removeFileAtomicDurable(runtime, file);
    expect(await listNames(dir)).toEqual([]);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("is a no-op for an already-absent file", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "never-existed.json");

    // Idempotent: removing an absent file completes without throwing, so a
    // re-driven eviction of an already-evicted key is not a fault.
    await removeFileAtomicDurable(runtime, file);
    expect(await listNames(dir)).toEqual([]);

    await fs.rm(dir, { recursive: true, force: true });
  });

  test("leaves sibling files untouched", async () => {
    const dir = await makeDir();
    const target = path.join(dir, "target.json");
    const sibling = path.join(dir, "keep.json");
    await fs.writeFile(target, "gone");
    await fs.writeFile(sibling, "stay");

    await removeFileAtomicDurable(runtime, target);
    expect(await listNames(dir)).toEqual(["keep.json"]);
    expect(await fs.readFile(sibling, "utf8")).toBe("stay");

    await fs.rm(dir, { recursive: true, force: true });
  });
});

describe("atomic durable ops on a flush-bearing runtime", () => {
  test("writeFileAtomicDurable flushes after rename and parent sync, and wraps flush failure", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    const calls: string[] = [];
    const base = recordingRuntime(calls);
    const flushRuntimeObj = normalizeRuntime({
      ...base,
      flush: async () => {
        calls.push("flush");
      },
    });
    try {
      await writeFileAtomicDurable(flushRuntimeObj, file, "v1", {
        mode: 0o600,
      });
      const tmpName = calls[0]?.replace(/^write /, "") ?? "";
      expect(calls).toEqual([
        `write ${tmpName}`,
        `rename ${tmpName} -> record.json`,
        `sync ${path.basename(dir)}`,
        "flush",
      ]);

      const flushFailure = new Error("flush failed");
      const failingFlush = normalizeRuntime({
        ...createNodeStorageRuntime(),
        flush: async () => {
          throw flushFailure;
        },
      });
      const write = writeFileAtomicDurable(failingFlush, file, "v2", {
        mode: 0o600,
      });
      await expect(write).rejects.toThrow(UncertainFileReplacementError);
      await expect(write).rejects.toMatchObject({ cause: flushFailure });
      expect(await fs.readFile(file, "utf8")).toBe("v2");
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });

  test("removeFileAtomicDurable flushes after unlink and parent sync, and wraps flush failure", async () => {
    const dir = await makeDir();
    const file = path.join(dir, "record.json");
    const calls: string[] = [];
    const node = createNodeStorageRuntime();
    const flushRuntimeObj = normalizeRuntime({
      ...node,
      fs: {
        promises: {
          ...fs,
          unlink: async (target: string) => {
            calls.push(`unlink ${path.basename(target)}`);
            await fs.unlink(target);
          },
        },
      },
      sync: async (target) => {
        calls.push(`sync ${path.basename(target)}`);
        await syncPathDurable(target);
      },
      flush: async () => {
        calls.push("flush");
      },
    });
    try {
      await fs.writeFile(file, "v1");
      await removeFileAtomicDurable(flushRuntimeObj, file);
      expect(calls).toEqual([
        "unlink record.json",
        `sync ${path.basename(dir)}`,
        "flush",
      ]);

      await fs.writeFile(file, "v2");
      const flushFailure = new Error("flush failed");
      const failingFlush = normalizeRuntime({
        ...node,
        flush: async () => {
          throw flushFailure;
        },
      });
      const removal = removeFileAtomicDurable(failingFlush, file);
      await expect(removal).rejects.toThrow(UncertainFileRemovalError);
      await expect(removal).rejects.toMatchObject({ cause: flushFailure });
      expect(await listNames(dir)).toEqual([]);
    } finally {
      await fs.rm(dir, { recursive: true, force: true });
    }
  });
});
