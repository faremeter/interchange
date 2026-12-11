import { describe, test, expect, afterEach } from "bun:test";
import { CycleRecord, emptyCycleRecord } from "@intx/types/cycle-record";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";
import {
  createIsogitStorage,
  createIsogitStore,
  currentBranch,
  createAndSwitchBranch,
  switchBranch,
  listBranches,
  logHistory,
} from "./node";
import { createNodeStorageRuntime } from "./node-runtime";
import { base64Encode } from "@intx/types";
import { IsogitStore } from "./node";
import { collectReachableObjects, initAgentRepo } from "./node";
import { ConversationTurn } from "@intx/types/conversation";
import type { TokenUsage } from "@intx/types/conversation";
import type { ContextStore } from "@intx/types/context-store";
import type { PendingOperation } from "@intx/types/reactor";
import type { TransformRecord } from "@intx/types/context-strategy";
import type { AuditRecord, ErrorRecord } from "@intx/types/audit";

const ZERO_USAGE: TokenUsage = {
  input: 0,
  output: 0,
  cacheRead: 0,
  cacheWrite: 0,
  thinking: 0,
};

async function makeTempDir(): Promise<string> {
  return fs.promises.mkdtemp(path.join(os.tmpdir(), "interchange-test-"));
}

const tempDirs: string[] = [];

async function tempDir(): Promise<string> {
  const d = await makeTempDir();
  tempDirs.push(d);
  return d;
}

async function readTurnsAt(
  dir: string,
  oid: string,
): Promise<ConversationTurn[]> {
  let blob: Uint8Array;
  try {
    ({ blob } = await git.readBlob({ fs, dir, oid, filepath: "turns.jsonl" }));
  } catch (cause) {
    if (
      cause instanceof Error &&
      "code" in cause &&
      cause.code === "NotFoundError"
    ) {
      return [];
    }
    throw cause;
  }
  const lines = new TextDecoder()
    .decode(blob)
    .split("\n")
    .filter((line) => line.length > 0)
    .map((line): unknown => JSON.parse(line));
  return ConversationTurn.array().assert(lines);
}

async function writeCycleFiles(store: ContextStore): Promise<void> {
  await store.writeTurns([]);
  await store.writeMetadata({ pendingOperations: [], tokenUsage: ZERO_USAGE });
}

function countIndexWrites(dir: string, beforeIndexWrite?: () => Promise<void>) {
  const indexPath = path.join(dir, ".git", "index");
  const counter = {
    writes: 0,
    async writeFile(...args: Parameters<typeof fs.promises.writeFile>) {
      if (typeof args[0] === "string" && path.resolve(args[0]) === indexPath) {
        counter.writes += 1;
        await beforeIndexWrite?.();
      }
      await fs.promises.writeFile(...args);
    },
  };
  return counter;
}

// A same-sized overwrite in place keeps every other stat, so only the bytes
// can tell the two writes apart.
function createFixedStatFs(filepath: string) {
  return {
    promises: {
      ...fs.promises,
      async lstat(target: string) {
        const stats = await fs.promises.lstat(target);
        if (path.resolve(target) === filepath) {
          stats.mtimeMs = 0;
          stats.ctimeMs = 0;
          stats.mtime = new Date(0);
          stats.ctime = new Date(0);
        }
        return stats;
      },
    },
  };
}

function withFailingFlush(
  fail: (flushCount: number) => Promise<void> | void,
): ReturnType<typeof createIsogitStorage> {
  const runtime = createNodeStorageRuntime();
  let flushCount = 0;
  return createIsogitStorage({
    ...runtime,
    async flush() {
      flushCount += 1;
      await fail(flushCount);
    },
  });
}

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((d) => fs.promises.rm(d, { recursive: true, force: true })),
  );
});

describe("createIsogitStore", () => {
  test("initializes a new agent repo and returns a usable store", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    const { turns, pendingOperations, tokenUsage } = await store.load();

    expect(turns).toEqual([]);
    expect(pendingOperations).toEqual([]);
    expect(tokenUsage).toEqual(ZERO_USAGE);
  });

  test("is idempotent — calling twice returns a working store", async () => {
    const dir = await tempDir();
    await createIsogitStore(dir);
    const store = await createIsogitStore(dir);
    const { turns } = await store.load();
    expect(turns).toEqual([]);
  });

  test("checkpoints a repository whose initial commit never landed", async () => {
    const dir = await tempDir();
    await git.init({ fs, dir, defaultBranch: "main" });
    const store = await createIsogitStore(dir);
    const turns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "first" }],
        timestamp: 1,
      },
    ];
    await store.writeTurns(turns);
    await store.writeBlob("spill", new Uint8Array([1]));

    const checkpoint = await store.commit({
      message: "First checkpoint",
      cycle: emptyCycleRecord(),
    });
    expect(await readTurnsAt(dir, checkpoint.hash)).toEqual(turns);
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: checkpoint.hash,
      filepath: "tool-output/spill",
    });
    expect(Array.from(blob)).toEqual([1]);
  });

  test.each(["no index", "staged index", "published ref"] as const)(
    "recovers a failed first checkpoint with %s",
    async (state) => {
      const dir = await tempDir();
      await git.init({ fs, dir, defaultBranch: "main" });
      let armedFlushes = 0;
      let armed = false;
      const storage = withFailingFlush(() => {
        if (!armed) return;
        armedFlushes += 1;
        if (armedFlushes !== (state === "published ref" ? 2 : 1)) return;
        armed = false;
        throw new Error("injected first checkpoint flush failure");
      });
      const store = await storage.createIsogitStore(dir);
      await store.writeTurns([]);
      await store.writeBlob("spill", new Uint8Array([1]));
      if (state === "staged index") {
        await git.add({ fs, dir, filepath: ["turns.jsonl", "tool-output"] });
      }

      armed = true;
      await expect(
        store.commit({
          message: "First checkpoint",
          cycle: emptyCycleRecord(),
        }),
      ).rejects.toThrow("injected first checkpoint flush failure");
      expect(armed).toBe(false);
      if (state === "published ref") {
        const head = await git.resolveRef({ fs, dir, ref: "HEAD" });
        expect(await readTurnsAt(dir, head)).toEqual([]);
        expect(await git.listFiles({ fs, dir })).toEqual([
          "cycle.json",
          "tool-output/spill",
          "turns.jsonl",
        ]);
      } else {
        await expect(
          git.resolveRef({ fs, dir, ref: "HEAD" }),
        ).rejects.toMatchObject({
          code: "NotFoundError",
        });
        expect(await git.listFiles({ fs, dir })).toEqual([]);
      }

      const retried = await store.commit({
        message: "Retry first checkpoint",
        cycle: emptyCycleRecord(),
      });
      expect(await readTurnsAt(dir, retried.hash)).toEqual([]);
      const { blob } = await git.readBlob({
        fs,
        dir,
        oid: retried.hash,
        filepath: "tool-output/spill",
      });
      expect(Array.from(blob)).toEqual([1]);
    },
  );
});

describe("save and load round-trip", () => {
  test("messages survive a commit/load cycle", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const messages: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "Hello" }],
        timestamp: 1000,
      },
      {
        role: "assistant",
        content: [{ type: "text", text: "Hi there" }],
        model: "test-model",
        timestamp: 2000,
      },
    ];

    await store.writeTurns(messages);

    await store.commit({
      message: "first checkpoint",
      cycle: emptyCycleRecord(),
    });
    const { turns: loaded } = await store.load();

    expect(loaded).toEqual(messages);
  });

  test("multiple commits accumulate correctly", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const first: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "step 1" }],
        timestamp: 1000,
      },
    ];
    const second: ConversationTurn[] = [
      ...first,
      {
        role: "assistant",
        content: [{ type: "text", text: "step 2" }],
        model: "m",
        timestamp: 2000,
      },
    ];

    await store.writeTurns(first);

    await store.commit({ message: "step 1", cycle: emptyCycleRecord() });
    await store.writeTurns(second);

    await store.commit({ message: "step 2", cycle: emptyCycleRecord() });

    const { turns } = await store.load();
    expect(turns).toEqual(second);
  });
});

describe("checkpoint creates commit", () => {
  test("commit returns a ContextCommit with correct metadata", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([]);

    const commitResult = await store.commit({
      message: "named checkpoint",
      cycle: emptyCycleRecord(),
    });

    expect(typeof commitResult.hash).toBe("string");
    expect(commitResult.hash.length).toBeGreaterThan(0);
    expect(commitResult.message).toBe("named checkpoint");
    expect(typeof commitResult.timestamp).toBe("number");
    expect(commitResult.timestamp).toBeGreaterThan(0);
  });
});

describe("branch operations", () => {
  test("createAndSwitchBranch creates and activates a new branch", async () => {
    const dir = await tempDir();
    await createIsogitStore(dir);

    await createAndSwitchBranch(dir, "feature-branch");
    const branch = await currentBranch(dir);

    expect(branch).toBe("feature-branch");
  });

  test("changes on a branch are isolated from main", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const mainTurns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "on main" }],
        timestamp: 1000,
      },
    ];
    await store.writeTurns(mainTurns);

    await store.commit({ message: "main work", cycle: emptyCycleRecord() });

    await createAndSwitchBranch(dir, "experiment");

    const branchTurns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "on branch" }],
        timestamp: 2000,
      },
    ];
    await store.writeTurns(branchTurns);

    await store.commit({ message: "branch work", cycle: emptyCycleRecord() });

    await switchBranch(dir, "main");

    const { turns } = await store.load();
    expect(turns).toEqual(mainTurns);
  });

  test("listBranches includes main and created branches", async () => {
    const dir = await tempDir();
    await createIsogitStore(dir);

    await createAndSwitchBranch(dir, "branch-a");
    await switchBranch(dir, "main");

    const branches = await listBranches(dir);
    expect(branches).toContain("main");
    expect(branches).toContain("branch-a");
  });
});

describe("history log", () => {
  test("log returns entries in reverse chronological order", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([]);

    await store.commit({ message: "commit one", cycle: emptyCycleRecord() });
    await store.writeTurns([]);

    await store.commit({ message: "commit two", cycle: emptyCycleRecord() });

    const entries = await logHistory(dir, 5);

    const first = entries[0];
    const second = entries[1];
    if (!first || !second) throw new Error("unreachable");
    expect(first.message).toBe("commit two");
    expect(second.message).toBe("commit one");
  });

  test("parentHash chains commits together", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([]);

    const first = await store.commit({
      message: "first",
      cycle: emptyCycleRecord(),
    });
    await store.writeTurns([]);

    const second = await store.commit({
      message: "second",
      cycle: emptyCycleRecord(),
    });

    expect(second.parentHash).toBe(first.hash);
  });
});

function makeAuditRecord(overrides: Partial<AuditRecord> = {}): AuditRecord {
  return {
    callId: "call-1",
    tool: "bash",
    arguments: { cmd: "ls" },
    authz: null,
    result: { content: "output", isError: false },
    timestamp: "2026-04-17T00:00:00.000Z",
    sessionId: "session-1",
    seq: 0,
    ...overrides,
  };
}

async function createAuditStore(dir: string): Promise<IsogitStore> {
  await initAgentRepo(dir);
  return new IsogitStore(dir);
}

describe("audit store", () => {
  test("round-trips a single audit record", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeAuditRecord();
    await store.commitAudit([record]);

    const loaded = await store.loadAudit("session-1");
    expect(loaded).toEqual([record]);
  });

  test("commits multiple records in a single batch", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const records = [
      makeAuditRecord({ callId: "c1", seq: 0 }),
      makeAuditRecord({ callId: "c2", seq: 1 }),
      makeAuditRecord({ callId: "c3", seq: 2 }),
    ];
    await store.commitAudit(records);

    const loaded = await store.loadAudit("session-1");
    expect(loaded.length).toBe(3);
    expect(loaded.map((r) => r.callId)).toEqual(["c1", "c2", "c3"]);
  });

  test("isolates records by session", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([
      makeAuditRecord({ sessionId: "s1", callId: "c1", seq: 0 }),
      makeAuditRecord({ sessionId: "s2", callId: "c2", seq: 0 }),
    ]);

    const s1 = await store.loadAudit("s1");
    const s2 = await store.loadAudit("s2");
    expect(s1.length).toBe(1);
    const r1 = s1[0];
    if (r1 === undefined) throw new Error("expected s1 record");
    expect(r1.callId).toBe("c1");
    expect(s2.length).toBe(1);
    const r2 = s2[0];
    if (r2 === undefined) throw new Error("expected s2 record");
    expect(r2.callId).toBe("c2");
  });

  test("returns empty array for nonexistent session", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const loaded = await store.loadAudit("no-such-session");
    expect(loaded).toEqual([]);
  });

  test("sorts loaded records by seq", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([
      makeAuditRecord({ callId: "c3", seq: 5 }),
      makeAuditRecord({ callId: "c1", seq: 1 }),
      makeAuditRecord({ callId: "c2", seq: 3 }),
    ]);

    const loaded = await store.loadAudit("session-1");
    expect(loaded.map((r) => r.seq)).toEqual([1, 3, 5]);
  });

  test("empty records array does not disturb existing records", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([makeAuditRecord({ callId: "c1", seq: 0 })]);
    await store.commitAudit([]);

    const loaded = await store.loadAudit("session-1");
    expect(loaded.length).toBe(1);
    expect(loaded[0]?.callId).toBe("c1");
  });

  test("accumulates records across multiple commits", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([makeAuditRecord({ callId: "c1", seq: 0 })]);
    await store.commitAudit([makeAuditRecord({ callId: "c2", seq: 1 })]);

    const loaded = await store.loadAudit("session-1");
    expect(loaded.length).toBe(2);
    expect(loaded.map((r) => r.callId)).toEqual(["c1", "c2"]);
  });

  test("preserves authz fields through round-trip", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeAuditRecord({
      authz: {
        effect: "allow",
        resolvedBy: {
          id: "g1",
          resource: "tool:bash",
          action: "invoke",
          effect: "allow",
          origin: "creator",
          specificity: 1009,
        },
        matchingGrants: [
          {
            id: "g1",
            resource: "tool:bash",
            action: "invoke",
            effect: "allow",
            origin: "creator",
            specificity: 1009,
          },
        ],
        blocked: false,
      },
    });
    await store.commitAudit([record]);

    const loaded = await store.loadAudit("session-1");
    const r = loaded[0];
    if (r === undefined) throw new Error("expected record");
    expect(r.authz).toEqual(record.authz);
  });

  test("rejects corrupted audit files on load", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([makeAuditRecord()]);

    const corruptPath = path.join(
      dir,
      "state",
      "audit",
      "session-1",
      "call-1.json",
    );
    await fs.promises.writeFile(corruptPath, JSON.stringify({ garbage: true }));

    let thrown: Error | undefined;
    try {
      await store.loadAudit("session-1");
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Invalid audit record");
  });

  test("rejects sessionId with path traversal", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeAuditRecord({ sessionId: "../escape" });
    let thrown: Error | undefined;
    try {
      await store.commitAudit([record]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("unsafe characters");
  });

  test("rejects callId with path traversal", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeAuditRecord({ callId: "../escape" });
    let thrown: Error | undefined;
    try {
      await store.commitAudit([record]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("unsafe characters");
  });

  test("rejects sessionId with path traversal on load", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    let thrown: Error | undefined;
    try {
      await store.loadAudit("../escape");
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("unsafe characters");
  });

  test("rejects duplicate callId within a session", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([makeAuditRecord({ callId: "c1", seq: 0 })]);
    let thrown: Error | undefined;
    try {
      await store.commitAudit([makeAuditRecord({ callId: "c1", seq: 1 })]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Duplicate audit record");
  });

  test("commitAudit duplicate in batch leaves no orphaned files", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitAudit([makeAuditRecord({ callId: "c1", seq: 0 })]);

    // Batch contains a new record and a duplicate. Pre-flight should
    // reject before writing the new record to disk.
    const fresh = makeAuditRecord({ callId: "c2", seq: 1 });
    const dup = makeAuditRecord({ callId: "c1", seq: 2 });
    let thrown: Error | undefined;
    try {
      await store.commitAudit([fresh, dup]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Duplicate audit record");

    const freshPath = path.join(dir, "state", "audit", "session-1", "c2.json");
    expect(fs.existsSync(freshPath)).toBe(false);
  });
});

function makeErrorRecord(overrides: Partial<ErrorRecord> = {}): ErrorRecord {
  return {
    source: "inference",
    category: "credential_failure",
    message: "Authentication failed",
    fatal: false,
    timestamp: "2026-04-17T00:00:00.000Z",
    sessionId: "session-1",
    seq: 1,
    ...overrides,
  };
}

describe("error store", () => {
  test("commitErrors writes error records to state/errors directory", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeErrorRecord();
    await store.commitErrors([record]);

    const expectedPath = path.join(
      dir,
      "state",
      "errors",
      "session-1",
      "00000001-credential_failure.json",
    );
    const raw = await fs.promises.readFile(expectedPath, "utf-8");
    expect(JSON.parse(raw)).toEqual(record);
  });

  test("commitErrors creates a git commit", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    await store.commitErrors([makeErrorRecord()]);

    const entries = await git.log({ fs, dir, depth: 1 });
    const entry = entries[0];
    if (!entry) throw new Error("no commit found");
    expect(entry.commit.message.trimEnd()).toBe("Record 1 error record");
  });

  test("commitErrors rejects duplicate error records", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeErrorRecord({ seq: 1, category: "credential_failure" });
    await store.commitErrors([record]);
    let thrown: Error | undefined;
    try {
      await store.commitErrors([
        makeErrorRecord({
          seq: 1,
          category: "credential_failure",
          message: "Different failure",
        }),
      ]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Duplicate error record");
  });

  test("commitErrors duplicate in batch leaves no orphaned files", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const good = makeErrorRecord({ seq: 1, category: "first" });
    await store.commitErrors([good]);

    // Second batch contains a duplicate of the first record and a new one.
    // The duplicate should be caught in pre-flight before any writes.
    const dup = makeErrorRecord({
      seq: 1,
      category: "first",
      message: "Conflicting duplicate",
    });
    const extra = makeErrorRecord({ seq: 2, category: "second" });
    let thrown: Error | undefined;
    try {
      await store.commitErrors([extra, dup]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Duplicate error record");

    // The non-duplicate record from the failed batch must not exist on disk.
    const extraPath = path.join(
      dir,
      "state",
      "errors",
      "session-1",
      "00000002-second.json",
    );
    expect(fs.existsSync(extraPath)).toBe(false);
  });

  test("commitErrors validates sessionId path segments", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);

    const record = makeErrorRecord({ sessionId: "../evil" });
    let thrown: Error | undefined;
    try {
      await store.commitErrors([record]);
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("unsafe characters");
  });

  test("commitErrors accepts an exact retry without another commit", async () => {
    const dir = await tempDir();
    const store = await createAuditStore(dir);
    const record = makeErrorRecord();

    await store.commitErrors([record]);
    await store.commitErrors([record]);

    const entries = await git.log({ fs, dir });
    expect(
      entries.filter(
        (entry) => entry.commit.message.trimEnd() === "Record 1 error record",
      ),
    ).toHaveLength(1);
  });
});

describe("audit and error durability retries", () => {
  test("commitAudit retries when the failed ref flush left HEAD advanced", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);
    let failed = false;
    const storage = withFailingFlush((flushCount) => {
      if (!failed && flushCount === 3) {
        failed = true;
        throw new Error("injected post-ref flush failure");
      }
    });
    const store = await storage.createIsogitStore(dir);
    const record = makeAuditRecord();

    await expect(store.commitAudit([record])).rejects.toThrow(
      "Ref publication",
    );
    await store.commitAudit([record]);

    expect(await store.loadAudit("session-1")).toEqual([record]);
    const entries = await git.log({ fs, dir });
    expect(
      entries.filter((entry) =>
        entry.commit.message.startsWith("Record 1 tool audit record"),
      ),
    ).toHaveLength(1);
  });

  test("commitAudit retries when the failed ref flush left HEAD unchanged", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);
    const initialOid = await git.resolveRef({ fs, dir, ref: "HEAD" });
    let failed = false;
    const storage = withFailingFlush(async (flushCount) => {
      if (!failed && flushCount === 3) {
        failed = true;
        await fs.promises.writeFile(
          path.join(dir, ".git", "refs", "heads", "main"),
          `${initialOid}\n`,
        );
        throw new Error("injected rolled-back ref flush failure");
      }
    });
    const store = await storage.createIsogitStore(dir);
    const record = makeAuditRecord();

    await expect(store.commitAudit([record])).rejects.toThrow(
      "Ref publication",
    );
    expect(await git.resolveRef({ fs, dir, ref: "HEAD" })).toBe(initialOid);

    await store.commitAudit([record]);

    expect(await git.resolveRef({ fs, dir, ref: "HEAD" })).not.toBe(initialOid);
    expect(await store.loadAudit("session-1")).toEqual([record]);
  });

  test("commitErrors retries an advanced record with accumulated errors", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);
    let failed = false;
    const storage = withFailingFlush((flushCount) => {
      if (!failed && flushCount === 3) {
        failed = true;
        throw new Error("injected post-ref flush failure");
      }
    });
    const store = await storage.createIsogitStore(dir);
    const first = makeErrorRecord({ seq: 1, category: "first" });
    const second = makeErrorRecord({ seq: 2, category: "second" });

    await expect(store.commitErrors([first])).rejects.toThrow(
      "Ref publication",
    );
    await store.commitErrors([first, second]);

    const [entry] = await git.log({ fs, dir, depth: 1 });
    expect(entry?.commit.message.trimEnd()).toBe("Record 1 error record");
    expect(
      JSON.parse(
        await fs.promises.readFile(
          path.join(
            dir,
            "state",
            "errors",
            "session-1",
            "00000002-second.json",
          ),
          "utf8",
        ),
      ),
    ).toEqual(second);
  });

  test("a failed record commit cannot leak into the next cycle commit", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);
    let failed = false;
    const storage = withFailingFlush((flushCount) => {
      if (!failed && flushCount === 2) {
        failed = true;
        throw new Error("injected object flush failure");
      }
    });
    const store = await storage.createIsogitStore(dir);
    const record = makeAuditRecord();

    await expect(store.commitAudit([record])).rejects.toThrow(
      "injected object flush failure",
    );
    await store.writeTurns([]);
    const cycle = await store.commit({
      message: "Cycle: inference",
      cycle: emptyCycleRecord(),
    });

    await expect(
      git.readBlob({
        fs,
        dir,
        oid: cycle.hash,
        filepath: "state/audit/session-1/call-1.json",
      }),
    ).rejects.toMatchObject({ code: "NotFoundError" });

    await store.commitAudit([record]);
    const [entry] = await git.log({ fs, dir, depth: 1 });
    expect(entry?.commit.message.trimEnd()).toBe("Record 1 tool audit record");
  });

  test("a failed cycle commit cannot leak into the next error commit", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);
    let failed = false;
    const storage = withFailingFlush((flushCount) => {
      if (!failed && flushCount === 2) {
        failed = true;
        throw new Error("injected cycle object flush failure");
      }
    });
    const store = await storage.createIsogitStore(dir);

    await store.writeTurns([
      {
        role: "user",
        content: [{ type: "text", text: "uncommitted cycle" }],
        timestamp: 1,
      },
    ]);
    await store.writeBlob("uncommitted", new TextEncoder().encode("spill"));
    await expect(
      store.commit({ message: "Cycle: inference", cycle: emptyCycleRecord() }),
    ).rejects.toThrow("injected cycle object flush failure");

    await store.commitErrors([makeErrorRecord()]);
    const head = await git.resolveRef({ fs, dir, ref: "HEAD" });
    await expect(
      git.readBlob({ fs, dir, oid: head, filepath: "turns.jsonl" }),
    ).rejects.toMatchObject({ code: "NotFoundError" });
    await expect(
      git.readBlob({
        fs,
        dir,
        oid: head,
        filepath: "tool-output/uncommitted",
      }),
    ).rejects.toMatchObject({ code: "NotFoundError" });
    await expect(
      git.readBlob({
        fs,
        dir,
        oid: head,
        filepath: "state/errors/session-1/00000001-credential_failure.json",
      }),
    ).resolves.toBeTruthy();

    const retried = await store.commit({
      message: "Retry cycle",
      cycle: emptyCycleRecord(),
    });
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: retried.hash,
      filepath: "tool-output/uncommitted",
    });
    expect(new TextDecoder().decode(blob)).toBe("spill");
  });

  test.each(["stage", "objects", "ref-unchanged", "ref-advanced"] as const)(
    "checkpoint recovery after %s failure does not reset historical outputs individually",
    async (failure) => {
      const dir = await tempDir();
      let armed = false;
      let flushes = 0;
      let stageFailures = 0;
      let originalHead = "";
      const indexWrites = countIndexWrites(dir, async () => {
        if (!armed || failure !== "stage") return;
        stageFailures += 1;
        if (stageFailures === 2) armed = false;
        await fs.promises.writeFile(
          path.join(dir, ".git", "index"),
          new Uint8Array([1, 2, 3]),
        );
        throw new Error("injected checkpoint staging failure");
      });
      const storage = createIsogitStorage({
        ...createNodeStorageRuntime(),
        fs: { promises: { ...fs.promises, writeFile: indexWrites.writeFile } },
        async flush() {
          if (!armed) return;
          flushes += 1;
          const target = failure === "objects" ? 1 : 2;
          if (flushes !== target) return;
          armed = false;
          if (failure === "ref-unchanged") {
            await git.writeRef({
              fs,
              dir,
              ref: "refs/heads/main",
              value: originalHead,
              force: true,
            });
          }
          throw new Error("injected checkpoint flush failure");
        },
      });
      const store = await storage.createIsogitStore(dir);
      for (let i = 0; i < 32; i++) {
        await store.writeBlob(`spill-${String(i)}`, new Uint8Array([i]));
      }
      await writeCycleFiles(store);
      originalHead = (
        await store.commit({
          message: "Initial outputs",
          cycle: emptyCycleRecord(),
        })
      ).hash;

      await store.writeBlob("spill-0", new Uint8Array([42]));
      await store.writeBlob("new-spill", new Uint8Array([43]));
      const changedTurns: ConversationTurn[] = [
        {
          role: "user",
          content: [{ type: "text", text: "next" }],
          timestamp: 2,
        },
      ];
      await store.writeTurns(changedTurns);
      indexWrites.writes = 0;
      armed = true;
      await expect(
        store.commit({
          message: "Failed checkpoint",
          cycle: emptyCycleRecord(),
        }),
      ).rejects.toThrow();
      expect(armed).toBe(false);
      expect(indexWrites.writes).toBe(
        failure === "stage" ? 5 : failure === "ref-advanced" ? 1 : 4,
      );

      const visibleHead = await git.resolveRef({ fs, dir, ref: "HEAD" });
      if (failure === "ref-advanced")
        expect(visibleHead).not.toBe(originalHead);
      else expect(visibleHead).toBe(originalHead);

      await store.commitErrors([makeErrorRecord()]);
      const errorHead = await git.resolveRef({ fs, dir, ref: "HEAD" });
      expect(await readTurnsAt(dir, errorHead)).toEqual(
        failure === "ref-advanced" ? changedTurns : [],
      );
      const { blob } = await git.readBlob({
        fs,
        dir,
        oid: errorHead,
        filepath: "tool-output/spill-0",
      });
      expect(Array.from(blob)).toEqual([failure === "ref-advanced" ? 42 : 0]);
      if (failure !== "ref-advanced") {
        await expect(
          git.readBlob({
            fs,
            dir,
            oid: errorHead,
            filepath: "tool-output/new-spill",
          }),
        ).rejects.toMatchObject({ code: "NotFoundError" });
      } else {
        const added = await git.readBlob({
          fs,
          dir,
          oid: errorHead,
          filepath: "tool-output/new-spill",
        });
        expect(Array.from(added.blob)).toEqual([43]);
      }

      const retry = await store.commit({
        message: "Retry checkpoint",
        cycle: emptyCycleRecord(),
      });
      expect(await readTurnsAt(dir, retry.hash)).toEqual(changedTurns);
      for (const [key, value] of [
        ["spill-0", 42],
        ["spill-31", 31],
        ["new-spill", 43],
      ] as const) {
        const result = await git.readBlob({
          fs,
          dir,
          oid: retry.hash,
          filepath: `tool-output/${key}`,
        });
        expect(Array.from(result.blob)).toEqual([value]);
      }
    },
  );

  test.each(["flush", "listing"] as const)(
    "checkpoint recovery after a %s failure clears previously staged outputs and preserves unrelated staging",
    async (failure) => {
      const dir = await tempDir();
      const store = await createIsogitStore(dir);
      await store.writeBlob("old", new Uint8Array([1]));
      await store.commit({
        message: "Initial output",
        cycle: emptyCycleRecord(),
      });
      await store.writeBlob("pending", new Uint8Array([2]));
      await fs.promises.writeFile(path.join(dir, "unrelated.txt"), "unrelated");
      await git.add({
        fs,
        dir,
        filepath: ["tool-output/pending", "unrelated.txt"],
      });

      let fail = false;
      const failureMessage = `injected checkpoint ${failure} failure`;
      const storage = createIsogitStorage({
        ...createNodeStorageRuntime(),
        fs: {
          promises: {
            ...fs.promises,
            async readdir(...args: Parameters<typeof fs.promises.readdir>) {
              if (
                fail &&
                failure === "listing" &&
                args[0] === path.join(dir, "tool-output")
              ) {
                throw Object.assign(new Error(failureMessage), { code: "EIO" });
              }
              return fs.promises.readdir(...args);
            },
          },
        },
        async flush() {
          if (!fail || failure !== "flush") return;
          fail = false;
          throw new Error(failureMessage);
        },
      });
      const reopened = await storage.createIsogitStore(dir);
      fail = true;
      await expect(
        reopened.commit({
          message: "Failed checkpoint",
          cycle: emptyCycleRecord(),
        }),
      ).rejects.toThrow(failureMessage);
      await reopened.commitErrors([makeErrorRecord()]);
      const errorHead = await git.resolveRef({ fs, dir, ref: "HEAD" });
      await expect(
        git.readBlob({
          fs,
          dir,
          oid: errorHead,
          filepath: "tool-output/pending",
        }),
      ).rejects.toMatchObject({ code: "NotFoundError" });
      const unrelated = await git.readBlob({
        fs,
        dir,
        oid: errorHead,
        filepath: "unrelated.txt",
      });
      expect(new TextDecoder().decode(unrelated.blob)).toBe("unrelated");

      fail = false;
      const retried = await reopened.commit({
        message: "Retry checkpoint",
        cycle: emptyCycleRecord(),
      });
      const pending = await git.readBlob({
        fs,
        dir,
        oid: retried.hash,
        filepath: "tool-output/pending",
      });
      expect(Array.from(pending.blob)).toEqual([2]);
    },
  );

  test("checkpoint recovery invalidates cached stats for same-sized overwrites", async () => {
    const dir = await tempDir();
    const fsClient = createFixedStatFs(
      path.join(dir, "tool-output", "same-key"),
    );
    let fail = false;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: fsClient,
      async flush() {
        if (!fail) return;
        fail = false;
        throw new Error("injected checkpoint flush failure");
      },
    });
    const store = await storage.createIsogitStore(dir);
    await store.writeBlob("same-key", new Uint8Array([1]));
    await store.commit({
      message: "Original output",
      cycle: emptyCycleRecord(),
    });
    await store.writeBlob("same-key", new Uint8Array([2]));
    fail = true;
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toThrow("injected checkpoint flush failure");
    expect(
      await git.status({ fs: fsClient, dir, filepath: "tool-output/same-key" }),
    ).toBe("*modified");
    const retried = await store.commit({
      message: "Retry checkpoint",
      cycle: emptyCycleRecord(),
    });
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: retried.hash,
      filepath: "tool-output/same-key",
    });
    expect(Array.from(blob)).toEqual([2]);
  });

  test("checkpoint fails when the tool-output directory cannot be listed", async () => {
    const dir = await tempDir();
    const blobsDir = path.join(dir, "tool-output");
    const indexWrites = countIndexWrites(dir);
    let armed = false;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs.promises,
          writeFile: indexWrites.writeFile,
          async readdir(...args: Parameters<typeof fs.promises.readdir>) {
            if (
              armed &&
              typeof args[0] === "string" &&
              path.resolve(args[0]) === blobsDir
            ) {
              throw Object.assign(new Error("injected listing failure"), {
                code: "EIO",
              });
            }
            return fs.promises.readdir(...args);
          },
        },
      },
    });
    const store = await storage.createIsogitStore(dir);
    for (let i = 0; i < 32; i++) {
      await store.writeBlob(`spill-${String(i)}`, new Uint8Array([i]));
    }
    await writeCycleFiles(store);
    const head = (
      await store.commit({
        message: "Initial outputs",
        cycle: emptyCycleRecord(),
      })
    ).hash;
    const turns: ConversationTurn[] = [
      { role: "user", content: [{ type: "text", text: "next" }], timestamp: 1 },
    ];
    await store.writeTurns(turns);
    await store.writeBlob("new-spill", new Uint8Array([42]));

    indexWrites.writes = 0;
    armed = true;
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toMatchObject({
      message:
        "Could not restore the context index after failure: injected listing failure",
      cause: {
        errors: [
          expect.objectContaining({ code: "EIO" }),
          { errors: [expect.objectContaining({ code: "EIO" })] },
        ],
      },
    });
    armed = false;
    expect(indexWrites.writes).toBe(1);
    expect(await git.resolveRef({ fs, dir, ref: "HEAD" })).toBe(head);
    const staged = await git.listFiles({ fs, dir });
    expect(staged).toContain("tool-output/spill-31");
    expect(staged).not.toContain("tool-output/new-spill");

    const retried = await store.commit({
      message: "Retry checkpoint",
      cycle: emptyCycleRecord(),
    });
    expect(await readTurnsAt(dir, retried.hash)).toEqual(turns);
    for (const [name, value] of [
      ["spill-31", 31],
      ["new-spill", 42],
    ] as const) {
      const { blob } = await git.readBlob({
        fs,
        dir,
        oid: retried.hash,
        filepath: `tool-output/${name}`,
      });
      expect(Array.from(blob)).toEqual([value]);
    }
  });

  test("checkpoint reports a listing failure alongside another staging failure", async () => {
    const dir = await tempDir();
    const blobsDir = path.join(dir, "tool-output");
    const turnsPath = path.join(dir, "turns.jsonl");
    let armed = false;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs.promises,
          async readdir(...args: Parameters<typeof fs.promises.readdir>) {
            if (
              armed &&
              typeof args[0] === "string" &&
              path.resolve(args[0]) === blobsDir
            ) {
              throw Object.assign(new Error("injected listing failure"), {
                code: "EIO",
              });
            }
            return fs.promises.readdir(...args);
          },
          async readFile(...args: Parameters<typeof fs.promises.readFile>) {
            if (
              armed &&
              typeof args[0] === "string" &&
              path.resolve(args[0]) === turnsPath
            ) {
              throw Object.assign(new Error("injected read failure"), {
                code: "EACCES",
              });
            }
            return fs.promises.readFile(...args);
          },
        },
      },
    });
    const store = await storage.createIsogitStore(dir);
    await store.writeTurns([]);
    await store.writeBlob("spill", new Uint8Array([1]));

    armed = true;
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toMatchObject({
      cause: {
        errors: [
          expect.objectContaining({
            code: "MultipleGitError",
            errors: [
              expect.objectContaining({ code: "EACCES" }),
              expect.objectContaining({ code: "EIO" }),
            ],
          }),
          { errors: [expect.objectContaining({ code: "EIO" })] },
        ],
      },
    });
  });

  test("checkpoint rollback before the ref write does not read HEAD", async () => {
    const dir = await tempDir();
    const refPath = path.join(dir, ".git", "refs", "heads", "main");
    let armed = false;
    let failRefReads = false;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs.promises,
          async readFile(...args: Parameters<typeof fs.promises.readFile>) {
            if (
              failRefReads &&
              typeof args[0] === "string" &&
              path.resolve(args[0]) === refPath
            ) {
              throw Object.assign(new Error("injected ref read failure"), {
                code: "EIO",
              });
            }
            return fs.promises.readFile(...args);
          },
        },
      },
      async flush() {
        if (!armed) return;
        armed = false;
        failRefReads = true;
        throw new Error("injected checkpoint flush failure");
      },
    });
    const store = await storage.createIsogitStore(dir);
    const committedTurns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "first" }],
        timestamp: 1,
      },
    ];
    await store.writeTurns(committedTurns);
    await store.writeBlob("committed", new Uint8Array([1]));
    await store.commit({
      message: "Committed output",
      cycle: emptyCycleRecord(),
    });
    await store.writeTurns([
      ...committedTurns,
      { role: "user", content: [{ type: "text", text: "next" }], timestamp: 2 },
    ]);
    await store.writeBlob("never-checkpointed", new Uint8Array([2]));

    armed = true;
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toThrow("injected checkpoint flush failure");
    failRefReads = false;
    await store.commitErrors([makeErrorRecord()]);
    const errorHead = await git.resolveRef({ fs, dir, ref: "HEAD" });
    expect(await readTurnsAt(dir, errorHead)).toEqual(committedTurns);
    await expect(
      git.readBlob({
        fs,
        dir,
        oid: errorHead,
        filepath: "tool-output/never-checkpointed",
      }),
    ).rejects.toMatchObject({ code: "NotFoundError" });
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: errorHead,
      filepath: "tool-output/committed",
    });
    expect(Array.from(blob)).toEqual([1]);
  });

  test.each(["symlink", "file"] as const)(
    "spills and checkpoints reject a tool-output %s",
    async (kind) => {
      const dir = await tempDir();
      const indexWrites = countIndexWrites(dir);
      const storage = createIsogitStorage({
        ...createNodeStorageRuntime(),
        fs: { promises: { ...fs.promises, writeFile: indexWrites.writeFile } },
      });
      const store = await storage.createIsogitStore(dir);
      const head = await git.resolveRef({ fs, dir, ref: "HEAD" });
      const blobsDir = path.join(dir, "tool-output");
      const target = await tempDir();
      await fs.promises.writeFile(path.join(target, "spill"), "spill");
      if (kind === "symlink") {
        await fs.promises.symlink(target, blobsDir);
      } else {
        await fs.promises.writeFile(blobsDir, "spill");
      }

      await expect(
        store.writeBlob("next", new Uint8Array([1])),
      ).rejects.toThrow("tool-output is not a directory");
      await expect(store.readBlob("spill")).rejects.toThrow(
        "tool-output is not a directory",
      );
      expect(await fs.promises.readdir(target)).toEqual(["spill"]);

      await store.writeTurns([]);
      indexWrites.writes = 0;
      await expect(
        store.commit({ message: "Checkpoint", cycle: emptyCycleRecord() }),
      ).rejects.toThrow("tool-output is not a directory");
      expect(indexWrites.writes).toBe(0);
      expect(await git.resolveRef({ fs, dir, ref: "HEAD" })).toBe(head);
    },
  );

  test("checkpoint fails before staging when HEAD cannot be read", async () => {
    const dir = await tempDir();
    const refPath = path.join(dir, ".git", "refs", "heads", "main");
    let failRefRead = false;
    let failFlush = false;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs.promises,
          async readFile(...args: Parameters<typeof fs.promises.readFile>) {
            if (
              failRefRead &&
              typeof args[0] === "string" &&
              path.resolve(args[0]) === refPath
            ) {
              failRefRead = false;
              throw Object.assign(new Error("injected ref read failure"), {
                code: "EIO",
              });
            }
            return fs.promises.readFile(...args);
          },
        },
      },
      async flush() {
        if (!failFlush) return;
        failFlush = false;
        throw new Error("injected checkpoint flush failure");
      },
    });
    const store = await storage.createIsogitStore(dir);
    const turns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "first" }],
        timestamp: 1,
      },
    ];
    await store.writeTurns(turns);
    await store.writeBlob("committed", new Uint8Array([1]));
    await store.commit({
      message: "Committed output",
      cycle: emptyCycleRecord(),
    });
    await fs.promises.rm(path.join(dir, "tool-output", "committed"));
    const indexBefore = await fs.promises.readFile(
      path.join(dir, ".git", "index"),
    );

    failRefRead = true;
    failFlush = true;
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toThrow("injected ref read failure");
    failFlush = false;
    expect(await fs.promises.readFile(path.join(dir, ".git", "index"))).toEqual(
      indexBefore,
    );

    await store.commitErrors([makeErrorRecord()]);
    const errorHead = await git.resolveRef({ fs, dir, ref: "HEAD" });
    expect(await readTurnsAt(dir, errorHead)).toEqual(turns);
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: errorHead,
      filepath: "tool-output/committed",
    });
    expect(Array.from(blob)).toEqual([1]);
  });

  test("checkpoint fails before staging when HEAD's branch ref is empty", async () => {
    const dir = await tempDir();
    const refPath = path.join(dir, ".git", "refs", "heads", "main");
    const store = await createIsogitStore(dir);
    await store.writeBlob("committed", new Uint8Array([1]));
    await store.commit({
      message: "Committed output",
      cycle: emptyCycleRecord(),
    });
    await store.writeBlob("pending", new Uint8Array([2]));
    const indexBefore = await fs.promises.readFile(
      path.join(dir, ".git", "index"),
    );

    await fs.promises.writeFile(refPath, "");
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toThrow(
      "HEAD's branch refs/heads/main exists but could not be read",
    );
    expect(await fs.promises.readFile(path.join(dir, ".git", "index"))).toEqual(
      indexBefore,
    );
    expect(await fs.promises.readFile(refPath, "utf8")).toBe("");
  });

  test("checkpoint rollback leaves an index that staging never wrote", async () => {
    const dir = await tempDir();
    const objectsDir = path.join(dir, ".git", "objects") + path.sep;
    const indexWrites = countIndexWrites(dir);
    let diskFull = false;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs.promises,
          async writeFile(...args: Parameters<typeof fs.promises.writeFile>) {
            if (
              diskFull &&
              typeof args[0] === "string" &&
              path.resolve(args[0]).startsWith(objectsDir)
            ) {
              throw Object.assign(new Error("injected full disk"), {
                code: "ENOSPC",
              });
            }
            await indexWrites.writeFile(...args);
          },
        },
      },
    });
    const store = await storage.createIsogitStore(dir);
    await store.writeBlob("committed", new Uint8Array([1]));
    await store.commit({
      message: "Committed output",
      cycle: emptyCycleRecord(),
    });
    await store.writeBlob("new", new Uint8Array([2]));
    const indexBefore = await fs.promises.readFile(
      path.join(dir, ".git", "index"),
    );

    indexWrites.writes = 0;
    diskFull = true;
    await expect(
      store.commit({ message: "Failed checkpoint", cycle: emptyCycleRecord() }),
    ).rejects.toMatchObject({ code: "ENOSPC" });
    diskFull = false;
    expect(indexWrites.writes).toBe(0);
    expect(await fs.promises.readFile(path.join(dir, ".git", "index"))).toEqual(
      indexBefore,
    );
  });
});

describe("load reads from the working tree", () => {
  test("load reflects the most recent writeTurns + commit cycle", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const messages: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "committed data" }],
        timestamp: 1000,
      },
    ];
    await store.writeTurns(messages);
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });

    const { turns: loaded } = await store.load();
    expect(loaded).toEqual(messages);
  });

  test("load throws when turns.jsonl is malformed", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    // Write garbage directly to the working tree to simulate corruption.
    await fs.promises.writeFile(
      path.join(dir, "turns.jsonl"),
      "NOT VALID JSON",
    );

    let thrown: Error | undefined;
    try {
      await store.load();
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown).toBeDefined();
  });

  test("load returns empty defaults on a fresh agent repo", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    const { turns, pendingOperations, tokenUsage, connectorState } =
      await store.load();
    expect(turns).toEqual([]);
    expect(pendingOperations).toEqual([]);
    expect(tokenUsage).toEqual(ZERO_USAGE);
    expect(connectorState).toBeNull();
  });
});

describe("connector thread state", () => {
  test("connector state round-trips through writeMetadata + commit/load", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const connectorState = {
      threadRoot: "<root@example.com>",
      lastMessageId: "<last@example.com>",
      replyTo: "user@example.com",
      cc: ["second@example.com"],
      subject: "Re: Test thread",
    };

    store.setConnectorState(connectorState);
    await store.writeTurns([]);
    await store.writeMetadata({
      pendingOperations: [],
      tokenUsage: ZERO_USAGE,
    });
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });
    const loaded = await store.load();

    expect(loaded.connectorState).toEqual(connectorState);
  });

  test("connector state with undefined subject round-trips", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const connectorState = {
      threadRoot: "<root@example.com>",
      lastMessageId: "<last@example.com>",
      replyTo: "user@example.com",
      cc: [],
    };

    store.setConnectorState(connectorState);
    await store.writeTurns([]);
    await store.writeMetadata({
      pendingOperations: [],
      tokenUsage: ZERO_USAGE,
    });
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });
    const loaded = await store.load();

    expect(loaded.connectorState).toEqual(connectorState);
  });

  test("null connector state round-trips through commit/load", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([]);
    await store.writeMetadata({
      pendingOperations: [],
      tokenUsage: ZERO_USAGE,
    });
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });
    const loaded = await store.load();

    expect(loaded.connectorState).toBeNull();
  });

  test("parked reply targets round-trip through writeMetadata + commit/loadMetadata", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    const targets = {
      c1: { parts: { to: "carol@example.com", cc: [] } },
      c2: { parts: null },
    };

    store.setParkedReplyTargets(targets);
    await store.writeTurns([]);
    await store.writeMetadata({
      pendingOperations: [],
      tokenUsage: ZERO_USAGE,
    });
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });

    expect((await store.loadMetadata()).parkedReplyTargets).toEqual(targets);
  });

  test("a metadata.json written without parked reply targets reads as none", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    await fs.promises.writeFile(
      path.join(dir, "metadata.json"),
      JSON.stringify({
        pendingOperations: [],
        tokenUsage: ZERO_USAGE,
        connectorState: null,
      }),
    );

    expect((await store.loadMetadata()).parkedReplyTargets).toEqual({});
  });

  test("turn reply targets round-trip through writeMetadata + commit/loadTurnReplyTargets", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    const targets = {
      "turn-1": {
        kind: "thread" as const,
        parts: {
          to: "alice@example.com",
          cc: ["bob@example.com"],
          inReplyTo: "<m1@example.com>",
          references: ["<m1@example.com>"],
          subject: "Re: invoice",
        },
        current: true,
      },
      "turn-2": {
        kind: "passthrough" as const,
        parts: { to: "carol@example.com", cc: [] },
      },
      "turn-3": { kind: "passthrough" as const, parts: null },
    };

    store.setTurnReplyTargets(targets);
    await store.writeTurns([]);
    await store.writeMetadata({
      pendingOperations: [],
      tokenUsage: ZERO_USAGE,
    });
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });

    const reopened = await createIsogitStore(dir);
    expect(await reopened.loadTurnReplyTargets()).toEqual(targets);
  });

  test("parked and turn reply targets persist side by side", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    const parked = { c1: { parts: { to: "carol@example.com", cc: [] } } };
    const turns = {
      "turn-1": { kind: "passthrough" as const, parts: null },
    };

    store.setParkedReplyTargets(parked);
    store.setTurnReplyTargets(turns);
    await store.writeMetadata({
      pendingOperations: [],
      tokenUsage: ZERO_USAGE,
    });

    expect((await store.loadMetadata()).parkedReplyTargets).toEqual(parked);
    expect(await store.loadTurnReplyTargets()).toEqual(turns);
  });

  test("a metadata.json written without turn reply targets reads as none", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    await fs.promises.writeFile(
      path.join(dir, "metadata.json"),
      JSON.stringify({
        pendingOperations: [],
        tokenUsage: ZERO_USAGE,
        connectorState: null,
      }),
    );

    expect(await store.loadTurnReplyTargets()).toEqual({});
  });

  test("a store with no metadata.json holds no turn reply targets", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    expect(await store.loadTurnReplyTargets()).toEqual({});
  });

  test.each([
    [
      "a thread target without a current flag",
      { kind: "thread", parts: { to: "a@example.com", cc: [] } },
    ],
    [
      "a thread target with no parts",
      { kind: "thread", parts: null, current: true },
    ],
    [
      "a passthrough target with a current flag",
      { kind: "passthrough", parts: null, current: true },
    ],
    ["a target of an unknown kind", { kind: "parked", parts: null }],
    [
      "a target with an unknown key",
      { kind: "passthrough", parts: null, mode: "thread" },
    ],
  ])("%s is rejected", async (_name, target) => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    await fs.promises.writeFile(
      path.join(dir, "metadata.json"),
      JSON.stringify({
        pendingOperations: [],
        tokenUsage: ZERO_USAGE,
        connectorState: null,
        turnReplyTargets: { "turn-1": target },
      }),
    );

    await expect(store.loadTurnReplyTargets()).rejects.toThrow(
      "unexpected structure",
    );
  });

  test("a persisted suspendedCall and turnId survive commit and reload end-to-end", async () => {
    // End-to-end persistence check: write, commit, reload, compare. This
    // does not by itself pin the schema declaration (arktype passes
    // undeclared keys through), so @intx/types carries compile-time guards
    // that keep `PersistedPendingOperation.suspendedCall` and `turnId`
    // load-bearing.
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const pendingOp: PendingOperation = {
      correlationId: "corr-1",
      kind: "approval",
      registeredAt: 0,
      gateId: "gate-1",
      timeoutAt: 1_000,
      suspendedCall: {
        id: "call-1",
        name: "deploy",
        arguments: { target: "prod" },
      },
      turnId: "turn-1",
      gated: true,
    };

    await store.writeTurns([]);
    await store.writeMetadata({
      pendingOperations: [pendingOp],
      tokenUsage: ZERO_USAGE,
    });
    await store.commit({ message: "checkpoint", cycle: emptyCycleRecord() });
    const loaded = await store.load();

    expect(loaded.pendingOperations).toEqual([pendingOp]);
  });
});

describe("metadata and turns writes", () => {
  // A node runtime whose next armed `writeFile` truncates its target, parks
  // until released, and only then writes the bytes: the window a non-atomic
  // in-place write exposes to a concurrent reader.
  function createPausingWriteRuntime() {
    let armed: { reached: () => void; released: Promise<boolean> } | null =
      null;
    const promises = {
      ...fs.promises,
      async writeFile(filepath: string, data: string | Uint8Array) {
        const pause = armed;
        if (pause === null) {
          await fs.promises.writeFile(filepath, data);
          return;
        }
        armed = null;
        await fs.promises.writeFile(filepath, "");
        pause.reached();
        await pause.released;
        await fs.promises.writeFile(filepath, data);
      },
    };
    return {
      runtime: { ...createNodeStorageRuntime(), fs: { promises } },
      pauseNextWrite() {
        const reached = Promise.withResolvers<boolean>();
        const released = Promise.withResolvers<boolean>();
        armed = {
          reached: () => reached.resolve(true),
          released: released.promise,
        };
        return {
          reached: reached.promise,
          release: () => released.resolve(true),
        };
      },
    };
  }

  const usage = (input: number): TokenUsage => ({ ...ZERO_USAGE, input });

  test("a concurrent read sees the prior metadata while a write is in flight", async () => {
    const dir = await tempDir();
    const { runtime, pauseNextWrite } = createPausingWriteRuntime();
    const store = await createIsogitStorage(runtime).createIsogitStore(dir);
    await store.writeMetadata({ pendingOperations: [], tokenUsage: usage(1) });

    const pause = pauseNextWrite();
    const writing = store.writeMetadata({
      pendingOperations: [],
      tokenUsage: usage(2),
    });
    await pause.reached;
    expect((await store.loadMetadata()).tokenUsage).toEqual(usage(1));

    pause.release();
    await writing;
    expect((await store.loadMetadata()).tokenUsage).toEqual(usage(2));
    expect(
      (await fs.promises.readdir(dir)).filter((name) => name.endsWith(".tmp")),
    ).toEqual([]);
  });

  test("a failed publish keeps the prior metadata and removes the staged file", async () => {
    const dir = await tempDir();
    const node = createNodeStorageRuntime();
    let failRename = false;
    const store = await createIsogitStorage({
      ...node,
      rename: async (oldPath, newPath) => {
        if (failRename) throw new Error("injected rename failure");
        await node.rename(oldPath, newPath);
      },
    }).createIsogitStore(dir);
    await store.writeMetadata({ pendingOperations: [], tokenUsage: usage(1) });

    failRename = true;
    await expect(
      store.writeMetadata({ pendingOperations: [], tokenUsage: usage(2) }),
    ).rejects.toThrow("injected rename failure");

    expect((await store.loadMetadata()).tokenUsage).toEqual(usage(1));
    expect(
      (await fs.promises.readdir(dir)).filter((name) => name.endsWith(".tmp")),
    ).toEqual([]);
  });

  const userTurn = (text: string): ConversationTurn => ({
    role: "user",
    content: [{ type: "text", text }],
    timestamp: 1000,
  });

  test("a concurrent load sees the prior turns while a write is in flight", async () => {
    const dir = await tempDir();
    const { runtime, pauseNextWrite } = createPausingWriteRuntime();
    const store = await createIsogitStorage(runtime).createIsogitStore(dir);
    await store.writeTurns([userTurn("one")]);

    const pause = pauseNextWrite();
    const writing = store.writeTurns([userTurn("one"), userTurn("two")]);
    await pause.reached;
    expect((await store.load()).turns).toEqual([userTurn("one")]);

    pause.release();
    await writing;
    expect((await store.load()).turns).toEqual([
      userTurn("one"),
      userTurn("two"),
    ]);
    expect(
      (await fs.promises.readdir(dir)).filter((name) => name.endsWith(".tmp")),
    ).toEqual([]);
  });

  test("a failed turns publish keeps the prior turns and removes the staged file", async () => {
    const dir = await tempDir();
    const node = createNodeStorageRuntime();
    let failRename = false;
    const store = await createIsogitStorage({
      ...node,
      rename: async (oldPath, newPath) => {
        if (failRename) throw new Error("injected rename failure");
        await node.rename(oldPath, newPath);
      },
    }).createIsogitStore(dir);
    const prior = [userTurn("one")];
    await store.writeTurns(prior);

    failRename = true;
    await expect(
      store.writeTurns([userTurn("one"), userTurn("two")]),
    ).rejects.toThrow("injected rename failure");

    expect((await store.load()).turns).toEqual(prior);
    expect(store.peekTurns()).toBe(prior);
    expect(
      (await fs.promises.readdir(dir)).filter((name) => name.endsWith(".tmp")),
    ).toEqual([]);
  });

  test("a checkpoint stopped by a failed write stays failed until a later checkpoint completes", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);
    const metadata = { pendingOperations: [], tokenUsage: ZERO_USAGE };
    expect(store.hasFailedCheckpoint()).toBe(false);

    // A directory where the metadata goes fails its write, and the writer
    // stops before the commit, as the reactor does.
    const metadataPath = path.join(dir, "metadata.json");
    await store.writeTurns([userTurn("one")]);
    await fs.promises.mkdir(metadataPath);
    await expect(store.writeMetadata(metadata)).rejects.toThrow();
    expect(store.hasFailedCheckpoint()).toBe(true);
    await fs.promises.rmdir(metadataPath);

    // A metadata save outside a checkpoint does not complete the failed one.
    await store.writeMetadata(metadata);
    await store.commit({
      message: "connector state",
      cycle: emptyCycleRecord(),
    });
    expect(store.hasFailedCheckpoint()).toBe(true);

    // The next checkpoint clears it only once it commits.
    await store.writeTurns([userTurn("one")]);
    expect(store.hasFailedCheckpoint()).toBe(true);
    await store.writeMetadata(metadata);
    expect(store.hasFailedCheckpoint()).toBe(true);
    await store.commit({ message: "turn", cycle: emptyCycleRecord() });
    expect(store.hasFailedCheckpoint()).toBe(false);
  });
});

describe("commit signing", () => {
  test("commits are signed when a signer is provided", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);

    const signer = async (payload: string) =>
      `-----BEGIN SSH SIGNATURE-----\n${base64Encode(new TextEncoder().encode(payload)).slice(0, 70)}\n-----END SSH SIGNATURE-----`;

    const store = new IsogitStore(dir, signer);
    await store.writeTurns([]);

    await store.commit({ message: "signed commit", cycle: emptyCycleRecord() });

    const [entry] = await git.log({ fs, dir, depth: 1 });
    if (!entry) throw new Error("no commit found");
    const { commit } = await git.readCommit({ fs, dir, oid: entry.oid });
    expect(commit.gpgsig).toBeDefined();
    expect(commit.gpgsig).toContain("BEGIN SSH SIGNATURE");
  });

  test("commits are unsigned when no signer is provided", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);

    const store = new IsogitStore(dir);
    await store.writeTurns([]);

    await store.commit({
      message: "unsigned commit",
      cycle: emptyCycleRecord(),
    });

    const [entry] = await git.log({ fs, dir, depth: 1 });
    if (!entry) throw new Error("no commit found");
    const { commit } = await git.readCommit({ fs, dir, oid: entry.oid });
    expect(commit.gpgsig).toBeUndefined();
  });

  test("audit commits are signed when a signer is provided", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);

    const signer = async (payload: string) =>
      `-----BEGIN SSH SIGNATURE-----\n${base64Encode(new TextEncoder().encode(payload)).slice(0, 70)}\n-----END SSH SIGNATURE-----`;

    const store = new IsogitStore(dir, signer);
    await store.commitAudit([makeAuditRecord()]);

    const [entry] = await git.log({ fs, dir, depth: 1 });
    if (!entry) throw new Error("no commit found");
    const { commit } = await git.readCommit({ fs, dir, oid: entry.oid });
    expect(commit.gpgsig).toBeDefined();
    expect(commit.gpgsig).toContain("BEGIN SSH SIGNATURE");
  });

  test("error commits are signed when a signer is provided", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);

    const signer = async (payload: string) =>
      `-----BEGIN SSH SIGNATURE-----\n${base64Encode(new TextEncoder().encode(payload)).slice(0, 70)}\n-----END SSH SIGNATURE-----`;

    const store = new IsogitStore(dir, signer);
    await store.commitErrors([makeErrorRecord()]);

    const [entry] = await git.log({ fs, dir, depth: 1 });
    if (!entry) throw new Error("no commit found");
    const { commit } = await git.readCommit({ fs, dir, oid: entry.oid });
    expect(commit.gpgsig).toBeDefined();
    expect(commit.gpgsig).toContain("BEGIN SSH SIGNATURE");
  });
});

function makeTransformRecord(
  overrides: Partial<TransformRecord> = {},
): TransformRecord {
  return {
    strategy: "size-cap",
    version: "1",
    parameters: { maxChars: 10000 },
    reason: "exceeded-cap",
    decisions: { callId: "c1", originalBytes: 50000, kept: 10000 },
    ...overrides,
  };
}

describe("writeBlob / readBlob", () => {
  test("round-trips arbitrary bytes for a callId", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const bytes = new Uint8Array([1, 2, 3, 4, 5, 250]);
    await store.writeBlob("call-abc", bytes);
    const read = await store.readBlob("call-abc");

    expect(Array.from(read)).toEqual(Array.from(bytes));
  });

  test("text/plain content type yields .txt extension", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const bytes = new TextEncoder().encode("hello world");
    await store.writeBlob("text-call", bytes, "text/plain");

    const expectedPath = path.join(dir, "tool-output", "text-call.txt");
    expect(fs.existsSync(expectedPath)).toBe(true);
  });

  test("application/json content type yields .json extension", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const bytes = new TextEncoder().encode('{"ok":true}');
    await store.writeBlob("json-call", bytes, "application/json");

    const expectedPath = path.join(dir, "tool-output", "json-call.json");
    expect(fs.existsSync(expectedPath)).toBe(true);
  });

  test("unknown content type yields no extension", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const bytes = new Uint8Array([0xff, 0xee]);
    await store.writeBlob("raw-call", bytes, "application/octet-stream");

    const expectedPath = path.join(dir, "tool-output", "raw-call");
    expect(fs.existsSync(expectedPath)).toBe(true);
  });

  test("readBlob throws a clear error when the key has no blob", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    let thrown: Error | undefined;
    try {
      await store.readBlob("missing");
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Blob not found for key");
  });

  test("readBlob throws a clear error when tool-output/ does not exist", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    let thrown: Error | undefined;
    try {
      await store.readBlob("call-x");
    } catch (cause) {
      thrown = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrown?.message).toContain("Blob not found for key");
  });

  test("writeBlob rejects callIds containing path traversal", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    let thrownTraversal: Error | undefined;
    try {
      await store.writeBlob("../escape", new Uint8Array());
    } catch (cause) {
      thrownTraversal =
        cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrownTraversal?.message).toContain("unsafe characters");

    let thrownSlash: Error | undefined;
    try {
      await store.writeBlob("a/b", new Uint8Array());
    } catch (cause) {
      thrownSlash = cause instanceof Error ? cause : new Error(String(cause));
    }
    expect(thrownSlash?.message).toContain("unsafe characters");
  });

  test("writeBlob sanitizes other unsafe characters in the filename", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeBlob("call!@#xyz", new Uint8Array([7]));

    const expectedPath = path.join(dir, "tool-output", "call___xyz");
    expect(fs.existsSync(expectedPath)).toBe(true);

    // The same sanitization applies on read.
    const read = await store.readBlob("call!@#xyz");
    expect(Array.from(read)).toEqual([7]);
  });

  test("writeBlob overwrites the file when the same key is written twice", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeBlob("dup", new Uint8Array([1, 2, 3]));
    await store.writeBlob("dup", new Uint8Array([9, 8]));

    const read = await store.readBlob("dup");
    expect(Array.from(read)).toEqual([9, 8]);
  });
});

describe("writeTurns", () => {
  test("writeTurns writes parseable JSONL to turns.jsonl", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const turns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "hi" }],
        timestamp: 1000,
      },
      {
        role: "assistant",
        content: [{ type: "text", text: "hello" }],
        model: "m",
        timestamp: 2000,
      },
    ];
    await store.writeTurns(turns);

    const raw = await fs.promises.readFile(
      path.join(dir, "turns.jsonl"),
      "utf-8",
    );
    const lines = raw.split("\n").filter((l) => l.length > 0);
    expect(lines.length).toBe(2);
    expect(JSON.parse(lines[0] ?? "")).toEqual(turns[0]);
    expect(JSON.parse(lines[1] ?? "")).toEqual(turns[1]);
  });

  test("writeTurns with an empty array produces an empty file", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([]);

    const raw = await fs.promises.readFile(
      path.join(dir, "turns.jsonl"),
      "utf-8",
    );
    expect(raw).toBe("");
  });

  test("commit writes the cycle record to cycle.json in the commit", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const cycle: CycleRecord = {
      decisions: [{ callId: "call-1", outcome: "allow", approved: false }],
      inferences: [],
      transforms: [
        makeTransformRecord({ strategy: "first", reason: "r1" }),
        makeTransformRecord({ strategy: "second", reason: "r2" }),
      ],
    };
    await store.writeTurns([]);
    const result = await store.commit({ message: "cycle", cycle });

    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: result.hash,
      filepath: "cycle.json",
    });
    const committed: unknown = JSON.parse(new TextDecoder().decode(blob));
    expect(CycleRecord.assert(committed)).toEqual(cycle);
  });
});

describe("commit({ message }) overload", () => {
  test("commits the working-tree files written via the new writers", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    const turns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "first" }],
        timestamp: 1000,
      },
    ];
    await store.writeTurns(turns);

    const result = await store.commit({
      message: "cycle 1",
      cycle: emptyCycleRecord(),
    });

    expect(typeof result.hash).toBe("string");
    expect(result.message).toBe("cycle 1");

    // turns.jsonl is in the commit tree.
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: result.hash,
      filepath: "turns.jsonl",
    });
    const text = new TextDecoder().decode(blob);
    expect(text.includes("first")).toBe(true);
  });

  test("commit writes only the per-cycle files and tool-output blobs", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([
      {
        role: "user",
        content: [{ type: "text", text: "x" }],
        timestamp: 100,
      },
    ]);
    const result = await store.commit({
      message: "wt only",
      cycle: emptyCycleRecord(),
    });

    const { tree } = await git.readTree({ fs, dir, oid: result.hash });
    const paths = tree.map((entry) => entry.path).sort();
    // Initial commit included .gitignore; the new commit stages turns.jsonl
    // at the repo root. The legacy single-file serializer is gone.
    expect(paths).toContain("turns.jsonl");
    expect(paths).not.toContain("state");
  });

  test("two consecutive working-tree commits yield two distinct commits", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeTurns([
      {
        role: "user",
        content: [{ type: "text", text: "v1" }],
        timestamp: 100,
      },
    ]);
    const c1 = await store.commit({
      message: "cycle one",
      cycle: emptyCycleRecord(),
    });

    await store.writeTurns([
      {
        role: "user",
        content: [{ type: "text", text: "v1" }],
        timestamp: 100,
      },
      {
        role: "assistant",
        content: [{ type: "text", text: "v2" }],
        model: "m",
        timestamp: 200,
      },
    ]);
    const c2 = await store.commit({
      message: "cycle two",
      cycle: emptyCycleRecord(),
    });

    expect(c1.hash).not.toBe(c2.hash);
    expect(c2.parentHash).toBe(c1.hash);

    const entries = await logHistory(dir, 5);
    const messages = entries.map((e) => e.message);
    expect(messages).toContain("cycle one");
    expect(messages).toContain("cycle two");

    // The latest turns.jsonl reflects the second write.
    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: c2.hash,
      filepath: "turns.jsonl",
    });
    const text = new TextDecoder().decode(blob);
    expect(text.includes("v2")).toBe(true);
  });

  test("blobs written via writeBlob land in the commit tree", async () => {
    const dir = await tempDir();
    const store = await createIsogitStore(dir);

    await store.writeBlob(
      "spill-1",
      new TextEncoder().encode("big payload"),
      "text/plain",
    );
    const result = await store.commit({
      message: "with spill",
      cycle: emptyCycleRecord(),
    });

    const { blob } = await git.readBlob({
      fs,
      dir,
      oid: result.hash,
      filepath: "tool-output/spill-1.txt",
    });
    expect(new TextDecoder().decode(blob)).toBe("big payload");
  });

  test("checkpoint stages with one index write and reads tool outputs one at a time", async () => {
    const dir = await tempDir();
    const indexWrites = countIndexWrites(dir);
    let blobReads = 0;
    let peakBlobReads = 0;
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: {
        promises: {
          ...fs.promises,
          writeFile: indexWrites.writeFile,
          async readFile(...args: Parameters<typeof fs.promises.readFile>) {
            const isBlob =
              typeof args[0] === "string" &&
              path
                .resolve(args[0])
                .startsWith(path.join(dir, "tool-output") + path.sep);
            if (isBlob) {
              blobReads += 1;
              peakBlobReads = Math.max(peakBlobReads, blobReads);
            }
            try {
              return await fs.promises.readFile(...args);
            } finally {
              if (isBlob) blobReads -= 1;
            }
          },
        },
      },
    });
    const store = await storage.createIsogitStore(dir);
    for (let i = 0; i < 32; i++) {
      await store.writeBlob(`spill-${String(i)}`, new Uint8Array([i]));
    }
    await writeCycleFiles(store);
    await store.commit({
      message: "Initial outputs",
      cycle: emptyCycleRecord(),
    });

    await store.writeBlob("new-spill", new Uint8Array([42]));
    await store.writeTurns([
      { role: "user", content: [{ type: "text", text: "next" }], timestamp: 1 },
    ]);
    indexWrites.writes = 0;
    peakBlobReads = 0;
    const checkpoint = await store.commit({
      message: "Next cycle",
      cycle: emptyCycleRecord(),
    });

    expect(indexWrites.writes).toBe(1);
    expect(peakBlobReads).toBe(1);
    for (const [name, value] of [
      ["spill-0", 0],
      ["spill-31", 31],
      ["new-spill", 42],
    ] as const) {
      const { blob } = await git.readBlob({
        fs,
        dir,
        oid: checkpoint.hash,
        filepath: `tool-output/${name}`,
      });
      expect(Array.from(blob)).toEqual([value]);
    }
  });

  test("reopening preserves new and same-sized overwritten outputs at commit", async () => {
    const dir = await tempDir();
    const storage = createIsogitStorage({
      ...createNodeStorageRuntime(),
      fs: createFixedStatFs(path.join(dir, "tool-output", "same-key")),
    });
    const store = await storage.createIsogitStore(dir);
    const originalTurns: ConversationTurn[] = [
      {
        role: "user",
        content: [{ type: "text", text: "first" }],
        timestamp: 1,
      },
      {
        role: "assistant",
        content: [{ type: "text", text: "reply" }],
        timestamp: 2,
      },
    ];
    await store.writeTurns(originalTurns);
    await store.writeBlob("same-key", new TextEncoder().encode("first"));
    const original = await store.commit({
      message: "Original history",
      cycle: emptyCycleRecord(),
    });

    const compacted: ConversationTurn[] = [
      {
        role: "system",
        content: [{ type: "text", text: "summary" }],
        timestamp: 3,
      },
    ];
    await store.writeTurns(compacted);
    await store.writeBlob("same-key", new TextEncoder().encode("other"));
    await store.writeBlob("new-key", new TextEncoder().encode("new"));
    const reopened = await storage.createIsogitStore(dir);
    const checkpoint = await reopened.commit({
      message: "Compacted history",
      cycle: emptyCycleRecord(),
    });

    expect(await readTurnsAt(dir, original.hash)).toEqual(originalTurns);
    expect(await readTurnsAt(dir, checkpoint.hash)).toEqual(compacted);
    for (const [key, expected] of [
      ["same-key", "other"],
      ["new-key", "new"],
    ] as const) {
      const { blob } = await git.readBlob({
        fs,
        dir,
        oid: checkpoint.hash,
        filepath: `tool-output/${key}`,
      });
      expect(new TextDecoder().decode(blob)).toBe(expected);
    }
  });

  test("initAgentRepo does not create the legacy state context file", async () => {
    const dir = await tempDir();
    await createIsogitStore(dir);

    // The legacy serializer wrote a single state file under `state/`. The
    // working-tree layout replaces it with per-cycle files at the repo root.
    const legacyName = ["context", "json"].join(".");
    const exists = await fs.promises
      .access(path.join(dir, "state", legacyName))
      .then(() => true)
      .catch(() => false);
    expect(exists).toBe(false);
  });
});

describe("per-directory commit lock", () => {
  test("overlapping commits leave a walkable history", async () => {
    const dir = await tempDir();
    await initAgentRepo(dir);
    const store = new IsogitStore(dir);

    const commits: Promise<unknown>[] = [];
    for (let i = 0; i < 12; i += 1) {
      await fs.promises.writeFile(
        path.join(dir, "turns.jsonl"),
        `${JSON.stringify({ role: "user", content: [], timestamp: i })}\n`,
      );
      commits.push(
        store.commit({
          message: `cycle ${i.toString()}`,
          cycle: emptyCycleRecord(),
        }),
      );
    }
    await Promise.all(commits);

    const head = await git.resolveRef({ fs, dir, ref: "refs/heads/main" });
    const reachable = await collectReachableObjects(dir, head);
    expect(reachable.length).toBeGreaterThan(0);
    // The init commit plus one per cycle; without the lock, overlapping
    // commits overwrite each other's ref update and lose history.
    expect(await logHistory(dir, 20)).toHaveLength(13);
  });
});
