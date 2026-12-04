import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import { type } from "arktype";
import { generateKeyPair } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import { createRepoStore } from "./store";
import {
  collectAddedEventBlobs,
  subscribeKind,
  type EventCandidate,
} from "./subscribe-kind";
import type {
  AuthorizeFn,
  CommittedReads,
  KindHandler,
  Principal,
  RepoId,
  ValidatePushResult,
} from "./types";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const tempDirs: string[] = [];

async function makeTempDir(prefix: string): Promise<string> {
  const d = await fs.promises.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(d);
  return d;
}

let signingKey: KeyPair;

beforeAll(async () => {
  signingKey = await generateKeyPair();
});

afterAll(async () => {
  for (const d of tempDirs.splice(0)) {
    await fs.promises.rm(d, { recursive: true, force: true }).catch((_e) => {
      /* best effort cleanup */
    });
  }
});

function createPermissiveHandler(): KindHandler {
  return {
    kind: "skill",
    directoryPrefix: "repos-subscribe-kind",
    validatePush(): ValidatePushResult {
      return { ok: true };
    },
    onRefUpdated() {
      /* no-op */
    },
  };
}

const allowAll: AuthorizeFn = () => ({ allowed: true });
const principal: Principal = { kind: "test" };
const repoId: RepoId = { kind: "skill", id: "subject" };
const REF = "refs/heads/test";

const TimerFired = type({
  type: "'TimerFired'",
  data: { timerId: "string" },
});
type TimerFired = typeof TimerFired.infer;

const SignalReceived = type({
  type: "'SignalReceived'",
  data: { name: "string" },
});
type SignalReceived = typeof SignalReceived.infer;

const RunEvent = TimerFired.or(SignalReceived);
type RunEvent = typeof RunEvent.infer;

describe("subscribeKind", () => {
  test("yields a committed TimerFired event when kinds includes TimerFired", async () => {
    const dataDir = await makeTempDir("subscribe-kind-timer-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });

    // Commit a TimerFired payload at runs/r1/events/0.json — the
    // canonical workflow-run path layout the kind handler will use.
    await store.writeTree(principal, repoId, REF, {
      files: {
        "runs/r1/events/0.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "t1" },
        }),
      },
      message: "TimerFired #1",
    });

    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });

    const first = await iter.next();
    ac.abort();
    expect(first.done).toBe(false);
    if (first.done) throw new Error("unreachable");
    expect(first.value.seq).toBe(0);
    expect(first.value.runId).toBe("r1");
    expect(first.value.event.type).toBe("TimerFired");
    if (first.value.event.type !== "TimerFired") {
      throw new Error("expected TimerFired");
    }
    expect(first.value.event.data.timerId).toBe("t1");
  });

  test("a SignalReceived commit is filtered out when kinds is TimerFired", async () => {
    const dataDir = await makeTempDir("subscribe-kind-signal-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });

    await store.writeTree(principal, repoId, REF, {
      files: {
        "runs/r1/events/0.json": JSON.stringify({
          type: "SignalReceived",
          data: { name: "go" },
        }),
      },
      message: "SignalReceived #0",
    });

    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });

    // Schedule abort so a missing match resolves the iterator cleanly
    // instead of hanging.
    setTimeout(() => ac.abort(), 50);
    const result = await iter.next();
    expect(result.done).toBe(true);
  });

  test("only emits blobs added by each ref-update, not the full tree on every commit", async () => {
    const dataDir = await makeTempDir("subscribe-kind-diff-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });

    // First commit adds events 0 and 1; second commit adds event 2.
    // The subscriber sees both ref-updates and should yield three
    // distinct events with seqs [0, 1, 2] — not [0, 1, 0, 1, 2]
    // (i.e. each commit's diff, not its full tree).
    await store.writeTree(principal, repoId, REF, {
      files: {
        "runs/r1/events/0.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "t0" },
        }),
        "runs/r1/events/1.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "t1" },
        }),
      },
      message: "events 0+1",
    });
    await store.writeTree(principal, repoId, REF, {
      files: {
        "runs/r1/events/2.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "t2" },
        }),
      },
      message: "event 2",
    });

    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });

    const collected: { seq: number; runId: string; timerId: string }[] = [];
    for (let i = 0; i < 3; i++) {
      const next = await iter.next();
      if (next.done) break;
      if (next.value.event.type !== "TimerFired") {
        throw new Error("expected TimerFired");
      }
      collected.push({
        seq: next.value.seq,
        runId: next.value.runId,
        timerId: next.value.event.data.timerId,
      });
    }
    ac.abort();

    expect(collected.map((e) => e.seq)).toEqual([0, 1, 2]);
    expect(collected.map((e) => e.runId)).toEqual(["r1", "r1", "r1"]);
    expect(collected.map((e) => e.timerId)).toEqual(["t0", "t1", "t2"]);
  });
});

describe("subscribeKind added-blob handling", () => {
  test("sorts added blobs across runs by run then seq", async () => {
    const dataDir = await makeTempDir("subscribe-kind-sort-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });
    // A single commit adds events across two runs out of natural order.
    await store.writeTree(principal, repoId, REF, {
      files: {
        "runs/rB/events/1.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "b1" },
        }),
        "runs/rA/events/2.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "a2" },
        }),
        "runs/rA/events/0.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "a0" },
        }),
      },
      message: "mixed",
    });
    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });
    const got: string[] = [];
    for (let i = 0; i < 3; i++) {
      const n = await iter.next();
      if (n.done) break;
      got.push(`${n.value.runId}:${String(n.value.seq)}`);
    }
    ac.abort();
    expect(got).toEqual(["rA:0", "rA:2", "rB:1"]);
  });

  test("throws on an illegal event filename", async () => {
    const dataDir = await makeTempDir("subscribe-kind-badname-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });
    await store.writeTree(principal, repoId, REF, {
      files: {
        "runs/r1/events/not-a-seq.json": JSON.stringify({
          type: "TimerFired",
          data: { timerId: "x" },
        }),
      },
      message: "bad filename",
    });
    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });
    await expect(iter.next()).rejects.toThrow("event_filename_invalid");
    ac.abort();
  });

  test("throws on an unparseable added blob", async () => {
    const dataDir = await makeTempDir("subscribe-kind-badjson-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });
    await store.writeTree(principal, repoId, REF, {
      files: { "runs/r1/events/0.json": "{ not json" },
      message: "bad json",
    });
    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });
    await expect(iter.next()).rejects.toThrow("subscribe_kind_invalid_json");
    ac.abort();
  });

  test("throws on an added blob missing its type", async () => {
    const dataDir = await makeTempDir("subscribe-kind-notype-");
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: createPermissiveHandler() },
      authorize: allowAll,
    });
    await store.writeTree(principal, repoId, REF, {
      files: { "runs/r1/events/0.json": JSON.stringify({ data: {} }) },
      message: "no type",
    });
    const ac = new AbortController();
    const iter = subscribeKind(store, principal, repoId, REF, RunEvent, {
      signal: ac.signal,
      from: { seq: 0 },
      kinds: ["TimerFired"],
    });
    await expect(iter.next()).rejects.toThrow("subscribe_kind_missing_type");
    ac.abort();
  });
});

// The full walk the object-id diff must match: list every run's events on
// both sides and keep the names the old commit does not hold.
async function addedByFullWalk(
  newReads: CommittedReads,
  oldReads: CommittedReads | null,
): Promise<string[]> {
  async function names(reads: CommittedReads): Promise<Set<string>> {
    const out = new Set<string>();
    for (const run of await reads.listDir("runs")) {
      if (run.type !== "tree") continue;
      for (const blob of await reads.listDir(`runs/${run.name}/events`)) {
        if (blob.type === "blob") out.add(`${run.name}/${blob.name}`);
      }
    }
    return out;
  }
  const newNames = await names(newReads);
  const oldNames =
    oldReads === null ? new Set<string>() : await names(oldReads);
  return [...newNames].filter((n) => !oldNames.has(n)).sort();
}

function candidateKeys(candidates: EventCandidate[]): string[] {
  return candidates.map((c) => `${c.runId}/${String(c.seq)}.json`).sort();
}

// Counts the tree reads: each `listDir` and each `treeOid`.
function countTreeReads(reads: CommittedReads): {
  reads: CommittedReads;
  count: () => number;
} {
  let calls = 0;
  return {
    reads: {
      listDir: async (relPath) => {
        calls += 1;
        return reads.listDir(relPath);
      },
      readBlobByOid: async (oid) => reads.readBlobByOid(oid),
      treeOid: async (relPath) => {
        calls += 1;
        return reads.treeOid(relPath);
      },
    },
    count: () => calls,
  };
}

function event(timerId: string): string {
  return JSON.stringify({ type: "TimerFired", data: { timerId } });
}

type Files = Record<string, string>;

async function readsAfter(
  prefix: string,
  commits: Files[],
): Promise<{ newReads: CommittedReads; oldReads: CommittedReads | null }> {
  const store = createRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: await makeTempDir(prefix),
    signingKey,
    handlers: { skill: createPermissiveHandler() },
    authorize: allowAll,
  });
  const shas: string[] = [];
  for (const files of commits) {
    const result = await store.writeTree(principal, repoId, REF, {
      files,
      message: "commit",
    });
    shas.push(result.commitSha);
  }
  async function at(sha: string | undefined): Promise<CommittedReads | null> {
    if (sha === undefined) return null;
    return store.openCommittedReadsAtCommit(principal, repoId, sha);
  }
  const newReads = await at(shas.at(-1));
  if (newReads === null) throw new Error("no committed reads at the tip");
  return { newReads, oldReads: await at(shas.at(-2)) };
}

describe("collectAddedEventBlobs", () => {
  const base: Files = {
    "runs/r1/events/0.json": event("a0"),
    "runs/r1/steps/s1/state.json": "{}",
    "runs/r2/events/0.json": event("b0"),
    "runs/r2/events/1.json": event("b1"),
    "meta.json": "{}",
  };

  const cases: { name: string; commits: Files[]; expected: string[] }[] = [
    {
      name: "a new run",
      commits: [base, { ...base, "runs/r3/events/0.json": event("c0") }],
      expected: ["r3/0.json"],
    },
    {
      name: "an appended event",
      commits: [base, { ...base, "runs/r1/events/1.json": event("a1") }],
      expected: ["r1/1.json"],
    },
    {
      name: "a commit that changes only step state and other files",
      commits: [
        base,
        {
          ...base,
          "runs/r1/steps/s1/state.json": '{"turn":1}',
          "meta.json": '{"v":2}',
        },
      ],
      expected: [],
    },
    {
      name: "a commit that changes many runs",
      commits: [
        base,
        {
          ...base,
          "runs/r1/events/1.json": event("a1"),
          "runs/r1/events/2.json": event("a2"),
          "runs/r2/events/2.json": event("b2"),
          "runs/r4/events/0.json": event("d0"),
          "runs/r5/steps/s1/state.json": "{}",
        },
      ],
      expected: ["r1/1.json", "r1/2.json", "r2/2.json", "r4/0.json"],
    },
    {
      name: "a deleted run",
      commits: [
        base,
        {
          "runs/r1/events/0.json": event("a0"),
          "runs/r1/steps/s1/state.json": "{}",
          "meta.json": "{}",
        },
      ],
      expected: [],
    },
    {
      name: "a run sealed into one log blob",
      commits: [
        base,
        {
          ...Object.fromEntries(
            Object.entries(base).filter(([k]) => !k.startsWith("runs/r2/")),
          ),
          "runs/r2/events.jsonl": `${event("b0")}\n${event("b1")}\n`,
        },
      ],
      expected: [],
    },
    {
      name: "a run that gains its first events",
      commits: [
        { ...base, "runs/r3/steps/s1/state.json": "{}" },
        {
          ...base,
          "runs/r3/steps/s1/state.json": "{}",
          "runs/r3/events/0.json": event("c0"),
        },
      ],
      expected: ["r3/0.json"],
    },
    {
      name: "a sealed run that gets an events tree again",
      commits: [
        {
          ...Object.fromEntries(
            Object.entries(base).filter(([k]) => !k.startsWith("runs/r2/")),
          ),
          "runs/r2/events.jsonl": `${event("b0")}\n${event("b1")}\n`,
        },
        base,
      ],
      expected: ["r2/0.json", "r2/1.json"],
    },
    {
      name: "a first commit with no parent",
      commits: [base],
      expected: ["r1/0.json", "r2/0.json", "r2/1.json"],
    },
  ];

  for (const c of cases) {
    test(`returns the same added blobs as the full walk for ${c.name}`, async () => {
      const { newReads, oldReads } = await readsAfter(
        "added-blobs-",
        c.commits,
      );
      const added = candidateKeys(
        await collectAddedEventBlobs(newReads, oldReads),
      );
      expect(added).toEqual(await addedByFullWalk(newReads, oldReads));
      expect(added).toEqual(c.expected);
    });
  }

  // Changes run r0's events and `others` more runs, in the way `change`
  // gives, and returns the number of tree reads the diff makes.
  async function treeReadsFor(
    others: number,
    change: (i: number) => Files,
  ): Promise<number> {
    const before: Files = { "runs/r0/events/0.json": event("x0") };
    for (let i = 1; i <= others; i += 1) {
      before[`runs/r${String(i)}/events/0.json`] = event(`y${String(i)}`);
    }
    let after: Files = { ...before, "runs/r0/events/1.json": event("x1") };
    for (let i = 1; i <= others; i += 1) after = { ...after, ...change(i) };
    const { newReads, oldReads } = await readsAfter("added-blobs-count-", [
      before,
      after,
    ]);
    if (oldReads === null) throw new Error("expected a parent commit");
    const counted = {
      newReads: countTreeReads(newReads),
      oldReads: countTreeReads(oldReads),
    };
    const added = await collectAddedEventBlobs(
      counted.newReads.reads,
      counted.oldReads.reads,
    );
    expect(candidateKeys(added)).toEqual(["r0/1.json"]);
    return counted.newReads.count() + counted.oldReads.count();
  }

  test("reads a fixed number of trees however many runs are unchanged", async () => {
    const unchanged = () => ({});
    expect(await treeReadsFor(40, unchanged)).toBe(
      await treeReadsFor(2, unchanged),
    );
  });

  test("reads only the events tree ids of runs that change only their step state", async () => {
    const stepStateOnly = (i: number) => ({
      [`runs/r${String(i)}/steps/s1/state.json`]: "{}",
    });
    const few = await treeReadsFor(2, stepStateOnly);
    const many = await treeReadsFor(40, stepStateOnly);
    // Each changed run costs its two `events/` tree id reads and no listing.
    expect(many - few).toBe((40 - 2) * 2);
  });
});
