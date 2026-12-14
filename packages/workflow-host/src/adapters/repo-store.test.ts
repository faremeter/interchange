import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import git from "isomorphic-git";

import { generateKeyPair } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import {
  createRepoStore,
  workflowRunKindHandler,
  WORKFLOW_RUN_EVENTS_FILE,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import type {
  AuthorizeFn,
  KindHandler,
  Principal,
  RepoId,
  ValidatePushResult,
} from "@intx/hub-sessions";
import {
  serializeStepStateEntry,
  stepStateEntryBucket,
  stepStateEntryBucketPrefix,
  stepStateEntryPath,
  workflowRunGrantsPath,
  workflowRunStepStatePrefix,
  type StepStateMetadata,
} from "@intx/hub-sessions/substrate";
import type { StepStateDelta, WorkflowEvent } from "@intx/workflow";
import { isQuiet, whenDelivered } from "@intx/workflow/testing";

import {
  runEventPath,
  workflowEventToOnDisk,
  type PriorRunEvent,
} from "./on-disk-event";
import {
  createWorkflowRunRepoStore,
  readRunEventSummary,
  readStagedRunGrants,
  RunEventSeqConflictError,
  stageRunGrants,
} from "./repo-store";
import { readStepState } from "../conversation-state";
import { readRunGrants } from "../run-grants";
import { compactRunEvents } from "../supervisor/run-event-compaction";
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
    await fs.promises.rm(d, { recursive: true, force: true }).catch(() => {
      /* best effort */
    });
  }
});

const REF = "refs/heads/main";
const allowAll: AuthorizeFn = () => ({ allowed: true });

// The kind handler does principal-vs-event-origin checks only on
// `CancelRequested` events; this well-formed `workflow-process`
// principal (kind + anchorRunId) is enough for the
// RunStarted/StepStarted shapes the tests here exercise, and the
// substrate's allow-all authorize callback gates every action. The
// `anchorRunId` matches the `enforceWorkflowProcessPathScope`
// fail-closed contract; without it the validatePush path would
// reject the principal as malformed.
const WORKFLOW_PROCESS_PRINCIPAL_SHAPE = {
  kind: "workflow-process",
  anchorRunId: "test-deployment",
};
const WORKFLOW_PROCESS_PRINCIPAL: Principal = WORKFLOW_PROCESS_PRINCIPAL_SHAPE;

function freshRunStarted(runId: string, seq = 1): WorkflowEvent {
  return {
    kind: "RunStarted",
    seq,
    at: new Date(0).toISOString(),
    runId,
    definitionHash: "definition-hash",
    trigger: { type: "manual", payload: {} },
  };
}

function freshStepStarted(seq: number): WorkflowEvent {
  return {
    kind: "StepStarted",
    seq,
    at: new Date(0).toISOString(),
    stepId: "step-a",
    attempt: 1,
    input: { ref: "inline:{}" },
  };
}

function freshRunCompleted(seq: number): WorkflowEvent {
  return {
    kind: "RunCompleted",
    seq,
    at: new Date(0).toISOString(),
  };
}

describe("workflow-host RepoStore adapter — happy path", () => {
  test("append followed by read returns the events in seq order", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-happy-");
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-happy" };
    const principal = WORKFLOW_PROCESS_PRINCIPAL;
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    // The kind handler accepts the `.gitignore`-only genesis; seed it
    // so the first append has a coherent prior tree to extend.
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });

    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "run-1";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));

    const events = await adapter.read(runId);
    expect(events).toHaveLength(2);
    expect(events[0]?.kind).toBe("RunStarted");
    expect(events[0]?.seq).toBe(1);
    expect(events[1]?.kind).toBe("StepStarted");
    expect(events[1]?.seq).toBe(2);
  });

  test("read returns a compaction-sealed combined events.jsonl identically to the pre-seal per-event files", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-combined-");
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-combined" };
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal: WORKFLOW_PROCESS_PRINCIPAL,
      ref: REF,
    });

    // Drive a terminal run, then read it before and after the supervisor
    // seals it. Compaction is the only path that produces a combined
    // `events.jsonl`: it commits the fold and drops the per-event blobs,
    // so reading the sealed run exercises the adapter's combined-form read
    // against the committed tree.
    const runId = "run-combined";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshRunCompleted(3));

    const fromPerEvent = await adapter.read(runId);
    expect(fromPerEvent.map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
      "RunCompleted",
    ]);
    expect(fromPerEvent.map((e) => e.seq)).toEqual([1, 2, 3]);

    const { compacted } = await compactRunEvents({
      substrate,
      repoId,
      ref: REF,
      anchorRunId: repoId.id,
      runId,
    });
    expect(compacted).toBe(true);

    const fromCombined = await adapter.read(runId);
    expect(fromCombined).toEqual(fromPerEvent);
    for (const event of fromCombined) {
      expect(await adapter.read(runId, event.seq)).toEqual(
        fromCombined.filter((later) => later.seq > event.seq),
      );
    }
    await expect(adapter.read(runId, 4)).rejects.toThrow(
      "which its log does not hold",
    );
  });

  test("on-disk envelope carries top-level seq and type matching the workflow-run kind handler contract", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-envelope-");
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-envelope" };
    const principal = WORKFLOW_PROCESS_PRINCIPAL;
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "run-envelope";
    await adapter.append(runId, freshRunStarted(runId, 1));

    const eventPath = path.join(
      substrate.getRepoDir(repoId),
      "runs",
      runId,
      "events",
      "1.json",
    );
    const raw = await fs.promises.readFile(eventPath, "utf8");
    const parsed: Record<string, unknown> = JSON.parse(raw);
    expect(parsed.seq).toBe(1);
    expect(parsed.type).toBe("RunStarted");
    // The on-disk shape does not carry `kind`; the discriminator on
    // disk is `type` per the workflow-run kind handler's contract.
    expect(parsed.kind).toBeUndefined();
  });

  test("multiple appends preserve seq monotonicity across distinct events", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-monotonic-");
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-monotonic" };
    const principal = WORKFLOW_PROCESS_PRINCIPAL;
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "run-monotonic";
    for (let seq = 1; seq <= 5; seq += 1) {
      const event: WorkflowEvent =
        seq === 1 ? freshRunStarted(runId, 1) : freshStepStarted(seq);
      await adapter.append(runId, event);
    }
    const events = await adapter.read(runId);
    expect(events.map((e) => e.seq)).toEqual([1, 2, 3, 4, 5]);
  });
});

describe("workflow-host RepoStore adapter — append-result error translation", () => {
  test("seq_conflict: caller-supplied seq diverges from the prior-tree seq", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-seq-conflict-");
    const repoId: RepoId = {
      kind: "workflow-run",
      id: "deployment-seq-conflict",
    };
    const principal = WORKFLOW_PROCESS_PRINCIPAL;
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "run-seq-conflict";
    // First append lands at seq 1 (the runtime body's first emit is
    // `emptyState.lastSeq + 1`).
    await adapter.append(runId, freshRunStarted(runId, 1));
    // The next append's caller-supplied seq is 1 (stale); the adapter
    // sees the prior tree already has seq 1 and the next seq is 2.
    // The single-writer-invariant violation must surface as a thrown
    // Error naming both the expected and supplied seqs.
    const stale = freshStepStarted(1);
    await expect(adapter.append(runId, stale)).rejects.toThrow(
      /seq conflict on append to run-seq-conflict.*single-writer invariant violated.*expected seq 2.*caller supplied 1/,
    );
  });

  test("validate_failed: kind handler rejection surfaces with the handler's reason", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-validate-failed-");
    const repoId: RepoId = {
      kind: "skill",
      id: "deployment-validate-failed",
    };
    const principal: Principal = { kind: "test" };

    // Custom kind handler that accepts everything except a `kind`
    // equal to "RunStarted". The adapter writes the on-disk envelope
    // with `type: "RunStarted"`; the handler reads the file via
    // `readBlob`, parses, and rejects with a known reason. The
    // adapter must translate the substrate's `path_violation:`
    // surface into a thrown Error carrying the handler's reason.
    const failingHandler: KindHandler = {
      kind: "skill",
      directoryPrefix: "validate-failed",
      async validatePush({ topLevelTreePaths, listDir, readBlob }) {
        if (!topLevelTreePaths.includes("runs")) return { ok: true };
        const runIds = await listDir("runs");
        for (const r of runIds) {
          const filenames = await listDir(`runs/${r}/events`);
          for (const name of filenames) {
            const blob = await readBlob(`runs/${r}/events/${name}`);
            const parsed: unknown = JSON.parse(new TextDecoder().decode(blob));
            if (
              typeof parsed === "object" &&
              parsed !== null &&
              (parsed as { type?: unknown }).type === "RunStarted"
            ) {
              return {
                ok: false,
                reason: "rejected-for-test: RunStarted is forbidden",
              };
            }
          }
        }
        return { ok: true };
      },
      onRefUpdated() {
        /* no-op */
      },
    };

    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: failingHandler },
      authorize: allowAll,
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "run-validate-failed";
    await expect(
      adapter.append(runId, freshRunStarted(runId, 1)),
    ).rejects.toThrow(/rejected-for-test: RunStarted is forbidden/);
    // The thrown error must NOT still carry the substrate's
    // `path_violation:` prefix; the adapter strips it so the runtime
    // sees a clean reason.
    let capturedMessage = "";
    try {
      await adapter.append(runId, freshRunStarted(runId, 1));
    } catch (err) {
      capturedMessage = err instanceof Error ? err.message : String(err);
    }
    expect(capturedMessage.startsWith("path_violation:")).toBe(false);
  });
});

describe("workflow-host RepoStore adapter — read coherence", () => {
  test("read at HEAD returns an empty list when no events exist for the run", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-empty-read-");
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-empty" };
    const principal = WORKFLOW_PROCESS_PRINCIPAL;
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    // No genesis write -- the substrate's on-disk repo does not yet
    // exist. The adapter's read must surface an empty list rather than
    // throw.
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });
    const events = await adapter.read("unknown-run");
    expect(events).toEqual([]);
  });
});

describe("workflow-host RepoStore adapter — first-seq contract against runtime body", () => {
  test("append with seq=1 on an empty events tree (the runtime body's actual first event)", async () => {
    // The runtime body emits events at `state.lastSeq + 1` and
    // `emptyState.lastSeq = 0`, so the first append on a fresh run
    // carries seq=1. The adapter must accept that against an empty
    // events tree rather than rejecting on a seq-conflict against an
    // off-by-one baseline.
    const dataDir = await makeTempDir("repo-store-adapter-first-seq-");
    const repoId: RepoId = {
      kind: "workflow-run",
      id: "deployment-first-seq",
    };
    const principal = WORKFLOW_PROCESS_PRINCIPAL;
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "run-first-seq";
    await expect(
      adapter.append(runId, freshRunStarted(runId, 1)),
    ).resolves.toBeUndefined();
    const events = await adapter.read(runId);
    expect(events.map((e) => e.seq)).toEqual([1]);
    expect(events[0]?.kind).toBe("RunStarted");
  });
});

describe("workflow-host RepoStore adapter — subscribe", () => {
  // The child's proxy store has no replay, so the substrate is only ever asked
  // for a tail from head.
  async function subscribeHarness(name: string) {
    const dataDir = await makeTempDir(`repo-store-adapter-${name}-`);
    const repoId: RepoId = { kind: "workflow-run", id: `deployment-${name}` };
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await substrate.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const froms: unknown[] = [];
    type ReadHold = {
      pinned: "before-commits" | "after-commits";
      reached: PromiseWithResolvers<undefined>;
      release: PromiseWithResolvers<undefined>;
    };
    let readHold: ReadHold | undefined;
    const adapter = createWorkflowRunRepoStore({
      substrate: {
        ...substrate,
        subscribe(principal, id, ref, opts) {
          froms.push(opts.from);
          return substrate.subscribe(principal, id, ref, opts);
        },
        async openCommittedReads(...args) {
          const hold = readHold;
          readHold = undefined;
          if (hold === undefined) return substrate.openCommittedReads(...args);
          if (hold.pinned === "before-commits") {
            const reads = await substrate.openCommittedReads(...args);
            hold.reached.resolve(undefined);
            await hold.release.promise;
            return reads;
          }
          hold.reached.resolve(undefined);
          await hold.release.promise;
          return substrate.openCommittedReads(...args);
        },
      },
      repoId,
      principal: WORKFLOW_PROCESS_PRINCIPAL,
      ref: REF,
    });
    // Holds the next committed read, with its commit pinned before or after
    // whatever the test commits while it is held.
    const holdNextRead = (pinned: ReadHold["pinned"]) => {
      const hold: ReadHold = {
        pinned,
        reached: Promise.withResolvers(),
        release: Promise.withResolvers(),
      };
      readHold = hold;
      return {
        reached: hold.reached.promise,
        release: () => hold.release.resolve(undefined),
      };
    };
    return { adapter, froms, holdNextRead };
  }

  test("a seq replays the run's committed events from there, then goes live", async () => {
    const { adapter, froms } = await subscribeHarness("replay");
    const runId = "run-replay";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(3));
    await adapter.append("run-other", freshRunStarted("run-other", 1));

    const abort = new AbortController();
    const iter = adapter.subscribe(runId, {
      signal: abort.signal,
      from: { seq: 2 },
    });
    expect((await iter.next()).value?.seq).toBe(2);
    expect((await iter.next()).value?.seq).toBe(3);
    const live = iter.next();
    await adapter.append("run-other", freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(4));
    expect((await live).value?.seq).toBe(4);
    expect(froms).toEqual(["head"]);
    abort.abort();
  });

  // Two commits land while the replay's read is held, and a third once the
  // consumer is live: a commit delivered twice would come ahead of the third.
  async function replayAcrossCommits(
    pinned: "before-commits" | "after-commits",
  ) {
    const { adapter, holdNextRead } = await subscribeHarness(
      `during-read-${pinned}`,
    );
    const runId = "run-during-read";
    await adapter.append(runId, freshRunStarted(runId, 1));

    const abort = new AbortController();
    const iter = adapter.subscribe(runId, {
      signal: abort.signal,
      from: { seq: 1 },
    });
    const held = holdNextRead(pinned);
    const first = iter.next();
    await held.reached;
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(3));
    held.release();

    const seqs = [(await first).value?.seq];
    seqs.push((await iter.next()).value?.seq);
    seqs.push((await iter.next()).value?.seq);
    const live = iter.next();
    await adapter.append(runId, freshStepStarted(4));
    seqs.push((await live).value?.seq);
    const next = iter.next();
    abort.abort();
    expect((await next).done).toBe(true);
    return seqs;
  }

  test("commits the replay's read missed reach the consumer from the tail", async () => {
    expect(await replayAcrossCommits("before-commits")).toEqual([1, 2, 3, 4]);
  });

  test("commits both the replay's read and the tail hold reach the consumer once", async () => {
    expect(await replayAcrossCommits("after-commits")).toEqual([1, 2, 3, 4]);
  });

  test("head replays nothing", async () => {
    const { adapter } = await subscribeHarness("head");
    const runId = "run-head";
    await adapter.append(runId, freshRunStarted(runId, 1));

    const abort = new AbortController();
    const iter = adapter.subscribe(runId, {
      signal: abort.signal,
      from: "head",
    });
    const live = iter.next();
    await adapter.append(runId, freshStepStarted(2));
    expect((await live).value?.seq).toBe(2);
    abort.abort();
  });

  test("a consumer that returns during the replay closes the iterator", async () => {
    const { adapter } = await subscribeHarness("return");
    const runId = "run-return";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));

    const iter = adapter.subscribe(runId, {
      signal: new AbortController().signal,
      from: { seq: 1 },
    });
    expect((await iter.next()).value?.seq).toBe(1);
    await iter.return?.();
    expect((await iter.next()).done).toBe(true);
  });

  test("an abort during the replay ends the iterator without a throw", async () => {
    const { adapter } = await subscribeHarness("abort");
    const runId = "run-abort";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));

    const abort = new AbortController();
    const iter = adapter.subscribe(runId, {
      signal: abort.signal,
      from: { seq: 1 },
    });
    expect((await iter.next()).value?.seq).toBe(1);
    abort.abort();
    expect((await iter.next()).done).toBe(true);
  });

  test("a replayed event counts as a delivery until the consumer comes back", async () => {
    const { adapter } = await subscribeHarness("delivery");
    const runId = "run-delivery";
    await adapter.append(runId, freshRunStarted(runId, 1));

    const abort = new AbortController();
    const iter = adapter.subscribe(runId, {
      signal: abort.signal,
      from: { seq: 1 },
    });
    const first = iter.next();
    expect(isQuiet()).toBe(false);
    await first;
    expect(isQuiet()).toBe(false);
    const live = iter.next();
    await whenDelivered();
    expect(isQuiet()).toBe(true);
    abort.abort();
    expect((await live).done).toBe(true);
  });
});

describe("workflow-host RepoStore adapter — permissive handler smoke", () => {
  test("write+read round-trip via permissive handler preserves event fields", async () => {
    const dataDir = await makeTempDir("repo-store-adapter-smoke-");
    const repoId: RepoId = { kind: "skill", id: "deployment-smoke" };
    const principal: Principal = { kind: "test" };
    const permissive: KindHandler = {
      kind: "skill",
      directoryPrefix: "smoke",
      validatePush(): ValidatePushResult {
        return { ok: true };
      },
      onRefUpdated() {
        /* no-op */
      },
    };
    const substrate = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
      handlers: { skill: permissive },
      authorize: allowAll,
    });
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });

    const runId = "smoke-run";
    const original = freshRunStarted(runId, 1);
    await adapter.append(runId, original);
    const events = await adapter.read(runId);
    expect(events).toHaveLength(1);
    const restored = events[0];
    if (restored === undefined) throw new Error("unreachable");
    expect(restored.kind).toBe("RunStarted");
    expect(restored.seq).toBe(1);
    if (restored.kind !== "RunStarted") throw new Error("unreachable");
    expect(restored.runId).toBe(runId);
    expect(restored.definitionHash).toBe("definition-hash");
  });
});

describe("workflow-host RepoStore adapter — staged run grants", () => {
  async function stagedSubstrate(prefix: string) {
    const repoId: RepoId = { kind: "workflow-run", id: "deployment-grants" };
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeTempDir(prefix),
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await store.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    const writes: string[] = [];
    // Set to make the next write commit and then throw, as a write whose
    // reply is lost does.
    const replies = { loseNext: false };
    const substrate: typeof store = {
      ...store,
      writeTreeDelta: async (principal, id, ref, args) => {
        writes.push(args.message);
        const result = await store.writeTreeDelta(principal, id, ref, args);
        if (replies.loseNext) {
          replies.loseNext = false;
          throw new Error("reply lost");
        }
        return result;
      },
    };
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal: WORKFLOW_PROCESS_PRINCIPAL,
      ref: REF,
    });
    const grantsFile = (runId: string): Promise<string> =>
      fs.promises.readFile(
        path.join(store.getRepoDir(repoId), workflowRunGrantsPath(runId)),
        "utf8",
      );
    return { substrate, repoId, adapter, writes, replies, grantsFile };
  }

  test("a run's staged grants land in the commit of its first events", async () => {
    const { substrate, repoId, adapter, writes } = await stagedSubstrate(
      "repo-store-adapter-grants-",
    );
    const runId = "run-grants";
    const grants = [{ resource: "thing", action: "read" }];
    stageRunGrants(substrate, repoId, runId, grants);
    expect(readStagedRunGrants(substrate, repoId, runId)).toEqual(grants);

    await adapter.appendBatch(runId, [
      freshRunStarted(runId, 1),
      freshStepStarted(2),
    ]);
    expect(writes).toEqual([
      `append 2 workflow events RunStarted..StepStarted for run ${runId}`,
    ]);
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: repoId.id,
        runId,
      }),
    ).toEqual(grants);
    expect(readStagedRunGrants(substrate, repoId, runId)).toBeUndefined();

    // A later append leaves the grants file as it is.
    await adapter.append(runId, freshRunCompleted(3));
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: repoId.id,
        runId,
      }),
    ).toEqual(grants);
  });

  test("a first append that fails keeps the grants staged for the next one", async () => {
    const { substrate, repoId, adapter } = await stagedSubstrate(
      "repo-store-adapter-grants-retry-",
    );
    const runId = "run-grants-retry";
    const grants = [{ resource: "thing", action: "read" }];
    stageRunGrants(substrate, repoId, runId, grants);
    await expect(
      adapter.append(runId, freshRunStarted(runId, 2)),
    ).rejects.toThrow("seq conflict");
    expect(readStagedRunGrants(substrate, repoId, runId)).toEqual(grants);

    await adapter.append(runId, freshRunStarted(runId, 1));
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: repoId.id,
        runId,
      }),
    ).toEqual(grants);
    expect(readStagedRunGrants(substrate, repoId, runId)).toBeUndefined();
  });

  test("grants staged for a run whose log already holds events fail its append", async () => {
    const { substrate, repoId, adapter } = await stagedSubstrate(
      "repo-store-adapter-grants-late-",
    );
    const runId = "run-grants-late";
    await adapter.append(runId, freshRunStarted(runId, 1));
    stageRunGrants(substrate, repoId, runId, []);
    await expect(adapter.append(runId, freshStepStarted(2))).rejects.toThrow(
      "whose log already holds events",
    );
    expect(await adapter.read(runId)).toHaveLength(1);
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: repoId.id,
        runId,
      }),
    ).toBeUndefined();
  });

  test("an append after a first append whose reply is lost finds the grants committed and unstages them", async () => {
    const { substrate, repoId, adapter, replies, grantsFile } =
      await stagedSubstrate("repo-store-adapter-grants-lost-reply-");
    const runId = "run-grants-lost-reply";
    const grants = [{ resource: "thing", action: "read" }];
    stageRunGrants(substrate, repoId, runId, grants);
    replies.loseNext = true;
    await expect(
      adapter.append(runId, freshRunStarted(runId, 1)),
    ).rejects.toThrow("reply lost");
    expect(readStagedRunGrants(substrate, repoId, runId)).toEqual(grants);
    const committed = await grantsFile(runId);

    await adapter.append(runId, freshStepStarted(2));
    expect(await adapter.read(runId)).toHaveLength(2);
    expect(await grantsFile(runId)).toBe(committed);
    expect(readStagedRunGrants(substrate, repoId, runId)).toBeUndefined();

    await adapter.append(runId, freshRunCompleted(3));
    expect(await adapter.read(runId)).toHaveLength(3);
  });

  test("grants staged with other bytes than the committed file fail an append to a log with events", async () => {
    const { substrate, repoId, adapter, grantsFile } = await stagedSubstrate(
      "repo-store-adapter-grants-differ-",
    );
    const runId = "run-grants-differ";
    const grants = [{ resource: "thing", action: "read" }];
    stageRunGrants(substrate, repoId, runId, grants);
    await adapter.append(runId, freshRunStarted(runId, 1));
    const committed = await grantsFile(runId);

    const otherGrants = [{ resource: "thing", action: "write" }];
    stageRunGrants(substrate, repoId, runId, otherGrants);
    await expect(adapter.append(runId, freshStepStarted(2))).rejects.toThrow(
      "whose log already holds events",
    );
    expect(await adapter.read(runId)).toHaveLength(1);
    expect(await grantsFile(runId)).toBe(committed);
    expect(readStagedRunGrants(substrate, repoId, runId)).toEqual(otherGrants);
  });
});

describe("workflow-host RepoStore adapter — read cache", () => {
  const repoId: RepoId = { kind: "skill", id: "deployment-read-cache" };

  // A substrate whose committed reads record every blob they read. The
  // permissive handler lets a test rewrite or drop committed events.
  async function countingSubstrate() {
    const permissive: KindHandler = {
      kind: "skill",
      directoryPrefix: "read-cache",
      validatePush: (): ValidatePushResult => ({ ok: true }),
      onRefUpdated: () => undefined,
    };
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeTempDir("repo-store-adapter-read-cache-"),
      signingKey,
      handlers: { skill: permissive },
      authorize: allowAll,
    });
    const blobReads: string[] = [];
    const substrate: typeof store = {
      ...store,
      openCommittedReads: async (...args) => {
        const reads = await store.openCommittedReads(...args);
        if (reads === null) return null;
        return {
          ...reads,
          readBlobByOid: (oid) => {
            blobReads.push(oid);
            return reads.readBlobByOid(oid);
          },
        };
      },
    };
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal: { kind: "test" },
      ref: REF,
    });
    return { store, adapter, blobReads };
  }

  test("a later read reads only the events added since the previous one", async () => {
    const { adapter, blobReads } = await countingSubstrate();
    const runId = "run-1";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    expect(await adapter.read(runId)).toHaveLength(2);
    expect(blobReads).toHaveLength(2);

    blobReads.length = 0;
    await adapter.append(runId, freshStepStarted(3));
    expect((await adapter.read(runId)).map((e) => e.seq)).toEqual([1, 2, 3]);
    expect(blobReads).toHaveLength(1);

    blobReads.length = 0;
    expect(await adapter.read(runId)).toHaveLength(3);
    expect(blobReads).toHaveLength(0);
  });

  test("a read after a seq returns and reads only the later events", async () => {
    const { adapter, blobReads } = await countingSubstrate();
    const runId = "run-after";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(3));
    expect(await adapter.read(runId)).toHaveLength(3);

    blobReads.length = 0;
    await adapter.append(runId, freshStepStarted(4));
    expect((await adapter.read(runId, 2)).map((e) => e.seq)).toEqual([3, 4]);
    expect(blobReads).toHaveLength(1);

    // The events the hinted read skipped stay parsed for a whole read.
    blobReads.length = 0;
    expect((await adapter.read(runId)).map((e) => e.seq)).toEqual([1, 2, 3, 4]);
    expect(blobReads).toHaveLength(0);
  });

  test("a read after a seq equals the whole read without the events at or below it", async () => {
    const { adapter } = await countingSubstrate();
    const runId = "run-after-each";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(3));
    await adapter.append(runId, freshRunCompleted(4));
    const whole = await adapter.read(runId);
    for (const event of whole) {
      expect(await adapter.read(runId, event.seq)).toEqual(
        whole.filter((later) => later.seq > event.seq),
      );
    }
  });

  test("a read after a seq throws when the ref holds no commit, and a whole read returns no events", async () => {
    const { adapter } = await countingSubstrate();
    const runId = "run-after-no-ref";

    await expect(adapter.read(runId, 1)).rejects.toThrow(
      "which its log does not hold",
    );
    expect(await adapter.read(runId)).toEqual([]);
  });

  test("a read after a seq the log no longer holds throws", async () => {
    const { store, adapter } = await countingSubstrate();
    const runId = "run-after-rewind";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(3));
    expect(await adapter.read(runId)).toHaveLength(3);

    await store.writeTreeDelta({ kind: "test" }, repoId, REF, {
      computeDelta: async () => ({
        puts: {},
        deletes: [runEventPath(runId, 3)],
      }),
      changedPathPrefixes: undefined,
      message: "rewind",
    });

    await expect(adapter.read(runId, 3)).rejects.toThrow(
      "which its log does not hold",
    );
  });

  test("a read after an ended run's last seq drops its cached log", async () => {
    const { store, adapter, blobReads } = await countingSubstrate();
    const runId = "run-ended-elsewhere";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    expect(await adapter.read(runId)).toHaveLength(2);

    // Another writer ends the run, and a caller that learned its last seq
    // reads after it.
    await store.writeTreeDelta({ kind: "test" }, repoId, REF, {
      computeDelta: async () => ({
        puts: {
          [runEventPath(runId, 3)]: JSON.stringify(
            workflowEventToOnDisk(freshRunCompleted(3), 3),
          ),
        },
        deletes: [],
      }),
      changedPathPrefixes: undefined,
      message: "end",
    });
    expect(await adapter.read(runId, 3)).toEqual([]);

    blobReads.length = 0;
    expect(await adapter.read(runId)).toHaveLength(3);
    expect(blobReads).toHaveLength(3);
  });

  test("a read follows the listing when a committed event changes or goes", async () => {
    const { store, adapter } = await countingSubstrate();
    const runId = "run-2";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshStepStarted(2));
    await adapter.append(runId, freshStepStarted(3));
    expect(await adapter.read(runId)).toHaveLength(3);

    const replaced = { ...freshStepStarted(2), stepId: "step-b" };
    await store.writeTreeDelta({ kind: "test" }, repoId, REF, {
      computeDelta: async () => ({
        puts: {
          [runEventPath(runId, 2)]: JSON.stringify(
            workflowEventToOnDisk(replaced, 2),
          ),
        },
        deletes: [runEventPath(runId, 3)],
      }),
      changedPathPrefixes: undefined,
      message: "rewind",
    });

    const events = await adapter.read(runId);
    expect(events.map((e) => e.seq)).toEqual([1, 2]);
    const second = events[1];
    if (second?.kind !== "StepStarted") throw new Error("unreachable");
    expect(second.stepId).toBe("step-b");
  });

  test("a caller that changes a read event does not change a later read", async () => {
    const { adapter } = await countingSubstrate();
    const runId = "run-3";
    await adapter.append(runId, freshRunStarted(runId, 1));
    const [first] = await adapter.read(runId);
    if (first?.kind !== "RunStarted") throw new Error("unreachable");
    first.trigger.payload = { changed: true };

    const [second] = await adapter.read(runId);
    if (second?.kind !== "RunStarted") throw new Error("unreachable");
    expect(second.trigger.payload).toEqual({});
  });

  test("an ended run keeps no cached log", async () => {
    const { adapter, blobReads } = await countingSubstrate();
    const runId = "run-4";
    await adapter.append(runId, freshRunStarted(runId, 1));
    await adapter.append(runId, freshRunCompleted(2));
    for (let read = 0; read < 2; read++) {
      blobReads.length = 0;
      expect(await adapter.read(runId)).toHaveLength(2);
      expect(blobReads).toHaveLength(2);
    }
  });

  test("an append that ends a run drops its cached log", async () => {
    const { adapter, blobReads } = await countingSubstrate();
    const runId = "run-5";
    await adapter.append(runId, freshRunStarted(runId, 1));
    expect(await adapter.read(runId)).toHaveLength(1);

    await adapter.append(runId, freshRunCompleted(2));
    blobReads.length = 0;
    expect(await adapter.read(runId)).toHaveLength(2);
    expect(blobReads).toHaveLength(2);
  });

  test("an append that ends a run with a step-state change drops its cached log", async () => {
    const { adapter, blobReads } = await countingSubstrate();
    const runId = "run-7";
    await adapter.append(runId, freshRunStarted(runId, 1));
    expect(await adapter.read(runId)).toHaveLength(1);

    const stateDir = workflowRunStepStatePrefix(runId, "s");
    await adapter.appendBatchWithStepState(runId, [freshRunCompleted(2)], {
      changedPathPrefixes: [stateDir],
      compute: () =>
        Promise.resolve({ puts: { [`${stateDir}note`]: "x" }, deletes: [] }),
    });
    blobReads.length = 0;
    expect(await adapter.read(runId)).toHaveLength(2);
    expect(blobReads).toHaveLength(2);
  });

  test("a read that finds a run sealed drops its cached log", async () => {
    const { store, adapter, blobReads } = await countingSubstrate();
    const runId = "run-6";
    const live = [freshRunStarted(runId, 1), freshStepStarted(2)];
    for (const event of live) await adapter.append(runId, event);
    expect(await adapter.read(runId)).toHaveLength(2);

    const perEvent = Object.fromEntries(
      live.map((e) => [
        runEventPath(runId, e.seq),
        JSON.stringify(workflowEventToOnDisk(e, e.seq)),
      ]),
    );
    const combinedPath = `runs/${runId}/${WORKFLOW_RUN_EVENTS_FILE}`;
    const combined = [
      ...Object.values(perEvent),
      JSON.stringify(workflowEventToOnDisk(freshRunCompleted(3), 3)),
    ]
      .map((line) => `${line}\n`)
      .join("");
    await store.writeTreeDelta({ kind: "test" }, repoId, REF, {
      computeDelta: async () => ({
        puts: { [combinedPath]: combined },
        deletes: Object.keys(perEvent),
      }),
      changedPathPrefixes: undefined,
      message: "seal",
    });
    expect(await adapter.read(runId)).toHaveLength(3);

    // The restored files keep their old oids, so a log the sealed read
    // kept would serve them without a read.
    await store.writeTreeDelta({ kind: "test" }, repoId, REF, {
      computeDelta: async () => ({ puts: perEvent, deletes: [combinedPath] }),
      changedPathPrefixes: undefined,
      message: "unseal",
    });
    blobReads.length = 0;
    expect(await adapter.read(runId)).toHaveLength(2);
    expect(blobReads).toHaveLength(2);
  });
});

describe("readRunEventSummary", () => {
  const repoId: RepoId = { kind: "workflow-run", id: "summary-deployment" };

  // A parent tree whose event blobs are the given bodies by object id,
  // recording every blob it is asked to read.
  function priorWith(blobs: Record<string, object>) {
    const read: string[] = [];
    return {
      read,
      prior: {
        listDirOids: async () => [],
        readBlobByOid: async (oid: string) => {
          read.push(oid);
          const body = blobs[oid];
          if (body === undefined) throw new Error(`no blob ${oid}`);
          return new TextEncoder().encode(JSON.stringify(body));
        },
      },
    };
  }

  function storeKey() {
    return createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: os.tmpdir(),
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
  }

  const blobs = {
    a: { seq: 1, type: "RunStarted" },
    b: { seq: 2, type: "SignalReceived", signalId: "s-1" },
    c: { seq: 3, type: "TimerFired", timerId: "t-1" },
    x: { seq: 2, type: "SignalReceived", signalId: "s-2" },
    end: { seq: 4, type: "RunCompleted" },
  };
  const at = (seq: number, oid: string): PriorRunEvent => ({ seq, oid });

  test("a later call reads only the events past the previous one", async () => {
    const substrate = storeKey();
    const first = priorWith(blobs);
    await readRunEventSummary(
      substrate,
      repoId,
      "run-a",
      [at(1, "a"), at(2, "b")],
      first.prior,
    );
    expect(first.read.sort()).toEqual(["a", "b"]);

    const second = priorWith(blobs);
    const summary = await readRunEventSummary(
      substrate,
      repoId,
      "run-a",
      [at(1, "a"), at(2, "b"), at(3, "c")],
      second.prior,
    );
    expect(second.read).toEqual(["c"]);
    expect([...summary.signalIds]).toEqual(["s-1"]);
    expect([...summary.timerFiredIds]).toEqual(["t-1"]);
    expect(summary.terminal).toBe(false);
  });

  test("a listing that no longer holds the cursor's blob is read again in full", async () => {
    const substrate = storeKey();
    await readRunEventSummary(
      substrate,
      repoId,
      "run-b",
      [at(1, "a"), at(2, "b")],
      priorWith(blobs).prior,
    );

    const replaced = priorWith(blobs);
    const summary = await readRunEventSummary(
      substrate,
      repoId,
      "run-b",
      [at(1, "a"), at(2, "x")],
      replaced.prior,
    );
    expect(replaced.read.sort()).toEqual(["a", "x"]);
    expect([...summary.signalIds]).toEqual(["s-2"]);
  });

  test("an ended run is known from its last event and keeps no summary", async () => {
    const substrate = storeKey();
    const events = [at(1, "a"), at(2, "b"), at(3, "c"), at(4, "end")];
    for (let call = 0; call < 2; call++) {
      const ended = priorWith(blobs);
      const summary = await readRunEventSummary(
        substrate,
        repoId,
        "run-c",
        events,
        ended.prior,
      );
      expect(summary.terminal).toBe(true);
      expect(ended.read).toEqual(["end"]);
    }
  });
});

const STEP_METADATA: StepStateMetadata = {
  pendingOperations: [],
  tokenUsage: { input: 0, output: 0, cacheRead: 0, cacheWrite: 0, thinking: 0 },
  connectorState: null,
  parkedReplyTargets: {},
  invocation: {
    runId: "deployment-step-state",
    stepId: "converse",
    attempt: 0,
  },
};

function userTurn(text: string) {
  return {
    role: "user" as const,
    content: [{ type: "text" as const, text }],
    timestamp: 0,
  };
}

// The step-state change a mirror makes: one entry.
function entryDelta(
  stateDir: string,
  n: number,
  turns: readonly unknown[],
): StepStateDelta & { computed: () => boolean } {
  let computed = false;
  return {
    computed: () => computed,
    changedPathPrefixes: [
      stepStateEntryBucketPrefix(stateDir, stepStateEntryBucket(n)),
    ],
    compute: async () => {
      computed = true;
      return {
        puts: {
          [stepStateEntryPath(stateDir, n)]: serializeStepStateEntry(
            turns,
            STEP_METADATA,
          ),
        },
        deletes: [],
      };
    },
  };
}

describe("workflow-host RepoStore adapter — events with a step-state change", () => {
  const TOP_RUN = "deployment-step-state";
  const STEP_ID = "converse";
  const STATE_DIR = workflowRunStepStatePrefix(TOP_RUN, STEP_ID);
  const repoId: RepoId = { kind: "workflow-run", id: TOP_RUN };
  // The principal is anchored on the top-level run.
  const principalShape = { kind: "workflow-process", anchorRunId: TOP_RUN };
  const principal: Principal = principalShape;

  async function setup(prefix: string) {
    const store = createRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: await makeTempDir(prefix),
      signingKey,
      handlers: { "workflow-run": workflowRunKindHandler },
      authorize: allowAll,
    });
    await store.writeTree({ kind: "hub" }, repoId, REF, {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "genesis",
    });
    let writes = 0;
    const substrate: typeof store = {
      ...store,
      writeTreeDelta: (...args) => {
        writes += 1;
        return store.writeTreeDelta(...args);
      },
    };
    const adapter = createWorkflowRunRepoStore({
      substrate,
      repoId,
      principal,
      ref: REF,
    });
    const head = async (): Promise<string> => {
      const sha = await store.resolveRef({ kind: "hub" }, repoId, REF);
      if (sha === null) throw new Error("no head");
      return sha;
    };
    const parentsOf = async (sha: string): Promise<string[]> =>
      (
        await git.readCommit({
          fs,
          dir: store.getRepoDir(repoId),
          oid: sha,
        })
      ).commit.parent;
    const state = () =>
      readStepState({
        substrate: store,
        workflowRunRepoId: repoId,
        workflowRunRef: REF,
        principal,
        runId: TOP_RUN,
        stepId: STEP_ID,
      });
    return {
      store,
      substrate,
      adapter,
      head,
      parentsOf,
      state,
      writes: () => writes,
    };
  }

  test("one commit holds the events and the step-state change", async () => {
    const { adapter, head, parentsOf, state, writes } = await setup(
      "repo-store-adapter-step-state-",
    );
    await adapter.append(TOP_RUN, freshRunStarted(TOP_RUN, 1));
    const before = await head();
    const writesBefore = writes();

    await adapter.appendBatchWithStepState(
      TOP_RUN,
      [freshStepStarted(2), freshRunCompleted(3)],
      entryDelta(STATE_DIR, 0, [userTurn("hello")]),
    );

    expect(writes() - writesBefore).toBe(1);
    expect(await parentsOf(await head())).toEqual([before]);
    expect((await adapter.read(TOP_RUN)).map((e) => e.seq)).toEqual([1, 2, 3]);
    const committed = await state();
    expect(committed?.turns).toEqual([userTurn("hello")]);
    expect(committed?.entryNumbers).toEqual([0]);
  });

  test("a child run's events land with the top-level run's step state", async () => {
    const { adapter, head, parentsOf, state } = await setup(
      "repo-store-adapter-step-state-child-",
    );
    const childRun = "child-run";
    await adapter.append(childRun, freshRunStarted(childRun, 1));
    const before = await head();

    await adapter.appendBatchWithStepState(
      childRun,
      [freshStepStarted(2)],
      entryDelta(STATE_DIR, 0, [userTurn("from a child")]),
    );

    expect(await parentsOf(await head())).toEqual([before]);
    expect((await adapter.read(childRun)).map((e) => e.kind)).toEqual([
      "RunStarted",
      "StepStarted",
    ]);
    expect(await adapter.read(TOP_RUN)).toEqual([]);
    expect((await state())?.turns).toEqual([userTurn("from a child")]);
  });

  test("events that conflict on seq leave neither the events nor the state", async () => {
    const { adapter, head, state } = await setup(
      "repo-store-adapter-step-state-seq-",
    );
    await adapter.append(TOP_RUN, freshRunStarted(TOP_RUN, 1));
    const before = await head();
    const delta = entryDelta(STATE_DIR, 0, [userTurn("x")]);

    const conflict = await adapter
      .appendBatchWithStepState(TOP_RUN, [freshStepStarted(1)], delta)
      .then(
        () => null,
        (cause: unknown) => cause,
      );
    if (!(conflict instanceof RunEventSeqConflictError)) {
      throw new Error(`expected a seq conflict, got ${String(conflict)}`);
    }
    expect(conflict.expected).toBe(2);
    expect(conflict.supplied).toBe(1);
    expect(delta.computed()).toBe(false);

    expect(await head()).toBe(before);
    expect(await adapter.read(TOP_RUN)).toHaveLength(1);
    expect(await state()).toBeNull();
  });

  test("a change that writes outside its own prefixes fails and nothing lands", async () => {
    const { adapter, head, state } = await setup(
      "repo-store-adapter-step-state-scope-",
    );
    await adapter.append(TOP_RUN, freshRunStarted(TOP_RUN, 1));
    const before = await head();
    const inner = entryDelta(STATE_DIR, 0, [userTurn("x")]);
    const escaping: StepStateDelta = {
      changedPathPrefixes: inner.changedPathPrefixes,
      compute: async (prior) => {
        const change = await inner.compute(prior);
        return {
          puts: {
            ...change.puts,
            [runEventPath(TOP_RUN, 3)]: JSON.stringify(
              workflowEventToOnDisk(freshRunCompleted(3), 3),
            ),
          },
          deletes: change.deletes,
        };
      },
    };

    await expect(
      adapter.appendBatchWithStepState(
        TOP_RUN,
        [freshStepStarted(2)],
        escaping,
      ),
    ).rejects.toThrow("under none of its prefixes");

    expect(await head()).toBe(before);
    expect(await adapter.read(TOP_RUN)).toHaveLength(1);
    expect(await state()).toBeNull();
  });

  for (const [name, prefix] of [
    ["the run directory", `runs/${TOP_RUN}/`],
    ["the events directory", `runs/${TOP_RUN}/events/`],
  ] as const) {
    test(`a change whose prefix is ${name} fails before the write and nothing lands`, async () => {
      const { adapter, head, state, writes } = await setup(
        "repo-store-adapter-step-state-prefix-",
      );
      await adapter.append(TOP_RUN, freshRunStarted(TOP_RUN, 1));
      const before = await head();
      const writesBefore = writes();
      const inner = entryDelta(STATE_DIR, 0, [userTurn("x")]);
      const broad: StepStateDelta = {
        changedPathPrefixes: [prefix],
        compute: async (prior) => {
          const change = await inner.compute(prior);
          return {
            puts: {
              ...change.puts,
              [runEventPath(TOP_RUN, 2)]: JSON.stringify(
                workflowEventToOnDisk(freshRunCompleted(2), 2),
              ),
            },
            deletes: change.deletes,
          };
        },
      };

      await expect(
        adapter.appendBatchWithStepState(TOP_RUN, [freshStepStarted(2)], broad),
      ).rejects.toThrow("not under a run's steps/ directory");

      expect(inner.computed()).toBe(false);
      expect(writes()).toBe(writesBefore);
      expect(await head()).toBe(before);
      expect(await adapter.read(TOP_RUN)).toHaveLength(1);
      expect(await state()).toBeNull();
    });
  }

  test("a change with no events throws and writes nothing", async () => {
    const { adapter, head, state, writes } = await setup(
      "repo-store-adapter-step-state-empty-",
    );
    await adapter.append(TOP_RUN, freshRunStarted(TOP_RUN, 1));
    const before = await head();
    const writesBefore = writes();

    await expect(
      adapter.appendBatchWithStepState(
        TOP_RUN,
        [],
        entryDelta(STATE_DIR, 0, [userTurn("x")]),
      ),
    ).rejects.toThrow("must commit with at least one event");

    expect(writes()).toBe(writesBefore);
    expect(await head()).toBe(before);
    expect(await state()).toBeNull();
  });

  test("a run's staged grants land in a commit with a step-state change", async () => {
    const { substrate, adapter, head, parentsOf, state } = await setup(
      "repo-store-adapter-step-state-grants-",
    );
    const childRun = "child-grants";
    const grants = [{ resource: "thing", action: "read" }];
    stageRunGrants(substrate, repoId, childRun, grants);
    await adapter.append(TOP_RUN, freshRunStarted(TOP_RUN, 1));
    const before = await head();

    await adapter.appendBatchWithStepState(
      childRun,
      [freshRunStarted(childRun, 1), freshStepStarted(2)],
      entryDelta(STATE_DIR, 0, [userTurn("granted")]),
    );

    expect(await parentsOf(await head())).toEqual([before]);
    expect(
      await readRunGrants({
        repoStore: substrate,
        anchorRunId: repoId.id,
        runId: childRun,
      }),
    ).toEqual(grants);
    expect(readStagedRunGrants(substrate, repoId, childRun)).toBeUndefined();
    expect((await state())?.turns).toEqual([userTurn("granted")]);
  });
});
