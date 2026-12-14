import { afterAll, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  stepStateSpillPath,
  workflowRunStepStatePrefix,
} from "@intx/hub-sessions/substrate";
import type { RepoId } from "@intx/hub-sessions/substrate";
import { createBlobReader, toolOutputKey } from "@intx/types/blob-reader";
import type { ConnectorThreadState } from "@intx/types/context-store";
import type { CycleRecord } from "@intx/types/cycle-record";
import { emptyTokenUsage } from "@intx/types/conversation";
import { emptyCycleRecord } from "@intx/types/testing";

import { createMemoryContextStore } from "./memory-context-store";
import { createStubRepoStore } from "./testing/stub-repo-store";

const REPO_ID: RepoId = { kind: "workflow-run", id: "memory-store" };
const STATE_DIR = workflowRunStepStatePrefix("run_memory-store", "reply");

const tempDirs: string[] = [];

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

async function makeStore(
  connectorState: () => ConnectorThreadState | null = () => null,
  onCommit: (cycle: CycleRecord) => Promise<void> = () => Promise.resolve(),
) {
  const baseDir = await fs.mkdtemp(path.join(os.tmpdir(), "memory-store-"));
  tempDirs.push(baseDir);
  const store = createMemoryContextStore({
    substrate: createStubRepoStore(baseDir),
    workflowRunRepoId: REPO_ID,
    workflowRunRef: "refs/heads/main",
    principal: { kind: "workflow-process" },
    stateDir: STATE_DIR,
    stepId: "reply",
    connectorState,
    onCommit,
  });
  /** Commit `bytes` as a spill of the step in the stub's repo. */
  async function commitSpill(bytes: Uint8Array): Promise<string> {
    const key = await toolOutputKey(bytes);
    const spillPath = stepStateSpillPath(STATE_DIR, key);
    if (spillPath === null) throw new Error("a content key names a spill");
    const file = path.join(baseDir, REPO_ID.kind, REPO_ID.id, spillPath);
    await fs.mkdir(path.dirname(file), { recursive: true });
    await fs.writeFile(file, bytes);
    return key;
  }
  return { store, commitSpill, baseDir };
}

const encode = (text: string) => new TextEncoder().encode(text);

describe("createMemoryContextStore", () => {
  test("refuses a spill whose key is not a content hash", async () => {
    const { store } = await makeStore();

    await expect(store.writeBlob("call-1", encode("output"))).rejects.toThrow(
      /is not "sha256-" and 64 lowercase hex characters/,
    );
    expect(store.spills().size).toBe(0);
  });

  test("reads a spill it holds and hands it to the settle", async () => {
    const { store } = await makeStore();
    const bytes = encode("the output");
    const key = await toolOutputKey(bytes);
    await store.writeBlob(key, bytes, "text/plain");

    expect(await store.readBlob(key)).toEqual(bytes);
    expect([...store.spills()]).toEqual([[key, bytes]]);
  });

  test("reads a spill the step committed in the workflow-run repo", async () => {
    const { store, commitSpill } = await makeStore();
    const bytes = encode("an earlier invocation's output");
    const key = await commitSpill(bytes);

    expect(await store.readBlob(key)).toEqual(bytes);
    expect(store.spills().size).toBe(0);
  });

  test("reads a key of another shape, or a spill the repo does not hold, as not found", async () => {
    const { store } = await makeStore();

    await expect(store.readBlob("call-1")).rejects.toThrow(
      'Blob not found for key: "call-1"',
    );
    const missing = await toolOutputKey(encode("never written"));
    await expect(store.readBlob(missing)).rejects.toThrow(
      `Blob not found for key: "${missing}"`,
    );
  });

  // A `tool-output:///` URI reaches the store from the model through the
  // read tool, so its key is untrusted.
  test("reads a key from a tool output URI only as a spill of the step", async () => {
    const { store, baseDir } = await makeStore();
    const repoDir = path.join(baseDir, REPO_ID.kind, REPO_ID.id);
    await fs.mkdir(path.join(repoDir, STATE_DIR), { recursive: true });
    await fs.writeFile(path.join(repoDir, "secret"), "s");
    const reader = createBlobReader(store);
    const hex = "a".repeat(64);

    for (const uri of [
      "tool-output:///..%2F..%2Fsecret",
      `tool-output:///sha256-${hex}%2F..`,
      `tool-output:///sha256-${hex.toUpperCase()}`,
      "tool-output:///__proto__",
      "tool-output:///constructor",
      `tool-output:///sha256-${hex}%0A`,
    ]) {
      await expect(reader.read(uri)).rejects.toThrow(/not found/);
    }
  });

  test("keeps the turns and metadata it was seeded with and each write after", async () => {
    const { store } = await makeStore();
    const turn = {
      role: "user" as const,
      content: [{ type: "text" as const, text: "hello" }],
      timestamp: 0,
    };
    store.seed({
      turns: [turn],
      pendingOperations: [],
      tokenUsage: emptyTokenUsage(),
    });
    const written = [turn, turn];
    await store.writeTurns(written);
    written.pop();

    expect(store.turns()).toEqual([turn, turn]);
    expect((await store.load()).turns).toEqual([turn, turn]);
    expect(store.metadata().tokenUsage).toEqual(emptyTokenUsage());
  });

  test("names each commit", async () => {
    const { store } = await makeStore();

    const one = await store.commit({
      message: "one",
      cycle: emptyCycleRecord(),
    });
    const two = await store.commit({
      message: "two",
      cycle: emptyCycleRecord(),
    });

    expect(two.hash).not.toBe(one.hash);
    expect(two.message).toBe("two");
  });

  test("hands each commit's cycle record to its owner, and fails a commit the owner fails", async () => {
    const cycles: CycleRecord[] = [];
    let refuse = false;
    const { store } = await makeStore(undefined, async (cycle) => {
      if (refuse) throw new Error("write refused");
      cycles.push(cycle);
    });
    const cycle = { ...emptyCycleRecord(), decisions: [] };

    await store.commit({ message: "one", cycle });
    refuse = true;

    await expect(
      store.commit({ message: "two", cycle: emptyCycleRecord() }),
    ).rejects.toThrow(/write refused/);
    expect(cycles).toEqual([cycle]);
  });

  test("loads the connector state from its owner and refuses a write of it", async () => {
    let owned: ConnectorThreadState | null = null;
    const { store } = await makeStore(() => owned);
    expect((await store.load()).connectorState).toBeNull();

    owned = {
      threadRoot: "<root@example.com>",
      replyTo: "peer@example.com",
      cc: [],
    };
    expect((await store.load()).connectorState).toEqual(owned);
    expect(() => {
      store.setConnectorState(null);
    }).toThrow(/owns its connector state/);
    expect((await store.load()).connectorState).toEqual(owned);
  });
});
