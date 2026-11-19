import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import git from "isomorphic-git";
import { generateKeyPair } from "@intx/crypto";
import { createRootedStorageRuntime } from "@intx/storage-isogit/testing";
import type { KeyPair } from "@intx/types/key-pair";

import { readProcessingEntry } from "../workflow-run-kind";
import { createWorkflowRunReader } from "../workflow-run-reader";
import { createRepoStore, type LocalRepoStore } from "./store";
import type { KindHandler, Principal, RepoId } from "./types";

// The store only sees virtual paths under this root. A leftover direct
// node:fs call with a repository path would hit the real filesystem at
// this path, which does not exist, instead of the runtime's directory.
const VIRTUAL_DATA_DIR = `/intx-rooted-runtime-${crypto.randomUUID()}`;

const handler: KindHandler = {
  kind: "skill",
  directoryPrefix: "skills",
  validatePush: () => ({ ok: true }),
  onRefUpdated: () => undefined,
};
const workflowRunHandler: KindHandler = {
  kind: "workflow-run",
  directoryPrefix: "workflow-runs",
  validatePush: () => ({ ok: true }),
  onRefUpdated: () => undefined,
};
const principal: Principal = { kind: "test" };
const repoId: RepoId = { kind: "skill", id: "rooted" };
const REF = "refs/heads/shipped";

let signingKey: KeyPair;
const roots: string[] = [];

beforeAll(async () => {
  signingKey = await generateKeyPair();
});

afterAll(async () => {
  for (const root of roots.splice(0)) {
    await fs.promises.rm(root, { recursive: true, force: true });
  }
});

async function rootedStore(
  dataDir = VIRTUAL_DATA_DIR,
): Promise<{ store: LocalRepoStore; root: string }> {
  const root = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "rooted-runtime-"),
  );
  roots.push(root);
  const store = createRepoStore({
    runtime: createRootedStorageRuntime(root),
    dataDir,
    signingKey,
    handlers: { skill: handler, "workflow-run": workflowRunHandler },
    authorize: () => ({ allowed: true }),
  });
  return { store, root };
}

describe("repo store on a runtime other than the Node filesystem", () => {
  test("keeps every repository inside the runtime", async () => {
    const { store, root } = await rootedStore();
    await store.initRepo(repoId);
    const { commitSha } = await store.writeTree(principal, repoId, REF, {
      files: { "a.txt": "one", "dir/b.txt": "two" },
      message: "Add files",
    });

    expect(await store.resolveRef(principal, repoId, REF)).toBe(commitSha);
    const committed = await store.openCommittedReads(principal, repoId, REF);
    const names = (await committed?.listDir(""))?.map((entry) => entry.name);
    expect(names).toEqual(expect.arrayContaining(["a.txt", "dir"]));

    const reads = store.directoryReads;
    const dir = store.getRepoDir(repoId);
    expect(await reads.readTextFile(reads.path.join(dir, "dir", "b.txt"))).toBe(
      "two",
    );
    expect(await git.resolveRef({ fs: reads.gitFs, dir, ref: REF })).toBe(
      commitSha,
    );

    expect(fs.existsSync(VIRTUAL_DATA_DIR)).toBe(false);
    expect(fs.existsSync(path.join(root, dir, ".git"))).toBe(true);

    await store.removeRepo(repoId);
    expect(fs.existsSync(path.join(root, dir))).toBe(false);
  });

  test("names a relative data dir's repositories as the runtime resolves them", async () => {
    const { store, root } = await rootedStore("relative-data");
    await store.initRepo(repoId);
    const { commitSha } = await store.writeTree(principal, repoId, REF, {
      files: { "a.txt": "one" },
      message: "Add a file",
    });

    expect(store.getRepoDir(repoId)).toBe("/relative-data/skills/rooted");
    expect(await store.resolveRef(principal, repoId, REF)).toBe(commitSha);
    expect(
      fs.existsSync(
        path.join(root, "relative-data", "skills", "rooted", ".git"),
      ),
    ).toBe(true);
  });

  test("ships a repository to another store as a pack", async () => {
    const { store: source } = await rootedStore();
    const { store: target } = await rootedStore();
    await source.initRepo(repoId);
    await source.writeTree(principal, repoId, REF, {
      files: { "skill.md": "# Skill" },
      message: "Add skill",
    });

    const { pack, commitSha } = await source.createPack(principal, repoId, REF);
    await target.receivePack(principal, repoId, REF, pack, commitSha, null);

    expect(await target.resolveRef(principal, repoId, REF)).toBe(commitSha);
  });

  test("a first receive removes its own leftover staged packs after a store on another runtime received", async () => {
    const { store: source } = await rootedStore();
    await source.initRepo(repoId);
    await source.writeTree(principal, repoId, REF, {
      files: { "skill.md": "# Skill" },
      message: "Add skill",
    });
    const { pack, commitSha } = await source.createPack(principal, repoId, REF);
    // Both stores name the repository by the same virtual path.
    const { store: other } = await rootedStore();
    await other.initRepo(repoId);
    await other.receivePack(principal, repoId, REF, pack, commitSha, null);

    const { store, root } = await rootedStore();
    await store.initRepo(repoId);
    const leftover = path.join(
      root,
      store.getRepoDir(repoId),
      ".git",
      "objects",
      "pack-staging",
      "left-by-crash",
    );
    await fs.promises.mkdir(leftover, { recursive: true });
    await store.receivePack(principal, repoId, REF, pack, commitSha, null);

    expect(fs.existsSync(leftover)).toBe(false);
  });

  // The repo lock is process-wide, so it does not depend on the stores
  // sharing a runtime object.
  test("stores over one storage serialize their writes, each with its own runtime", async () => {
    const root = await fs.promises.mkdtemp(
      path.join(os.tmpdir(), "rooted-runtime-"),
    );
    roots.push(root);
    const storeOverRoot = () =>
      createRepoStore({
        runtime: createRootedStorageRuntime(root),
        dataDir: VIRTUAL_DATA_DIR,
        signingKey,
        handlers: { skill: handler },
        authorize: () => ({ allowed: true }),
      });
    const first = storeOverRoot();
    const second = storeOverRoot();
    await first.initRepo(repoId);

    await Promise.all(
      Array.from({ length: 6 }, (_, i) =>
        (i % 2 === 0 ? first : second).writeTree(principal, repoId, REF, {
          files: { [`f${String(i)}.txt`]: String(i) },
          message: `write ${String(i)}`,
        }),
      ),
    );

    const reads = first.directoryReads;
    const log = await git.log({
      fs: reads.gitFs,
      dir: first.getRepoDir(repoId),
      ref: REF,
    });
    expect(
      log.filter((entry) => entry.commit.message.startsWith("write ")),
    ).toHaveLength(6);
  });

  test("refuses writes through the directory reads", async () => {
    const { store } = await rootedStore();
    await store.initRepo(repoId);
    const reads = store.directoryReads;

    await expect(
      git.writeRef({
        fs: reads.gitFs,
        dir: store.getRepoDir(repoId),
        ref: "refs/heads/sneaky",
        value: "0".repeat(40),
        force: true,
      }),
    ).rejects.toMatchObject({ code: "EROFS" });
  });

  test("the workflow-run reader reads runs from the store's runtime", async () => {
    const { store } = await rootedStore();
    const runRepo: RepoId = { kind: "workflow-run", id: "run_one" };
    await store.initRepo(runRepo);
    await store.writeTree(principal, runRepo, REF, {
      files: { "runs/r1/events/0.json": JSON.stringify({ type: "Started" }) },
      message: "Record an event",
    });
    const reader = createWorkflowRunReader(store);

    expect(await reader.hasRepository(runRepo)).toBe(true);
    expect(await reader.listRunIds(runRepo, REF)).toEqual(["r1"]);
    const events = await reader.readRunEvents(runRepo, REF, "r1");
    expect(events.map((event) => event.type)).toEqual(["Started"]);
  });

  test("reads a processing entry from the checkout in the store's runtime", async () => {
    const { store } = await rootedStore();
    const runRepo: RepoId = { kind: "workflow-run", id: "run_two" };
    const address = "agent@workers.example";
    await store.initRepo(runRepo);
    await store.writeTree(principal, runRepo, REF, {
      files: {
        [`addresses/${encodeURIComponent(address)}/processing/5-msg-1.json`]:
          JSON.stringify({ messageId: "msg-1", receivedAt: 5, address }),
      },
      message: "Record a processing entry",
    });

    const entry = await readProcessingEntry(
      store,
      principal,
      runRepo,
      address,
      "msg-1",
    );

    expect(entry?.envelope.messageId).toBe("msg-1");
  });
});
