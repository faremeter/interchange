import { afterAll, beforeAll, describe, expect, test } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import type { StorageRuntime } from "@intx/storage-isogit";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import type { KeyPair } from "@intx/types/runtime";

import { createRepoStore, type LocalRepoStore } from "./store";
import {
  WriteNotDurableError,
  type KindHandler,
  type Principal,
  type RepoId,
} from "./types";

const objects = `${path.sep}.git${path.sep}objects${path.sep}`;
const refs = `${path.sep}refs${path.sep}heads${path.sep}`;

type Buffering = {
  log: string[];
  // Fails the next flush after a ref moved, once.
  failFlushAfterRef?: Error;
  // Fails each move of a ref into place.
  failRefMove?: Error;
  // Fails the next flush, once.
  failNextFlush?: Error;
};

// A runtime that, like the browser runtime, persists writes only on flush
// and has no sync. The log records object writes, ref moves and flushes.
function bufferingRuntime(state: Buffering): StorageRuntime {
  const { sync: _sync, ...node } = createNodeStorageRuntime();
  let refMoved = false;
  return {
    ...node,
    fs: {
      promises: {
        ...fs.promises,
        writeFile: (
          file: string,
          data: Uint8Array | string,
          options?: { mode?: number },
        ) => {
          if (file.includes(objects)) state.log.push("object");
          return fs.promises.writeFile(file, data, options);
        },
      },
    },
    rename: async (from, to) => {
      if (to.includes(refs)) {
        if (state.failRefMove !== undefined) throw state.failRefMove;
        state.log.push("ref");
        refMoved = true;
      } else if (to.includes(objects)) {
        state.log.push("object");
      }
      await node.rename(from, to);
    },
    flush: () => {
      state.log.push("flush");
      const next = state.failNextFlush;
      if (next !== undefined) {
        delete state.failNextFlush;
        return Promise.reject(next);
      }
      const failure = refMoved ? state.failFlushAfterRef : undefined;
      refMoved = false;
      if (failure === undefined) return Promise.resolve();
      delete state.failFlushAfterRef;
      return Promise.reject(failure);
    },
  };
}

const principal: Principal = { kind: "test" };
const repoId: RepoId = { kind: "skill", id: "buffered" };
const runRepoId: RepoId = { kind: "workflow-run", id: "buffered_run" };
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

function handlerFor(
  kind: KindHandler["kind"],
  directoryPrefix: string,
  updated: string[] = [],
): KindHandler {
  return {
    kind,
    directoryPrefix,
    validatePush: () => ({ ok: true }),
    onRefUpdated: ({ newSha }) => {
      updated.push(newSha);
    },
  };
}

async function storeOn(
  runtime: StorageRuntime,
  updated: string[] = [],
): Promise<LocalRepoStore> {
  const dataDir = await fs.promises.mkdtemp(
    path.join(os.tmpdir(), "flush-order-"),
  );
  roots.push(dataDir);
  return createRepoStore({
    runtime,
    dataDir,
    signingKey,
    handlers: {
      skill: handlerFor("skill", "skills", updated),
      "workflow-run": handlerFor("workflow-run", "workflow-runs", updated),
    },
    authorize: () => ({ allowed: true }),
  });
}

describe("repo store on a runtime that buffers writes", () => {
  test("flushes a commit's objects before it moves the ref, and the ref after", async () => {
    const state: Buffering = { log: [] };
    const store = await storeOn(bufferingRuntime(state));
    await store.initRepo(repoId);
    state.log.length = 0;

    const { commitSha } = await store.writeTree(principal, repoId, REF, {
      files: { "a.txt": "one" },
      message: "Add a",
    });

    const ref = state.log.indexOf("ref");
    expect(ref).toBeGreaterThan(state.log.lastIndexOf("object"));
    expect(state.log.slice(state.log.lastIndexOf("object"), ref)).toContain(
      "flush",
    );
    expect(state.log.slice(ref)).toContain("flush");
    expect(await store.resolveRef(principal, repoId, REF)).toBe(commitSha);
  });

  test("flushes a received pack's objects before it moves the ref, and the ref after", async () => {
    const source = await storeOn(createNodeStorageRuntime());
    await source.writeTree(principal, runRepoId, REF, {
      files: { "runs/r1/events/0.json": "{}" },
      message: "Record an event",
    });
    const { pack, commitSha } = await source.createPack(
      principal,
      runRepoId,
      REF,
    );
    const state: Buffering = { log: [] };
    const target = await storeOn(bufferingRuntime(state));
    await target.initRepo(runRepoId);
    state.log.length = 0;

    await target.receivePack(principal, runRepoId, REF, pack, commitSha, null);

    const ref = state.log.indexOf("ref");
    expect(ref).toBeGreaterThan(state.log.lastIndexOf("object"));
    expect(state.log.slice(state.log.lastIndexOf("object"), ref)).toContain(
      "flush",
    );
    expect(state.log.slice(ref)).toContain("flush");
    expect(await target.resolveRef(principal, runRepoId, REF)).toBe(commitSha);
  });

  test("a flush that fails after the ref moved fails the write once readers see the tip, and the next write flushes first", async () => {
    const state: Buffering = { log: [] };
    const updated: string[] = [];
    const store = await storeOn(bufferingRuntime(state), updated);
    await store.writeTree(principal, repoId, REF, {
      files: { "a.txt": "one" },
      message: "Add a",
    });
    updated.length = 0;
    state.failFlushAfterRef = new Error("flush failed");

    const failed = await store
      .writeTree(principal, repoId, REF, {
        files: { "a.txt": "two" },
        message: "Change a",
      })
      .then(
        () => null,
        (cause: unknown) => cause,
      );

    if (!(failed instanceof WriteNotDurableError)) {
      throw new Error(`expected WriteNotDurableError, got ${String(failed)}`);
    }
    const tip = failed.result.commitSha;
    expect(updated).toEqual([tip]);
    expect(await store.resolveRef(principal, repoId, REF)).toBe(tip);

    state.log.length = 0;
    await store.writeTree(principal, repoId, REF, {
      files: { "a.txt": "three" },
      message: "Change a again",
    });
    expect(state.log[0]).toBe("flush");
  });

  const MAIN = "refs/heads/main";
  const durable = { durable: true } as const;
  // Each read says whether it saw `tip`, the commit a write moved the ref
  // to before its flush failed.
  test.each<[string, (store: LocalRepoStore, tip: string) => Promise<boolean>]>(
    [
      [
        "a ref read",
        async (store, tip) =>
          (await store.resolveRef(principal, repoId, MAIN, durable)) === tip,
      ],
      [
        "committed reads of a ref",
        async (store) => {
          const reads = await store.openCommittedReads(
            principal,
            repoId,
            MAIN,
            durable,
          );
          const entry = (await reads?.listDir(""))?.find(
            (e) => e.name === "a.txt",
          );
          if (reads === null || entry === undefined) return false;
          const blob = await reads.readBlobByOid(entry.oid);
          return new TextDecoder().decode(blob) === "two";
        },
      ],
      [
        "committed reads of a commit",
        async (store, tip) =>
          (await store.openCommittedReadsAtCommit(
            principal,
            repoId,
            tip,
            durable,
          )) !== null,
      ],
      [
        "a ref listing",
        async (store, tip) =>
          (await store.listRefs(principal, repoId, durable)).some(
            (e) => e.name === MAIN && e.sha === tip,
          ),
      ],
      [
        "a HEAD read",
        async (store, tip) =>
          (await store.resolveHead(principal, repoId, durable))?.sha === tip,
      ],
    ],
  )(
    "%s that is durable flushes what a write whose flush failed left, and fails when its own flush does",
    async (_read, read) => {
      const state: Buffering = { log: [] };
      const store = await storeOn(bufferingRuntime(state));
      await store.writeTree(principal, repoId, MAIN, {
        files: { "a.txt": "one" },
        message: "Add a",
      });
      state.failFlushAfterRef = new Error("flush failed");
      const failed = await store
        .writeTree(principal, repoId, MAIN, {
          files: { "a.txt": "two" },
          message: "Change a",
        })
        .then(
          () => null,
          (cause: unknown) => cause,
        );
      if (!(failed instanceof WriteNotDurableError)) {
        throw new Error(`expected WriteNotDurableError, got ${String(failed)}`);
      }
      const tip = failed.result.commitSha;

      state.failNextFlush = new Error("the read's flush failed");
      await expect(read(store, tip)).rejects.toThrow("the read's flush failed");

      state.log.length = 0;
      expect(await read(store, tip)).toBe(true);
      expect(state.log).toContain("flush");
    },
  );

  test("a ref move that fails throws its own error and tells no one", async () => {
    const state: Buffering = { log: [] };
    const updated: string[] = [];
    const store = await storeOn(bufferingRuntime(state), updated);
    const { commitSha: before } = await store.writeTree(
      principal,
      repoId,
      REF,
      { files: { "a.txt": "one" }, message: "Add a" },
    );
    updated.length = 0;
    const failure = Object.assign(new Error("EIO: ref move"), { code: "EIO" });
    state.failRefMove = failure;

    await expect(
      store.writeTree(principal, repoId, REF, {
        files: { "a.txt": "two" },
        message: "Change a",
      }),
    ).rejects.toBe(failure);
    expect(updated).toEqual([]);
    expect(await store.resolveRef(principal, repoId, REF)).toBe(before);
  });
});
