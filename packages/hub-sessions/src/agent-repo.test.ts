import { describe, test, expect, afterAll, beforeAll } from "bun:test";
import fs from "node:fs";
import os from "node:os";
import path from "node:path";
import git from "isomorphic-git";
import { generateKeyPair } from "@intx/crypto";
import {
  createDeployPack,
  createNodeStorageRuntime,
} from "@intx/storage-isogit/node";
import { createAgentRepoStore } from "./agent-repo";
import { applyWorkflowRunPack } from "./agent-repo.test-helpers";
import type { WorkflowRunSupervisorPrincipal } from "./workflow-run-kind";
import type { KeyPair } from "@intx/types/key-pair";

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

describe("AgentRepoStore", () => {
  test("prepareWorkflowRunPack and commit index a workflow-run genesis pack and update the ref", async () => {
    const dataDir = await makeTempDir("agent-repo-wfr-");
    const store = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
    });

    // Construct a workflow-run pack carrying a `.gitignore`-only
    // genesis tree (the workflow-run kind handler explicitly accepts
    // this as the initial commit so deploy-time init can land before
    // any run produces an event).
    const sourceDir = await makeTempDir("wfr-source-");
    await git.init({ fs, dir: sourceDir, defaultBranch: "main" });
    await fs.promises.writeFile(path.join(sourceDir, ".gitignore"), "");
    await git.add({ fs, dir: sourceDir, filepath: ".gitignore" });
    const wfrCommit = await git.commit({
      fs,
      dir: sourceDir,
      message: "Workflow-run genesis",
      author: { name: "test", email: "test@test" },
    });

    const { pack } = await createDeployPack(sourceDir, "refs/heads/main");

    const wfrRef = "refs/heads/events";
    const anchorRunId = "dep-wfr-happy";
    const prepared = await store.prepareWorkflowRunPack(
      { kind: "workflow-run", id: anchorRunId },
      pack,
      wfrRef,
      wfrCommit,
    );
    if (prepared.kind !== "prepared") throw new Error("expected prepared");
    expect(await prepared.commit()).toEqual({
      kind: "applied",
      findingsPartial: false,
      newlyTerminalRuns: [],
      approvalWaitChanges: [],
    });

    const repoDir = path.join(dataDir, "workflow-runs", anchorRunId);
    const resolved = await git.resolveRef({
      fs,
      dir: repoDir,
      ref: wfrRef,
    });
    expect(resolved).toBe(wfrCommit);
  });

  describe("a workflow-run receive with a tip the ref already holds", () => {
    // Commits on one line over a `.gitignore`-only tree, which the
    // workflow-run kind handler accepts; `packAt` packs the line up to
    // one of them.
    async function sourceLine(
      count: number,
      root = "",
    ): Promise<{
      commits: string[];
      packAt: (commitSha: string) => Promise<Uint8Array>;
    }> {
      const sourceDir = await makeTempDir("wfr-line-");
      await git.init({ fs, dir: sourceDir, defaultBranch: "main" });
      await fs.promises.writeFile(path.join(sourceDir, ".gitignore"), root);
      await git.add({ fs, dir: sourceDir, filepath: ".gitignore" });
      const commits: string[] = [];
      for (let i = 0; i < count; i++) {
        commits.push(
          await git.commit({
            fs,
            dir: sourceDir,
            message: `Commit ${String(i)}`,
            author: { name: "test", email: "test@test" },
          }),
        );
      }
      return {
        commits,
        packAt: async (commitSha) => {
          // Every commit, tree and blob from the root up to
          // `commitSha`, so the pack carries its whole history.
          const oids = new Set<string>();
          for (const entry of await git.log({
            fs,
            dir: sourceDir,
            ref: commitSha,
          })) {
            oids.add(entry.oid);
            oids.add(entry.commit.tree);
            const { tree } = await git.readTree({
              fs,
              dir: sourceDir,
              oid: entry.commit.tree,
            });
            for (const e of tree) oids.add(e.oid);
          }
          const { packfile } = await git.packObjects({
            fs,
            dir: sourceDir,
            oids: [...oids],
          });
          if (packfile === undefined) throw new Error("packObjects");
          return packfile;
        },
      };
    }

    // Every file under `objects/`, so a receive that writes a loose object
    // or a pack shows.
    async function objectFiles(repoDir: string): Promise<string[]> {
      const entries = await fs.promises.readdir(
        path.join(repoDir, ".git", "objects"),
        { recursive: true, withFileTypes: true },
      );
      return entries
        .filter((e) => e.isFile())
        .map((e) => path.join(e.parentPath, e.name))
        .sort();
    }

    function supervisorOf(anchorRunId: string): WorkflowRunSupervisorPrincipal {
      return { kind: "supervisor", anchorRunId };
    }

    const wfrRef = "refs/heads/events";

    test("an older pack that lands after a newer one does not move the ref back", async () => {
      const dataDir = await makeTempDir("agent-repo-wfr-stale-");
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir,
        signingKey,
      });
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-stale" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const line = await sourceLine(3);
      const [first, , last] = line.commits;
      if (first === undefined || last === undefined) throw new Error("line");

      const olderPack = await line.packAt(first);
      const newerPack = await line.packAt(last);
      await applyWorkflowRunPack(store, repoId, olderPack, wfrRef, first);
      await applyWorkflowRunPack(store, repoId, newerPack, wfrRef, last);
      const objectsBefore = await objectFiles(repoDir);

      const runs = await applyWorkflowRunPack(
        store,
        repoId,
        olderPack,
        wfrRef,
        first,
      );

      expect(runs).toEqual([]);
      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(
        last,
      );
      expect(await objectFiles(repoDir)).toEqual(objectsBefore);
    });

    test("a re-push of the current tip writes no object", async () => {
      const dataDir = await makeTempDir("agent-repo-wfr-same-");
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir,
        signingKey,
      });
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-same" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const line = await sourceLine(2);
      const tip = line.commits[1];
      if (tip === undefined) throw new Error("line");

      const pack = await line.packAt(tip);
      await applyWorkflowRunPack(store, repoId, pack, wfrRef, tip);
      const objectsBefore = await objectFiles(repoDir);

      const runs = await applyWorkflowRunPack(store, repoId, pack, wfrRef, tip);

      expect(runs).toEqual([]);
      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(tip);
      expect(await objectFiles(repoDir)).toEqual(objectsBefore);
    });

    test("a known commit that the ref does not reach is not answered as held", async () => {
      // The store holds the old line through another ref, but this ref is
      // on a new line that does not reach it, so the push is a move off
      // the ref's tip and is refused, not answered as held.
      const dataDir = await makeTempDir("agent-repo-wfr-replaced-");
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir,
        signingKey,
      });
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-replaced" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const oldLine = await sourceLine(1);
      const newLine = await sourceLine(1, "other\n");
      const oldTip = oldLine.commits[0];
      const newTip = newLine.commits[0];
      if (oldTip === undefined || newTip === undefined) throw new Error("line");

      const oldPack = await oldLine.packAt(oldTip);
      await applyWorkflowRunPack(
        store,
        repoId,
        oldPack,
        "refs/heads/main",
        oldTip,
      );
      await applyWorkflowRunPack(
        store,
        repoId,
        await newLine.packAt(newTip),
        wfrRef,
        newTip,
      );

      await expect(
        applyWorkflowRunPack(store, repoId, oldPack, wfrRef, oldTip),
      ).rejects.toThrow(/does not build on the tip/);
      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(
        newTip,
      );
    });

    test("a held tip the store holds whole is answered at prepare, with nothing left staged", async () => {
      const dataDir = await makeTempDir("agent-repo-wfr-held-prepare-");
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir,
        signingKey,
      });
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-held" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const line = await sourceLine(3);
      const [, middle, last] = line.commits;
      if (middle === undefined || last === undefined) throw new Error("line");

      await applyWorkflowRunPack(
        store,
        repoId,
        await line.packAt(last),
        wfrRef,
        last,
      );
      const prepared = await store.prepareWorkflowRunPack(
        repoId,
        await line.packAt(middle),
        wfrRef,
        middle,
      );

      expect(prepared.kind).toBe("already_applied");
      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(
        last,
      );
      expect(
        await fs.promises
          .readdir(path.join(repoDir, ".git", "objects", "pack-staging"))
          .catch(() => []),
      ).toEqual([]);
    });

    test("a held tip is answered at commit when another receive reached it first", async () => {
      const dataDir = await makeTempDir("agent-repo-wfr-held-commit-");
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir,
        signingKey,
      });
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-raced" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const line = await sourceLine(3);
      const [first, , last] = line.commits;
      if (first === undefined || last === undefined) throw new Error("line");
      const olderPack = await line.packAt(first);
      const newerPack = await line.packAt(last);

      const prepared = await store.prepareWorkflowRunPack(
        repoId,
        olderPack,
        wfrRef,
        first,
      );
      if (prepared.kind !== "prepared") throw new Error("expected prepared");
      await applyWorkflowRunPack(store, repoId, newerPack, wfrRef, last);
      const objectsBefore = await objectFiles(repoDir);

      expect(await prepared.commit()).toEqual({ kind: "already_applied" });
      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(
        last,
      );
      expect(await objectFiles(repoDir)).toEqual(objectsBefore);
    });

    test("a held tip is recognized by a store that starts on existing data", async () => {
      const dataDir = await makeTempDir("agent-repo-wfr-cold-");
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-cold" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const line = await sourceLine(3);
      const [first, , last] = line.commits;
      if (first === undefined || last === undefined) throw new Error("line");

      await applyWorkflowRunPack(
        createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir,
          signingKey,
        }),
        repoId,
        await line.packAt(last),
        wfrRef,
        last,
      );
      const runs = await applyWorkflowRunPack(
        createAgentRepoStore({
          runtime: createNodeStorageRuntime(),
          dataDir,
          signingKey,
        }),
        repoId,
        await line.packAt(first),
        wfrRef,
        first,
      );

      expect(runs).toEqual([]);
      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(
        last,
      );
    });

    test("a one-call receive of an older tip with its expected old tip is not answered as held", async () => {
      const dataDir = await makeTempDir("agent-repo-wfr-no-opt-in-");
      const store = createAgentRepoStore({
        runtime: createNodeStorageRuntime(),
        dataDir,
        signingKey,
      });
      const repoId = { kind: "workflow-run" as const, id: "dep-wfr-plain" };
      const repoDir = path.join(dataDir, "workflow-runs", repoId.id);
      const line = await sourceLine(3);
      const [first, , last] = line.commits;
      if (first === undefined || last === undefined) throw new Error("line");

      await applyWorkflowRunPack(
        store,
        repoId,
        await line.packAt(last),
        wfrRef,
        last,
      );
      // The ref holds `first`, but only a prepared receive answers a held
      // tip, so this receive is a move back and is refused.
      await expect(
        store.repoStore.receivePack(
          supervisorOf(repoId.id),
          repoId,
          wfrRef,
          await line.packAt(first),
          first,
          last,
        ),
      ).rejects.toThrow(/does not build on the tip/);

      expect(await git.resolveRef({ fs, dir: repoDir, ref: wfrRef })).toBe(
        last,
      );
    });
  });

  test("prepareWorkflowRunPack rejects packs whose repoId.kind is not workflow-run", async () => {
    const dataDir = await makeTempDir("agent-repo-wfr-wrong-kind-");
    const store = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
    });

    const sourceDir = await makeTempDir("wfr-wrong-kind-source-");
    await git.init({ fs, dir: sourceDir, defaultBranch: "main" });
    await fs.promises.writeFile(path.join(sourceDir, ".gitignore"), "");
    await git.add({ fs, dir: sourceDir, filepath: ".gitignore" });
    const commit = await git.commit({
      fs,
      dir: sourceDir,
      message: "Wrong kind",
      author: { name: "test", email: "test@test" },
    });

    const { pack } = await createDeployPack(sourceDir, "refs/heads/main");

    await expect(
      store.prepareWorkflowRunPack(
        { kind: "skill", id: "agent-x" },
        pack,
        "refs/heads/events",
        commit,
      ),
    ).rejects.toThrow(
      /prepareWorkflowRunPack requires repoId\.kind === "workflow-run"/,
    );
  });

  test("rejects agent IDs with path traversal characters", () => {
    const dataDir = "/tmp/never-created";
    const store = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      signingKey,
    });

    expect(() =>
      store.repoStore.getRepoDir({ kind: "workflow-run", id: "../../evil" }),
    ).toThrow("repo_id_invalid: ../../evil");

    expect(() =>
      store.repoStore.getRepoDir({ kind: "workflow-run", id: "agent@domain" }),
    ).toThrow("repo_id_invalid: agent@domain");
  });
});
