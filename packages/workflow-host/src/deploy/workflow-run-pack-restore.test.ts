import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import {
  createAgentRepoStore,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import {
  enqueueInbox,
  type Principal,
  type RepoId,
  type WorkflowRunSupervisorPrincipal,
} from "@intx/hub-sessions/substrate";
import { deriveDeliveryKey } from "@intx/types/message-id";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { createRootedStorageRuntime } from "@intx/storage-isogit/testing";

import { readRunGrants } from "../run-grants";
import { createWorkflowRunPackClient } from "./workflow-run-pack-client";
import { createWorkflowRunPackRestorer } from "./workflow-run-pack-restore";

const SENDER = "sender@workflow.test";

test("a first deploy keeps its seeded refs and the next sidecar commit fast-forwards the Hub", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const sourceKey = await generateKeyPair();
    const targetKey = await generateKeyPair();
    const source = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: path.join(root, "hub"),
      signingKey: sourceKey,
    });
    const target = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: path.join(root, "sidecar"),
      signingKey: targetKey,
    });
    const agentAddress = "run_restore@workflow.test";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
    const hubPrincipal: Principal = { kind: "hub" };
    const supervisorPrincipal: WorkflowRunSupervisorPrincipal = {
      kind: "supervisor",
      anchorRunId: repoId.id,
    };

    await source.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "Initialize workflow run",
    });
    await source.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: {
        "runs/run-seeded/grants.json": JSON.stringify({
          grants: [],
        }),
      },
      message: "Persist run grants",
    });
    await enqueueInbox(source.repoStore, hubPrincipal, repoId, {
      address: agentAddress,
      messageId: "message-seeded",
      authenticatedSender: SENDER,
      receivedAt: 1,
    });

    const pushed: string[] = [];
    const packClient = createWorkflowRunPackClient({
      substrate: target.repoStore,
      hubLink: {
        async pushWorkflowRunPack(pack) {
          pushed.push(pack.commitSha);
          const expectedOldSha = await source.repoStore.resolveRef(
            hubPrincipal,
            pack.repoId,
            pack.ref,
          );
          await source.repoStore.receivePack(
            hubPrincipal,
            pack.repoId,
            pack.ref,
            pack.pack,
            pack.commitSha,
            expectedOldSha,
          );
        },
      },
    });
    const restore = createWorkflowRunPackRestorer({
      substrate: target.repoStore,
      markRestored: packClient.markRestored,
    });

    for (const ref of ["refs/heads/main", "refs/heads/events"] as const) {
      const pack = await source.repoStore.createPack(hubPrincipal, repoId, ref);
      await restore({ agentAddress, repoId, ...pack });
      expect(await target.repoStore.resolveRef(hubPrincipal, repoId, ref)).toBe(
        pack.commitSha,
      );
    }
    const restoredInbox = path.join(
      target.repoStore.getRepoDir(repoId),
      "addresses",
      encodeURIComponent(agentAddress),
      "inbox",
      `1-${await deriveDeliveryKey(SENDER, "message-seeded")}.json`,
    );
    expect(JSON.parse(await fs.readFile(restoredInbox, "utf8"))).toMatchObject({
      messageId: "message-seeded",
      address: agentAddress,
    });
    expect(
      JSON.parse(
        await fs.readFile(
          path.join(
            target.repoStore.getRepoDir(repoId),
            "runs",
            "run-seeded",
            "grants.json",
          ),
          "utf8",
        ),
      ),
    ).toEqual({ grants: [] });

    // A reconnect at the restored tip is a no-op, not an empty pack that the
    // Hub would reject because it contains no declared tip object.
    await packClient.push({
      agentAddress,
      generation: 1,
      repoId,
      ref: "refs/heads/events",
      current: () => true,
    });
    expect(pushed).toEqual([]);

    await enqueueInbox(target.repoStore, supervisorPrincipal, repoId, {
      address: agentAddress,
      messageId: "message-after-deploy",
      authenticatedSender: SENDER,
      receivedAt: 2,
    });
    await packClient.push({
      agentAddress,
      generation: 1,
      repoId,
      ref: "refs/heads/events",
      current: () => true,
    });

    expect(pushed).toHaveLength(1);
    expect(
      await source.repoStore.resolveRef(
        hubPrincipal,
        repoId,
        "refs/heads/events",
      ),
    ).toBe(
      await target.repoStore.resolveRef(
        hubPrincipal,
        repoId,
        "refs/heads/events",
      ),
    );
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

async function seededDeployment(root: string) {
  const hub = createAgentRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: path.join(root, "hub"),
    signingKey: await generateKeyPair(),
  });
  const sidecar = createAgentRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: path.join(root, "sidecar"),
    signingKey: await generateKeyPair(),
  });
  const agentAddress = "run_restore@workflow.test";
  const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
  const hubPrincipal: Principal = { kind: "hub" };
  await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
    files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
    message: "Initialize workflow run",
  });
  const pack = await hub.repoStore.createPack(
    hubPrincipal,
    repoId,
    "refs/heads/main",
  );
  const restored: string[] = [];
  const restore = createWorkflowRunPackRestorer({
    substrate: sidecar.repoStore,
    markRestored: (_repoId, _ref, commitSha) => restored.push(commitSha),
  });
  const sidecarMain = () =>
    sidecar.repoStore.resolveRef(hubPrincipal, repoId, "refs/heads/main");
  return {
    sidecar,
    agentAddress,
    repoId,
    pack,
    restore,
    restored,
    sidecarMain,
  };
}

test("a retried first deploy takes the same seed again", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const { agentAddress, repoId, pack, restore, restored, sidecarMain } =
      await seededDeployment(root);

    await restore({ agentAddress, repoId, ...pack });
    await restore({ agentAddress, repoId, ...pack });

    expect(restored).toEqual([pack.commitSha, pack.commitSha]);
    expect(await sidecarMain()).toBe(pack.commitSha);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("a restore into an unborn repository creates the branch", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const {
      sidecar,
      agentAddress,
      repoId,
      pack,
      restore,
      restored,
      sidecarMain,
    } = await seededDeployment(root);
    // An attempt that failed after creating the repository left it with
    // unborn branches.
    await sidecar.repoStore.initRepo(repoId);
    expect(await sidecarMain()).toBeNull();

    await restore({ agentAddress, repoId, ...pack });

    expect(restored).toEqual([pack.commitSha]);
    expect(await sidecarMain()).toBe(pack.commitSha);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("a retry finds the branch at the seed an earlier attempt received", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const {
      sidecar,
      agentAddress,
      repoId,
      pack,
      restore,
      restored,
      sidecarMain,
    } = await seededDeployment(root);
    // An attempt that failed after its receive moved the branch, before it
    // marked the seed restored.
    await sidecar.repoStore.receivePack(
      { kind: "hub" },
      repoId,
      pack.ref,
      pack.pack,
      pack.commitSha,
      null,
    );
    expect(await sidecarMain()).toBe(pack.commitSha);

    await restore({ agentAddress, repoId, ...pack });

    expect(restored).toEqual([pack.commitSha]);
    expect(await sidecarMain()).toBe(pack.commitSha);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("a seed never moves a branch the sidecar already has", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const {
      sidecar,
      agentAddress,
      repoId,
      pack,
      restore,
      restored,
      sidecarMain,
    } = await seededDeployment(root);
    await sidecar.repoStore.writeTree(
      { kind: "hub" },
      repoId,
      "refs/heads/main",
      {
        files: { "runs/left-behind/grants.json": JSON.stringify({}) },
        message: "History of an earlier copy",
      },
    );
    const leftBehind = await sidecarMain();

    await expect(restore({ agentAddress, repoId, ...pack })).rejects.toThrow(
      "workflow_run_restore_conflict",
    );

    expect(await sidecarMain()).toBe(leftBehind);
    expect(restored).toEqual([]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("a restore refuses a path outside the workflow-run repository", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const { sidecar, agentAddress, repoId, pack } =
      await seededDeployment(root);
    const store = sidecar.repoStore;
    await store.initRepo(repoId);
    const leftInTree = path.join(store.getRepoDir(repoId), "left-in-tree");
    await fs.writeFile(leftInTree, "");
    // isomorphic-git refuses to read back a `..` tree entry, so a store that
    // lists one stands in for any reads that let one through.
    const restored: string[] = [];
    const restore = createWorkflowRunPackRestorer({
      substrate: {
        ...store,
        openCommittedReads: async (principal, id, ref, opts) => {
          const reads = await store.openCommittedReads(
            principal,
            id,
            ref,
            opts,
          );
          if (reads === null) return null;
          const [blob] = await reads.listDir("");
          if (blob === undefined) throw new Error("the seed holds no file");
          return {
            ...reads,
            listDir: async (dir) => {
              if (dir === "") {
                return [
                  ...(await reads.listDir("")),
                  { name: "..", oid: blob.oid, type: "tree" },
                ];
              }
              if (dir === "..") {
                return [{ name: "escaped", oid: blob.oid, type: "blob" }];
              }
              return reads.listDir(dir);
            },
          };
        },
      },
      markRestored: (_repoId, _ref, commitSha) => restored.push(commitSha),
    });

    await expect(restore({ agentAddress, repoId, ...pack })).rejects.toThrow(
      "workflow_run_restore_invalid: path ../escaped escapes the workflow-run repository",
    );

    const repoDir = store.getRepoDir(repoId);
    await expect(
      fs.access(path.join(path.dirname(repoDir), "escaped")),
    ).rejects.toThrow();
    // Refused before the working tree is cleared.
    await fs.access(leftInTree);
    expect(restored).toEqual([]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("a restore and the run grants read stay inside the sidecar's runtime", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const hub = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: path.join(root, "hub"),
      signingKey: await generateKeyPair(),
    });
    await fs.mkdir(path.join(root, "sidecar"));
    const virtualDataDir = `/intx-restore-${crypto.randomUUID()}`;
    const sidecar = createAgentRepoStore({
      runtime: createRootedStorageRuntime(path.join(root, "sidecar")),
      dataDir: virtualDataDir,
      signingKey: await generateKeyPair(),
    });
    const agentAddress = "run_rooted@workflow.test";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
    const hubPrincipal: Principal = { kind: "hub" };
    await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "Initialize workflow run",
    });
    await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { "runs/run-a/grants.json": JSON.stringify({ grants: [] }) },
      message: "Persist run grants",
    });
    const pack = await hub.repoStore.createPack(
      hubPrincipal,
      repoId,
      "refs/heads/main",
    );
    const restore = createWorkflowRunPackRestorer({
      substrate: sidecar.repoStore,
      markRestored: () => undefined,
    });

    await restore({ agentAddress, repoId, ...pack });

    const repoDir = sidecar.repoStore.getRepoDir(repoId);
    expect(repoDir.startsWith(virtualDataDir)).toBe(true);
    expect(
      await fs.stat(path.join(root, "sidecar", repoDir, "runs", "run-a")),
    ).toBeDefined();
    expect(
      await readRunGrants({
        repoStore: sidecar.repoStore,
        anchorRunId: repoId.id,
        runId: "run-a",
      }),
    ).toEqual([]);
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});

test("a restore persists the working tree before it marks the restore done", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-restore-"));
  try {
    const hub = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: path.join(root, "hub"),
      signingKey: await generateKeyPair(),
    });
    // Like the browser runtime, this one persists writes only on flush.
    const log: string[] = [];
    const node = createNodeStorageRuntime();
    const sidecar = createAgentRepoStore({
      runtime: {
        ...node,
        fs: {
          promises: {
            ...fs,
            writeFile: (
              file: string,
              data: Uint8Array | string,
              options?: { mode?: number },
            ) => {
              if (file.includes(`${path.sep}runs${path.sep}`))
                log.push("write");
              return fs.writeFile(file, data, options);
            },
          },
        },
        flush: () => {
          log.push("flush");
          return Promise.resolve();
        },
      },
      dataDir: path.join(root, "sidecar"),
      signingKey: await generateKeyPair(),
    });
    const agentAddress = "run_flush@workflow.test";
    const repoId: RepoId = workflowRunRepoIdForAddress(agentAddress);
    const hubPrincipal: Principal = { kind: "hub" };
    await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "Initialize workflow run",
    });
    await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { "runs/run-a/grants.json": JSON.stringify({ grants: [] }) },
      message: "Persist run grants",
    });
    const pack = await hub.repoStore.createPack(
      hubPrincipal,
      repoId,
      "refs/heads/main",
    );
    const restore = createWorkflowRunPackRestorer({
      substrate: sidecar.repoStore,
      markRestored: () => log.push("marked"),
    });

    await restore({ agentAddress, repoId, ...pack });

    const lastWrite = log.lastIndexOf("write");
    const marked = log.indexOf("marked");
    expect(lastWrite).toBeGreaterThanOrEqual(0);
    expect(marked).toBeGreaterThan(lastWrite);
    expect(log.slice(lastWrite, marked)).toContain("flush");
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});
