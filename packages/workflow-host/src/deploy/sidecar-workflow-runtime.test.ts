import { afterEach, describe, expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  createEd25519Crypto,
  createNoopCredentialCipher,
  generateKeyPair,
} from "@intx/crypto";
import {
  createAgentRepoStore,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import {
  createWorkflowRunLocalRepoStore,
  type Principal,
} from "@intx/hub-sessions/substrate";
import { createInMemoryTransport } from "@intx/mail-memory";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { DEFAULT_SIDECAR_CAPACITY } from "@intx/types/sidecar";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

import { createTestClosureStore } from "./closure-store.test-helpers";
import { removeTree } from "./remove-tree";
import { createSidecarWorkflowRuntime } from "./sidecar-workflow-runtime";

const hubPrincipal: Principal = { kind: "hub" };

const resolvedInboundMailPolicy = {
  clean: "admit",
  error: "reject",
  untrustedFrom: "reject",
  mismatchedFrom: "reject",
  absentFrom: "reject",
  invalid: "reject",
  missing: "reject",
  unknown: "reject",
} as const;

const dirs: string[] = [];
afterEach(async () => {
  await Promise.all(
    dirs.splice(0).map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

// A runtime over a sidecar data dir that exists, as the sidecar's boot
// makes it before the runtime restores.
async function sidecarRuntime() {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wf-runtime-"));
  dirs.push(root);
  const dataDir = path.join(root, "sidecar");
  await fs.mkdir(dataDir);
  const signingKey = await generateKeyPair();
  const repoStore = createWorkflowRunLocalRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir,
    signingKey,
  });
  const runtime = createSidecarWorkflowRuntime({
    ...DEFAULT_SIDECAR_CAPACITY,
    transport: createInMemoryTransport(),
    repoStore,
    isConnectionLost: () => false,
    signingKeySeed: signingKey.privateKey,
    credentialCipher: createNoopCredentialCipher(),
    createAgentCrypto: createEd25519Crypto,
    assertSourceBuildable: () => undefined,
    multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    multistepSubprocessSpawner: (): never => {
      throw new Error("no workflow child is spawned in this test");
    },
    closureStore: createTestClosureStore(dataDir),
    resolveInboundMailPolicy: () => resolvedInboundMailPolicy,
    inertFlatNamespaceStepIds: (args) => args.definition.stepOrder,
    removeChildState: removeTree,
  })({
    sessions: { deleteAgentDir: async () => undefined },
    keyStore: {
      loadOrGenerateKey: async () => ({
        keyPair: await generateKeyPair(),
        isNew: false,
      }),
    },
    publishWorkflowInferenceEvent: () => undefined,
    publishWorkflowSuspension: () => undefined,
    publishWorkflowSuspensionRelease: () => undefined,
    pushWorkflowRunPack: () =>
      Promise.reject(new Error("no pack is pushed in this test")),
    inboundMailPolicyRegistry: {
      register: () => undefined,
      unregister: () => undefined,
    },
  });
  return { root, repoStore, runtime };
}

describe("createSidecarWorkflowRuntime", () => {
  test("restores an empty data dir and holds no deployments", async () => {
    const { runtime } = await sidecarRuntime();

    await runtime.restore();

    expect(runtime.getIncarnations()).toEqual([]);
  });

  test("applies a Hub pack to the sidecar's store", async () => {
    const { root, repoStore, runtime } = await sidecarRuntime();
    const hub = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: path.join(root, "hub"),
      signingKey: await generateKeyPair(),
    });
    const agentAddress = "run_runtime@workflow.test";
    const repoId = workflowRunRepoIdForAddress(agentAddress);
    await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "Initialize workflow run",
    });
    const pack = await hub.repoStore.createPack(
      hubPrincipal,
      repoId,
      "refs/heads/main",
    );

    await runtime.applyWorkflowRunPack({ agentAddress, repoId, ...pack });

    expect(
      await repoStore.resolveRef(hubPrincipal, repoId, "refs/heads/main"),
    ).toBe(pack.commitSha);
  });
});
