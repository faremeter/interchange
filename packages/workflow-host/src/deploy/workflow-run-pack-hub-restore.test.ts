import { expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import { generateKeyPair } from "@intx/crypto";
import {
  readWorkflowRunRefTips,
  WORKFLOW_RUN_GITIGNORE_PATH,
} from "@intx/hub-sessions";
import { createAgentRepoStore } from "@intx/hub-sessions/agent-repo";
import {
  enqueueInbox,
  type Principal,
  type RepoId,
  type WorkflowRunSupervisorPrincipal,
} from "@intx/hub-sessions/substrate";

import {
  createDeploymentAddressRegistry,
  createWorkflowRunPackClient,
  createWorkflowRunPackPushingRepoStore,
} from "./workflow-run-pack-client";
import { createWorkflowRunPackRestorer } from "./workflow-run-pack-restore";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

const SENDER = "sender@workflow.test";
const EVENTS = "refs/heads/events";

function deriveWorkflowRunRepoId(agentAddress: string): string {
  return agentAddress.replaceAll(/[^a-zA-Z0-9_-]/g, "-");
}

// The Hub comes back from a backup taken before it received the sidecar's
// last commits, while the sidecar kept running and still holds the tip the
// Hub acked before.
test("a Hub restored behind a sidecar gets the rest at the next welcome and takes the next commit", async () => {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "wfr-hub-restore-"));
  try {
    const hubDir = path.join(root, "hub");
    const hubKey = await generateKeyPair();
    let hub = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: hubDir,
      signingKey: hubKey,
    });
    const sidecar = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: path.join(root, "sidecar"),
      signingKey: await generateKeyPair(),
    });
    const agentAddress = "run_hub_restore@workflow.test";
    const repoId: RepoId = {
      kind: "workflow-run",
      id: deriveWorkflowRunRepoId(agentAddress),
    };
    const hubPrincipal: Principal = { kind: "hub" };
    const supervisorPrincipal: WorkflowRunSupervisorPrincipal = {
      kind: "supervisor",
      anchorRunId: repoId.id,
    };

    const packClient = createWorkflowRunPackClient({
      substrate: sidecar.repoStore,
      hubLink: {
        async pushWorkflowRunPack(pack) {
          await hub.repoStore.receivePack(
            hubPrincipal,
            pack.repoId,
            pack.ref,
            pack.pack,
            pack.commitSha,
            await hub.repoStore.resolveRef(hubPrincipal, pack.repoId, pack.ref),
          );
        },
      },
    });
    await hub.repoStore.writeTree(hubPrincipal, repoId, "refs/heads/main", {
      files: { [WORKFLOW_RUN_GITIGNORE_PATH]: "" },
      message: "Initialize workflow run",
    });
    const restore = createWorkflowRunPackRestorer({
      substrate: sidecar.repoStore,
      markRestored: packClient.markRestored,
      deriveWorkflowRunRepoId,
    });
    await restore({
      agentAddress,
      repoId,
      ...(await hub.repoStore.createPack(
        hubPrincipal,
        repoId,
        "refs/heads/main",
      )),
    });

    const registry = createDeploymentAddressRegistry();
    registry.record(repoId.id, { agentAddress, generation: 1 });
    const pusher = createWorkflowRunPackPushingRepoStore({
      underlying: sidecar.repoStore,
      packClient,
      registry,
      isConnectionLost: () => false,
      deriveWorkflowRunRepoId,
    });
    let received = 0;
    const deliver = async () => {
      received += 1;
      await enqueueInbox(pusher, supervisorPrincipal, repoId, {
        address: agentAddress,
        messageId: `message-${String(received)}`,
        authenticatedSender: SENDER,
        receivedAt: received,
      });
      await pusher.flushWorkflowRunPushes(repoId, EVENTS);
    };
    const tip = (store: typeof hub) =>
      store.repoStore.resolveRef(hubPrincipal, repoId, EVENTS);

    await deliver();
    const backupDir = path.join(root, "backup");
    await fs.cp(hubDir, backupDir, { recursive: true });
    const backedUp = await tip(hub);
    await deliver();
    await deliver();
    expect(await tip(hub)).toBe(await tip(sidecar));

    // The link drops, the Hub restarts from the backup, and the run waits:
    // it writes nothing that would push.
    pusher.markAddressUnroutable(agentAddress);
    await fs.rm(hubDir, { recursive: true });
    await fs.cp(backupDir, hubDir, { recursive: true });
    hub = createAgentRepoStore({
      runtime: createNodeStorageRuntime(),
      dataDir: hubDir,
      signingKey: hubKey,
    });
    expect(await tip(hub)).toBe(backedUp);

    pusher.adoptHubRefTips(
      agentAddress,
      await readWorkflowRunRefTips(hub.repoStore, agentAddress, {
        durable: false,
      }),
    );
    pusher.notifyAddressRoutable(agentAddress);
    await pusher.flushWorkflowRunPushes(repoId, "refs/heads/main");
    await pusher.flushWorkflowRunPushes(repoId, EVENTS);
    expect(await tip(hub)).toBe(await tip(sidecar));

    await deliver();
    expect(await tip(hub)).toBe(await tip(sidecar));
  } finally {
    await fs.rm(root, { recursive: true, force: true });
  }
});
