// Pins C-A: the multi-step undeploy hook must shut down the per-
// deployment supervisor so the workflow-process child, its IPC pipes,
// and its event-channel fd are released. Without the shutdown the
// supervisor's reference outlives every other piece of routing state
// the undeploy hook tears down, leaking the child for the life of the
// sidecar.
//
// The harness drives the multi-step deploy through the same spawn
// handshake the existing wiring tests use, captures the
// `SubprocessHandle.kill` call, and asserts that `undeploy(frame)`
// invokes it and awaits the handle's `exited` settlement.

import { describe, test, expect } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import {
  createEd25519Crypto,
  createNoopCredentialCipher,
  generateKeyPair,
} from "@intx/crypto";
import { deriveWorkflowRunId, hexEncode } from "@intx/types";
import { createInMemoryTransport } from "@intx/mail-memory";
import type { RepoId, RepoStore } from "@intx/hub-sessions";
import {
  createControlChannelSender,
  type SubprocessHandle,
  type SubprocessSpawner,
} from "@intx/workflow-host";
import {
  WorkflowProjectionDefinition,
  type AgentDeployFrame,
} from "@intx/types/sidecar";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import type { WorkflowDefinition } from "@intx/workflow";
import { projectLiveToInert } from "@intx/workflow/projection";
import {
  createChangeNotifier,
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  readPayloadsOfType,
  waitForUpstreamPayload,
  sendDefinition,
} from "@intx/workflow-host/testing";
import { DEFAULT_SIDECAR_CAPACITY } from "@intx/types/sidecar";
import { stepWorkspaceDir } from "../child/substrate-factory";
import {
  createNodeStorageRuntime,
  normalizeRuntime,
} from "@intx/storage-isogit/node";
import {
  createRepoDirectoryReads,
  type LocalRepoStore,
} from "@intx/hub-sessions/substrate";
import { createSidecarDeployRouter } from "./workflow-host-wiring";
import {
  createMultistepDrainRouter,
  createMultistepMailRouter,
  createMultistepSignalRouter,
} from "./workflow-run-pack-client";

// eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- a hand-built live definition cannot satisfy the full WorkflowDefinition nominal type; it stands in for a real closure evaluation
const LIVE_DEFINITION = {
  id: "wf-undeploy-supervisor",
  triggers: [{ type: "manual" }],
  stepOrder: ["step-1"],
  steps: {
    "step-1": {
      kind: "step",
      id: "step-1",
      agent: {
        id: "agent-step-1",
        systemPrompt: "sys",
        capabilities: [],
        toolFactories: [],
        inference: { sources: [] },
      },
    },
  },
} as unknown as WorkflowDefinition;
// What the child reports, and the hash the hub approved for it.
const PROJECTION = WorkflowProjectionDefinition.assert(
  projectLiveToInert(LIVE_DEFINITION),
);
const APPROVED_WIRE_HASH = await computeWireDefinitionHash(PROJECTION);

function deriveWorkflowRunRepoId(agentAddress: string): string {
  return agentAddress.replaceAll(/[^a-zA-Z0-9_-]/g, "-");
}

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

function deployHostBindings() {
  return {
    deriveWorkflowRunRepoId,
    inertFlatNamespaceStepIds: (args: {
      definition: { readonly stepOrder: readonly string[] };
    }) => args.definition.stepOrder,
    sourceAssetGitDir: (gitDirRoot: string, assetId: string) =>
      path.join(gitDirRoot, assetId),
    readRegistries: () => new Map(),
    resolveHostPlatform: () => ({ os: "linux", cpu: "arm64" }),
    resolveInboundMailPolicy: () => resolvedInboundMailPolicy,
    materializeWorkflowAssets: () => Promise.resolve(undefined),
    maxInlineAssetPayloadBytes: 32 * 1024 * 1024,
    closureCacheMaxBytes: 1_000_000,
    registryMaxTarballBytes: 1_000_000,
    multistepBinaryPath: "/fake/bin/workflow-child",
    multistepSubprocessSpawner: (): never => {
      throw new Error("workflow child spawner was not provided");
    },
    createWorkflowCache: () => ({}),
    applyFrozenWorkflowClosure: (): never => {
      throw new Error("frozen closure apply was not provided");
    },
  };
}

type StoreWithRuntime = RepoStore & Pick<LocalRepoStore, "normalizedRuntime">;

function createSpawnTestRepoStore(tempBase: string): StoreWithRuntime {
  const stub: Partial<StoreWithRuntime> = {
    normalizedRuntime: normalizeRuntime(createNodeStorageRuntime()),
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(repoId: RepoId): string {
      return path.join(tempBase, repoId.kind, repoId.id);
    },
    async writeTreePreservingPrefix(_p, _id, _ref, args) {
      await args.merge(new Map());
      return { commitSha: "stub-sha", newlyTerminalRuns: [] };
    },
    async writeTreeDelta(_p, _id, _ref, args) {
      await args.computeDelta(null, {
        listDirOids: async () => [],
        readBlobByOid: async (oid) => {
          throw new Error(`stub RepoStore holds no blob ${oid}`);
        },
      });
      return { commitSha: "stub-sha", newlyTerminalRuns: [] };
    },
    // Mirror the `getRepoDir` layout so a write lands where a working-tree
    // read looks for it.
    async writeTree(_p, repoId, _ref, content) {
      const dir = path.join(tempBase, repoId.kind, repoId.id);
      for (const [relPath, contents] of Object.entries(content.files)) {
        const full = path.join(dir, relPath);
        await fs.mkdir(path.dirname(full), { recursive: true });
        await fs.writeFile(full, contents);
      }
      return { commitSha: "stub-sha", newlyTerminalRuns: [] };
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub
  return new Proxy(stub as StoreWithRuntime, {
    get(target, prop, receiver) {
      const value = Reflect.get(target, prop, receiver);
      if (value !== undefined) return value;
      return () => {
        throw new Error(
          `stub RepoStore: ${String(prop)} not implemented for this test`,
        );
      };
    },
  });
}

describe("createSidecarDeployRouter multi-step undeploy shuts the supervisor down", () => {
  test.each([
    "undeploy",
    "stop then undeploy",
    "repeated cancel then undeploy",
  ] as const)(
    "%s invokes the spawned child's kill and awaits exited",
    async (operation) => {
      // Per-spawn tracking.
      type Spawn = {
        handle: SubprocessHandle;
        childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
        supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
        eventChildToSupervisor: ReturnType<typeof createMemoryFrameStream>;
        env: Record<string, string>;
        killed: boolean;
        exitedResolved: boolean;
        resolveExited: (code: number) => void;
      };
      const spawns: Spawn[] = [];
      const spawnsChanges = createChangeNotifier();
      const refTipReports: { agentAddress: string; childKilled: boolean }[] =
        [];

      const spawner: SubprocessSpawner = ({ env }) => {
        const supervisorToChild = createMemoryNdjsonStream();
        const childToSupervisor = createMemoryNdjsonStream();
        const eventChildToSupervisor = createMemoryFrameStream();
        let resolveExit: ((code: number) => void) | undefined;
        const exited = new Promise<number>((resolve) => {
          resolveExit = resolve;
        });
        const entry: Spawn = {
          // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- assigned below
          handle: undefined as unknown as SubprocessHandle,
          supervisorToChild,
          childToSupervisor,
          eventChildToSupervisor,
          env,
          killed: false,
          exitedResolved: false,
          resolveExited: (code) => {
            entry.exitedResolved = true;
            resolveExit?.(code);
          },
        };
        const handle: SubprocessHandle = {
          pid: 5100 + spawns.length,
          controlWriter: supervisorToChild.writer,
          controlReader: childToSupervisor.reader,
          eventReader: eventChildToSupervisor.reader,
          kill: () => {
            entry.killed = true;
            childToSupervisor.close();
            eventChildToSupervisor.close();
            entry.resolveExited(0);
          },
          exited,
        };
        entry.handle = handle;
        spawns.push(entry);
        spawnsChanges.notify();
        return handle;
      };

      const transport = createInMemoryTransport();
      const keyPair = await generateKeyPair();
      const tempBase = await fs.mkdtemp(
        path.join(os.tmpdir(), "sidecar-undeploy-supervisor-"),
      );
      const dataDir = await fs.mkdtemp(
        path.join(os.tmpdir(), "sidecar-undeploy-supervisor-data-"),
      );
      const repoStore = createSpawnTestRepoStore(tempBase);

      const mailRouter = createMultistepMailRouter();
      const signalRouter = createMultistepSignalRouter();
      const drainRouter = createMultistepDrainRouter();

      const router = createSidecarDeployRouter({
        ...DEFAULT_SIDECAR_CAPACITY,
        ...deployHostBindings(),
        sessions: { deleteAgentDir: async () => undefined },
        keyStore: {
          loadOrGenerateKey: async () => ({
            keyPair: await generateKeyPair(),
            isNew: false,
          }),
        },
        transport,
        repoStore,
        signingKeySeed: keyPair.privateKey,
        credentialCipher: createNoopCredentialCipher(),
        createAgentCrypto: createEd25519Crypto,
        assertSourceBuildable: () => undefined,
        registerDeployment: () => {
          /* no-op */
        },
        removeRunRepository: async () => undefined,
        unregisterDeployment: () => {
          /* no-op */
        },
        reportDeploymentRefTips: async ({ agentAddress }) => {
          refTipReports.push({
            agentAddress,
            childKilled: spawns.every((entry) => entry.killed),
          });
          return { "refs/heads/main": "main-tip" };
        },
        multistepSubprocessSpawner: spawner,
        multistepSubstrateEnv: {
          SIDECAR_DATA_DIR: dataDir,
        },
        // Source-ref is the only deploy lineage: the router materializes the
        // pin's closure through this dependency for the child, which reports the
        // single-step `step-1` definition.
        applyFrozenWorkflowClosure: (applyArgs) =>
          Promise.resolve({
            packageDir: path.join(applyArgs.instanceDir, "package"),
          }),
        multistepMailRouter: mailRouter,
        multistepSignalRouter: signalRouter,
        multistepDrainRouter: drainRouter,
      });

      const frame: AgentDeployFrame = {
        type: "agent.deploy",
        requestId: "deploy-test",
        // Single-step projection: the address carries the canonical
        // `run_<id>@<domain>` shape.
        agentAddress: "run_undeploy-supervisor@example.com",
        generation: 1,
        config: {
          sessionId: "s",
        },
        workflow: {
          approvedWireHash: APPROVED_WIRE_HASH,
          // Source-ref is the only deploy lineage: the frame carries no inline
          // definition, only the pin the sidecar re-materializes (the injected
          // closure stub above evaluates it to a single-step `step-1` definition).
          sourceRef: {
            source: { kind: "registry", registry: "test-registry" },
            closure: { schemaVersion: "1", topLevel: [], entries: [] },
          },
          sources: {
            "step-1": [
              {
                id: "step-1",
                provider: "anthropic",
                baseURL: "https://api.anthropic.com",
                credentialId: "sk-step-1",
                model: "claude-3-5",
              },
            ],
          },
        },
      };

      const deployPromise = router.deploy(frame);

      await spawnsChanges.until(() => spawns.length > 0);
      const spawn = spawns[0];
      if (spawn === undefined) throw new Error("unreachable");

      const channelId = spawn.env.IPC_CHANNEL_ID;
      if (channelId === undefined) {
        throw new Error("IPC_CHANNEL_ID missing from spawn env");
      }
      const childIpcKeyPair = await generateKeyPair();
      const childSender = createControlChannelSender({
        privateKeySeed: childIpcKeyPair.privateKey,
        channelId,
        writer: {
          write(line: string) {
            spawn.childToSupervisor.inject(line);
            return Promise.resolve();
          },
        },
      });
      await sendDefinition(childSender, {
        childPid: spawn.handle.pid,
        childPublicKey: hexEncode(childIpcKeyPair.publicKey),
        projection: PROJECTION,
      });
      await childSender.send({ type: "ready" });

      await deployPromise;

      expect(spawn.killed).toBe(false);
      expect(spawn.exitedResolved).toBe(false);

      const undeploy = router.undeploy;
      if (undeploy === undefined) {
        throw new Error("router.undeploy is undefined");
      }

      // Pre-seed the on-disk per-step scratch the child roots under
      // `<dataDir>/workflow-step-state/<anchorRunId>/`. The top-level run's
      // step workspace is the one the child writes now, and the per-run
      // cleanup keeps it; a stale `runs/<runId>/` subtree models a leftover
      // the per-run cleanup did not drop. The `warm/` workspace and the local
      // conversation copy under `<dataDir>/agent-conversation-state/<anchorRunId>/`
      // model leftover directories that no current code writes. An unrelated
      // deployment's step state and conversation copy must survive the sweep.
      const anchorRunId = deriveWorkflowRunRepoId(frame.agentAddress);
      const stepStateRoot = path.join(dataDir, "workflow-step-state");
      const topRunWorkspaceFile = path.join(
        stepWorkspaceDir({
          dataDir,
          workflowRunRepoId: { kind: "workflow-run", id: anchorRunId },
          runId: deriveWorkflowRunId(frame.agentAddress),
          stepId: "step-1",
          attempt: 1,
        }),
        "notes.txt",
      );
      const legacyWarmWorkspaceFile = path.join(
        stepStateRoot,
        anchorRunId,
        "warm",
        encodeURIComponent("step-1"),
        "workspace",
        "notes.txt",
      );
      const leftoverFile = path.join(
        stepWorkspaceDir({
          dataDir,
          workflowRunRepoId: { kind: "workflow-run", id: anchorRunId },
          runId: "run-stale",
          stepId: "step-1",
          attempt: 1,
        }),
        "scratch.txt",
      );
      const otherDeploymentFile = path.join(
        stepStateRoot,
        "other-deployment",
        "warm",
        "step-1",
        "workspace",
        "keep.txt",
      );
      const conversationRoot = path.join(dataDir, "agent-conversation-state");
      const conversationFile = path.join(
        conversationRoot,
        anchorRunId,
        encodeURIComponent("step-1"),
        "checkpoint.json",
      );
      const otherConversationFile = path.join(
        conversationRoot,
        "other-deployment",
        "step-1",
        "checkpoint.json",
      );
      for (const file of [
        topRunWorkspaceFile,
        legacyWarmWorkspaceFile,
        leftoverFile,
        otherDeploymentFile,
        conversationFile,
        otherConversationFile,
      ]) {
        await fs.mkdir(path.dirname(file), { recursive: true });
        await fs.writeFile(file, "x");
      }

      if (operation === "stop then undeploy") {
        if (router.control === undefined)
          throw new Error("router.control is undefined");
        const command = {
          type: "workflow.control",
          requestId: "stop-request",
          action: "stop",
          runId: "run_undeploy-supervisor",
          agentAddress: frame.agentAddress,
          generation: 1,
          reason: "Lifetime expired",
        } as const;
        const cancelling = router
          .control({ ...command, action: "cancel" })
          .catch((cause: unknown) => cause);
        await waitForUpstreamPayload(spawn.supervisorToChild, "cancel.prepare");
        const retry = router
          .control({ ...command, requestId: "cancel-retry", action: "cancel" })
          .catch((cause: unknown) => cause);
        const stopped = await Promise.all([
          router.control(command),
          router.control(command),
        ]);
        // Each stop reports the ref tips only after the child has exited.
        expect(stopped).toEqual([
          { refTips: { "refs/heads/main": "main-tip" } },
          { refTips: { "refs/heads/main": "main-tip" } },
        ]);
        expect(refTipReports).toEqual([
          { agentAddress: frame.agentAddress, childKilled: true },
          { agentAddress: frame.agentAddress, childKilled: true },
        ]);
        expect(await cancelling).toBeInstanceOf(Error);
        expect(await retry).toBeInstanceOf(Error);
        expect(
          readPayloadsOfType(
            spawn.supervisorToChild.flushed(),
            "cancel.prepare",
          ),
        ).toHaveLength(1);
      } else {
        if (operation === "repeated cancel then undeploy") {
          if (router.control === undefined)
            throw new Error("router.control is undefined");
          const command = {
            type: "workflow.control",
            requestId: "cancel-request",
            action: "cancel",
            runId: "run_undeploy-supervisor",
            agentAddress: frame.agentAddress,
            generation: 1,
            reason: "Lifetime expired",
          } as const;
          const cancelling = router.control(command);
          const prepare = await waitForUpstreamPayload(
            spawn.supervisorToChild,
            "cancel.prepare",
          );
          await childSender.send({
            type: "cancel.prepared",
            data: { requestId: prepare.data.requestId },
          });
          await cancelling;
          // The Hub resends cancel on each sweep until the run is terminal;
          // the resend must not sign another CancelRequested.
          await router.control({ ...command, requestId: "cancel-resend" });
          expect(
            readPayloadsOfType(
              spawn.supervisorToChild.flushed(),
              "cancel.prepare",
            ),
          ).toHaveLength(1);
        }
        await undeploy({
          type: "agent.undeploy",
          requestId: "undeploy-test",
          agentAddress: frame.agentAddress,
          generation: 1,
          reason: "test undeploy",
        });
      }

      expect(spawn.killed).toBe(true);
      expect(spawn.exitedResolved).toBe(true);

      if (operation === "stop then undeploy") {
        expect(await fs.readFile(topRunWorkspaceFile, "utf8")).toBe("x");
        expect(await fs.readFile(legacyWarmWorkspaceFile, "utf8")).toBe("x");
        expect(await fs.readFile(leftoverFile, "utf8")).toBe("x");
        await undeploy({
          type: "agent.undeploy",
          requestId: "undeploy-after-stop",
          agentAddress: frame.agentAddress,
          generation: 1,
          reason: "Release retained scratch after stop",
        });
      }
      // Undeploy reclaims the step scratch, the legacy `warm/` workspace
      // included, even after stop has already removed the supervisor
      // registration.
      await expect(
        fs.stat(path.join(stepStateRoot, anchorRunId)),
      ).rejects.toMatchObject({ code: "ENOENT" });
      // The legacy local conversation copy goes too.
      await expect(
        fs.stat(path.join(conversationRoot, anchorRunId)),
      ).rejects.toThrow();
      // A different deployment's state is untouched: the sweep is scoped to
      // this deployment's `<anchorRunId>` subtrees only.
      expect(await fs.readFile(otherDeploymentFile, "utf8")).toBe("x");
      expect(await fs.readFile(otherConversationFile, "utf8")).toBe("x");
    },
  );
});
