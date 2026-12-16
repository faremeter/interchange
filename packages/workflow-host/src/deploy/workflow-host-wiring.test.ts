import { describe, test, expect, afterAll, afterEach, spyOn } from "bun:test";
import { createHash } from "node:crypto";
import { readFileSync } from "node:fs";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";

import { type } from "arktype";

import {
  createEd25519Crypto,
  createNoopCredentialCipher,
  generateKeyPair,
} from "@intx/crypto";
import { hexEncode } from "@intx/types";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import {
  canonicalJsonStringify,
  computeWireDefinitionHash,
} from "@intx/types/wire-definition-hash";
import {
  deriveWorkflowRunId,
  workflowRunRepoIdForAddress,
} from "@intx/types/workflow-run-id";
import { createInMemoryTransport } from "@intx/mail-memory";
import { RefNotDurableError, type StorageRuntime } from "@intx/storage-isogit";
import {
  syncRemovedPathDurable,
  createNodeStorageRuntime,
  normalizeRuntime,
} from "@intx/storage-isogit/node";
import { createRootedStorageRuntime } from "@intx/storage-isogit/testing";
import {
  createRepoDirectoryReads,
  WriteNotDurableError,
  type LocalRepoStore,
} from "@intx/hub-sessions/substrate";
import type { RepoId, RepoStore } from "@intx/hub-sessions";
import {
  ControlPayload,
  createControlChannelSender,
  SignedEnvelope,
  type ControlChannelSender,
  type EventPayload,
  type SubprocessHandle,
  type SubprocessSpawner,
} from "@intx/workflow-host";
import type { WorkflowDefinition } from "@intx/workflow";
import { projectLiveToInert } from "@intx/workflow/projection";
import {
  DEFAULT_SIDECAR_CAPACITY,
  DeploymentRejectedError,
  DeploymentStoppedFrame,
  HostedIncarnation,
  MAX_DEPLOYMENT_ERROR_LENGTH,
  WORKFLOW_CONTROL_INITIALIZING_ERROR,
  WorkflowProjectionDefinition,
  type AgentDeployFrame,
  type WorkflowRunRefTips,
} from "@intx/types/sidecar";
import { waitUntil } from "@intx/types/testing";
import {
  createMemoryFrameStream,
  createMemoryNdjsonStream,
  createSpawnObserver,
  createChangeNotifier,
  createStubRepoStore,
  sendDefinition,
  waitForUpstreamPayload,
  inboundDelivery,
  waitForUpstreamPayloads,
} from "@intx/workflow-host/testing";
import { wrapHubTransportAsMailBus } from "../mail-bus/index";
import {
  assembleRunCredentialsSnapshot,
  createClosableMailBus,
  createSidecarDeployRouter,
  createSidecarWorkflowSupervisor,
  STEP_INFERENCE_SOURCES_ENV_KEY,
  validateWorkflowProjection,
  type SidecarDeployRouter,
} from "./workflow-host-wiring";
import {
  createTestClosureStore,
  type TestClosureApply,
} from "./closure-store.test-helpers";
import { removeTree } from "./remove-tree";
import type { DispatchDiagnostics } from "../supervisor/types";
import { conversationStateRoot } from "../conversation-state-root";
import {
  createDeploymentAddressRegistry,
  createMultistepCredentialsRouter,
  createMultistepGrantsRouter,
  createMultistepMailRouter,
  type MultistepCredentialsRouter,
  type MultistepGrantsRouter,
  type MultistepMailRouter,
} from "./workflow-run-pack-client";
import {
  scanWorkflowRunRecords,
  markWorkflowRunRecord,
  markWorkflowRunRecordInStandby,
  writeWorkflowRunRecord,
  updateWorkflowRunRecordCredentials,
  WorkflowRunRecord,
} from "./workflow-run-record";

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

const recordRuntime = normalizeRuntime(createNodeStorageRuntime());

function deployHostBindings() {
  return {
    removeChildState: removeTree,
    inertFlatNamespaceStepIds: (args: {
      definition: { readonly stepOrder: readonly string[] };
    }) => args.definition.stepOrder,
    resolveInboundMailPolicy: () => resolvedInboundMailPolicy,
    multistepSubprocessSpawner: (): never => {
      throw new Error("workflow child spawner was not provided");
    },
  };
}

function createMinimalStubRepoStore(): RepoStore {
  const stub: Partial<RepoStore> = {
    directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
    getRepoDir(_repoId: RepoId): string {
      return "/tmp/unused";
    },
    async writeTreePreservingPrefix(_p, _id, _ref, args) {
      // The wiring test exercises signature attribution by driving a
      // requestCancel; the merge callback runs once with an empty
      // pre-image.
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
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; the wiring test exercises only getRepoDir, directoryReads and the substrate writes
  return new Proxy(stub as RepoStore, {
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

// The production hook removes the run repository, and the run record inside it.
function removeRunDirectory(dataDir: string) {
  return async (runId: string) => {
    const dir = path.join(dataDir, "workflow-runs", runId);
    await fs.rm(dir, {
      recursive: true,
      force: true,
    });
    await syncRemovedPathDurable(dir);
  };
}

describe("createSidecarWorkflowSupervisor", () => {
  test("constructs the supervisor with the sidecar's bindings and signs CancelRequested via the host's signing key", async () => {
    const transport = createInMemoryTransport();
    const keyPair = await generateKeyPair();
    const repoStore = createMinimalStubRepoStore();

    const spawner: SubprocessSpawner = () => {
      throw new Error("spawner not invoked in this test");
    };

    const wired = createSidecarWorkflowSupervisor({
      transport,
      repoStore,
      signingKeySeed: keyPair.privateKey,
      workflowRunRepoId: { kind: "workflow-run", id: "wire-test" },
      workflowRunRef: "refs/heads/main",
      runId: "wire-test",
      deploymentMailAddress: "wire-test@example.com",
      layoutSteps: () => Promise.resolve(["step1"]),
      substrateEnv: { DATA_DIR: "/tmp/wire" },
      subprocessSpawner: spawner,
    });

    expect(typeof wired.supervisor.spawn).toBe("function");

    const result = await wired.supervisor.requestCancel({
      runId: "r-wire-1",
      origin: "supervisor-operator",
      reason: "wiring test",
      at: "2026-01-01T00:00:00.000Z",
    });
    expect(result.commitSha).toBe("stub-sha");
    expect(result.seq).toBe(1);
  });

  test("routeInbound rejects when no subscriber is registered so undelivered mail is withheld", async () => {
    const transport = createInMemoryTransport();
    // generateKeyPair is async; this test only exercises the
    // mail-routing path so we synthesize a 32-byte seed without
    // calling crypto.
    const fakeSeed = new Uint8Array(32);
    const repoStore = createMinimalStubRepoStore();
    const wired = createSidecarWorkflowSupervisor({
      transport,
      repoStore,
      signingKeySeed: fakeSeed,
      workflowRunRepoId: { kind: "workflow-run", id: "inbound" },
      workflowRunRef: "refs/heads/main",
      runId: "inbound",
      deploymentMailAddress: "inbound@example.com",
      layoutSteps: () => Promise.resolve(["step1"]),
      substrateEnv: {},
      subprocessSpawner: () => {
        throw new Error("spawner not invoked in this test");
      },
    });
    // Without a subscriber the delivery is not durably accepted, so
    // routeInbound rejects: the hub-link then withholds the ack and the hub
    // redelivers, rather than silently dropping (which under the ack model
    // would be an acked loss).
    await expect(
      wired.routeInbound(inboundDelivery(new TextEncoder().encode("hello"))),
    ).rejects.toThrow(/no active mail subscriber/);
  });

  test("onRunStart fails a poisoned run and passes an unpoisoned one", async () => {
    // A poisoned run (its `run.grants` write failed) must be rejected at the
    // barrier rather than started without its grants. An
    // unpoisoned run with a per-run grants file on disk resolves normally.
    const tempBase = await createTempBaseDir("sidecar-poison-barrier-");
    const anchorRunId = "dep-poison";
    const cleanRunId = "run-clean";
    const grantsDir = path.join(
      tempBase,
      "workflow-run",
      anchorRunId,
      "runs",
      cleanRunId,
    );
    await fs.mkdir(grantsDir, { recursive: true });
    const runGrants = [
      { id: "g1", resource: "tool:send-mail", effect: "allow" },
    ];
    await fs.writeFile(
      path.join(grantsDir, "grants.json"),
      JSON.stringify({ grants: runGrants }),
    );

    const readStub: Partial<RepoStore> = {
      directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
      getRepoDir(repoId: RepoId): string {
        return path.join(tempBase, repoId.kind, repoId.id);
      },
    };
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; onRunStart reads only through getRepoDir and directoryReads
    const repoStore = new Proxy(readStub as RepoStore, {
      get(target, prop, receiver) {
        const value = Reflect.get(target, prop, receiver);
        if (value !== undefined) return value;
        return () => {
          throw new Error(`stub RepoStore: ${String(prop)} not implemented`);
        };
      },
    });

    const wired = createSidecarWorkflowSupervisor({
      transport: createInMemoryTransport(),
      repoStore,
      signingKeySeed: new Uint8Array(32),
      workflowRunRepoId: { kind: "workflow-run", id: anchorRunId },
      workflowRunRef: "refs/heads/main",
      runId: anchorRunId,
      deploymentMailAddress: `${anchorRunId}@example.com`,
      layoutSteps: () => Promise.resolve(["step-1"]),
      substrateEnv: {},
      subprocessSpawner: () => {
        throw new Error("spawner not invoked in this test");
      },
      isRunPoisoned: (runId) => runId === "run-poisoned",
    });

    const stepIds = ["step-1"];
    await expect(
      wired.onRunStart({ runId: "run-poisoned", anchorRunId, stepIds }),
    ).rejects.toThrow(/grants write failed/);

    const snapshot = await wired.onRunStart({
      runId: cleanRunId,
      anchorRunId,
      stepIds,
    });
    expect(snapshot?.steps).toHaveLength(1);
    expect(snapshot?.steps[0]?.grants).toEqual(runGrants);
  });
});

// --------------------------------------------------------------------
// Multi-step branch tests
// --------------------------------------------------------------------

// The child-process stream trio every deploy test wires. Registered here
// rather than per test so the three streams are always reachable for
// teardown: the deploy starts pumps that read them for as long as they stay
// open, and a test that fails before its own teardown line leaves those pumps
// running in a worker that is shared across files. Each test destructures
// only the handles it drives; the rest stay owned by the reaper below, which
// is why no test needs a `void` to silence the unused-binding rule any more.
//
// The exit resolver is deliberately NOT registered here. The reaper must not
// settle an exit (see below), and a test that settles its own takes the
// resolver off `createChildStreams()`'s return.
const liveChildStreams: {
  supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
  childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
  eventChildToSupervisor: ReturnType<typeof createMemoryFrameStream>;
}[] = [];

const STOPPED_TIPS = {
  "refs/heads/main": "c".repeat(40),
  "refs/heads/events": null,
};

// The addresses of every incarnation the router holds, whatever its state.
function heldAddresses(router: SidecarDeployRouter): string[] {
  return router.incarnations().map((incarnation) => incarnation.address);
}

function createChildStreams() {
  const supervisorToChild = createMemoryNdjsonStream();
  const childToSupervisor = createMemoryNdjsonStream();
  const eventChildToSupervisor = createMemoryFrameStream();
  let resolveExit: ((code: number) => void) | undefined;
  const exited = new Promise<number>((resolve) => {
    resolveExit = resolve;
  });
  // The executor above runs synchronously, so the resolver is assigned by the
  // time anything can call this.
  const settleExit = (code: number): void => {
    if (resolveExit === undefined) {
      throw new Error("exit resolver was not captured");
    }
    resolveExit(code);
  };
  liveChildStreams.push({
    supervisorToChild,
    childToSupervisor,
    eventChildToSupervisor,
  });
  return {
    supervisorToChild,
    childToSupervisor,
    eventChildToSupervisor,
    exited,
    resolveExit: settleExit,
  };
}

afterEach(() => {
  // Close both directions so the deploy's pumps unwind. Closing is
  // idempotent, so the tests that already tear themselves down are
  // unaffected.
  //
  // The exit is deliberately left unsettled. Settling it tells a supervisor
  // whose deploy SUCCEEDED that its child died unexpectedly, which it answers
  // by respawning -- and the spawner doubles here hand every spawn the same
  // streams, so the replacement child reads a closed stream and dies on its
  // handshake. The one test that settles its own exit does so after a deploy
  // that fails mid-handshake, where there is no live supervisor to respawn.
  for (const streams of liveChildStreams.splice(0)) {
    streams.childToSupervisor.close();
    streams.eventChildToSupervisor.close();
    streams.supervisorToChild.close();
  }
});

const tempDirs: string[] = [];

async function createTempBaseDir(prefix: string): Promise<string> {
  const dir = await fs.mkdtemp(path.join(os.tmpdir(), prefix));
  tempDirs.push(dir);
  return dir;
}

afterAll(async () => {
  for (const dir of tempDirs.splice(0)) {
    await fs.rm(dir, { recursive: true, force: true });
  }
});

// The supervisor's `parked-correlations.request` control-frame discriminator.
// The re-emit-parked-correlations tests assert this reaches the downstream
// (supervisor -> child) stream when Trigger B fires.
const PARKED_REQUEST_TYPE = "parked-correlations.request";

// One downstream control line is the JSON serialization of a signed envelope:
// `{ envelope: { seq, channelId, payload }, sig }`. The re-emit tests inspect
// `envelope.payload.type` to detect a `parked-correlations.request` without
// verifying the signature (the supervisor's IPC public key is not exposed to
// the test). Structurally validate the envelope-carrying shape and return the
// payload discriminator, or `undefined` when the line is not a typed frame.
const DownstreamFrameShape = type({
  envelope: {
    payload: {
      "type?": "string",
      "+": "ignore",
    },
    "+": "ignore",
  },
  "+": "ignore",
});

function downstreamPayloadType(line: string): string | undefined {
  const parsed: unknown = JSON.parse(line);
  const validated = DownstreamFrameShape(parsed);
  if (validated instanceof type.errors) return undefined;
  return validated.envelope.payload.type;
}

type StoreWithRuntime = RepoStore & Pick<LocalRepoStore, "normalizedRuntime">;

// What a test makes of a tree write: `afterWrite` runs once the files are
// written and may throw, and `holds` answers whether a durable read finds
// what the write left.
type TreeWriteFault = {
  afterWrite: () => void;
  holds: () => Promise<boolean>;
  /** Optional directory backing committed reads separately from the working tree. */
  committedTempBase?: string;
};

/**
 * Build a stub RepoStore whose `getRepoDir` resolves under the supplied
 * tempBase.
 */
// `historyTip`, when given, is the tip every ref resolves to, over an empty
// claim-check tree, so a restored standby's boot recovery can read the run.
function createSpawnTestRepoStore(
  tempBase: string,
  treeWrites: string[],
  historyTip: string | null | undefined,
  runtime: StorageRuntime,
  treeWriteFault?: TreeWriteFault,
): StoreWithRuntime {
  // The stub keeps no history, so a committed read sees what `writeTree` wrote
  // (or `committedTempBase` when a test separates committed and working trees).
  const written = createStubRepoStore(
    treeWriteFault?.committedTempBase ?? tempBase,
  );
  const stub: Partial<StoreWithRuntime> = {
    normalizedRuntime: normalizeRuntime(runtime),
    openCommittedReads: async (principal, repoId, ref, opts) => {
      if (
        opts?.durable === true &&
        treeWriteFault !== undefined &&
        !(await treeWriteFault.holds())
      ) {
        return null;
      }
      return written.openCommittedReads(principal, repoId, ref);
    },
    ...(historyTip !== undefined
      ? {
          resolveRef: async () => historyTip,
          openCommittedReads: async () => null,
          async writeTreeDelta(_p, _id, _ref, args) {
            await args.computeDelta(null, {
              readBlobByOid: async () => new Uint8Array(),
              listDirOids: async () => [],
            });
            return { commitSha: "stub-sha", newlyTerminalRuns: [] };
          },
        }
      : {}),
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
        treeWrites.push(relPath);
      }
      treeWriteFault?.afterWrite();
      return { commitSha: "stub-sha", newlyTerminalRuns: [] };
    },
  };
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; only getRepoDir, directoryReads, the substrate writes and writeTree are exercised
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

type WorkflowProjection = AgentDeployFrame["workflow"];
// A single source: each step's `sources` value is an ordered failover chain,
// so the fixture element type is the chain's member.
type InferenceSourceFixture = WorkflowProjection["sources"][string][number];

type MultistepDeployArgs = {
  sources: WorkflowProjection["sources"];
  definition: {
    id: string;
    triggers: unknown[];
    stepOrder: string[];
    steps: Record<string, unknown>;
  };
  /**
   * Override the deploy frame's `agentAddress`. Tests that drive a single-step
   * projection supply a canonical `run_<id>@<domain>` address here; the default
   * keeps the historical multi-step address for the multi-step tests.
   */
  agentAddress?: string;
  /**
   * Hub-approved wire hash to stamp on the deploy frame's workflow -- the
   * child's `DEFINITION_HASH`. Production always stamps it, so the helper
   * defaults to a placeholder when unset; a test exercising re-verify passes a
   * real computed hash here instead.
   */
  approvedWireHash?: string;
  /**
   * Build a frame with NO `approvedWireHash` to exercise the deploy path's
   * fail-loud guard (the sidecar refuses to recompute a hub-authority hash).
   * Overrides the helper's default placeholder.
   */
  omitApprovedWireHash?: boolean;
};

function makeInferenceSource(id: string): InferenceSourceFixture {
  return {
    id,
    provider: "anthropic",
    baseURL: "https://api.anthropic.com",
    credentialId: `sk-${id}`,
    model: "claude-3-5",
  };
}

/**
 * The inert projection each frame's `approvedWireHash` hashes, keyed by that
 * hash. A fake child reports the projection its spawn env's `DEFINITION_HASH`
 * names, as a real child reports the definition it verified.
 */
const projectionByHash = new Map<string, WorkflowProjectionDefinition>();

/** Register a projection a fake child may report, and return its wire hash. */
function registerProjection(projection: WorkflowProjectionDefinition): string {
  // Synchronous twin of `computeWireDefinitionHash`, so the frame builders
  // stay synchronous.
  const hash = createHash("sha256")
    .update(canonicalJsonStringify(projection))
    .digest("hex");
  projectionByHash.set(hash, projection);
  return hash;
}

/** Send a fake child's `definition` frame for the hash its spawn env names. */
function sendDefinitionFor(
  sender: ControlChannelSender,
  env: Record<string, string> | undefined,
  child: { childPid: number; childPublicKey: string },
): Promise<void> {
  const hash = env?.DEFINITION_HASH;
  const projection =
    hash === undefined ? undefined : projectionByHash.get(hash);
  if (projection === undefined) {
    throw new Error(
      `no registered projection hashes to the spawn env's DEFINITION_HASH ${String(hash)}; build the frame via makeMultistepFrame or registerProjection`,
    );
  }
  return sendDefinition(sender, { ...child, projection });
}

/**
 * Upgrade a test's inert-ish definition to a valid LIVE definition: every step
 * gets a real agent so the definition survives `projectLiveToInert` (a bare
 * `{ kind: "step" }` with no agent throws). `stepOrder` is preserved verbatim,
 * so a definition whose `stepOrder` names a step absent from `steps` still
 * fails to project, as a real child's closure would.
 */
function toLiveClosureDefinition(
  definition: MultistepDeployArgs["definition"],
): WorkflowDefinition {
  const steps: Record<string, unknown> = {};
  for (const stepId of Object.keys(definition.steps)) {
    steps[stepId] = {
      kind: "step",
      id: stepId,
      agent: {
        id: `agent-${stepId}`,
        systemPrompt: "sys",
        capabilities: [],
        toolFactories: [],
        inference: { sources: [] },
      },
    };
  }
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- a hand-built live definition cannot satisfy the full `WorkflowDefinition` nominal type; it stands in for a real closure evaluation, exactly as the restore test's `closureDefinition` does
  return {
    id: definition.id,
    triggers: definition.triggers,
    stepOrder: definition.stepOrder,
    steps,
  } as unknown as WorkflowDefinition;
}

/**
 * Build a source-ref deploy frame. The deploy lineage is source-ref only, so the
 * frame carries NO inline `definition`: it pins each step's inference sources,
 * the hub-approved wire hash, and a placeholder source-ref pin. The runnable
 * definition is decoupled from the frame exactly as production decouples it --
 * the child evaluates the closure and reports its definition. The helper
 * projects the intended live definition (the caller's `definition` arg,
 * upgraded so each step carries a valid agent), stamps its hash as the
 * approved one, and registers the projection for the fake child to report,
 * so a deploy or restore works from the exact topology the caller described
 * without threading it through the frame.
 */
function makeMultistepFrame(args: MultistepDeployArgs): AgentDeployFrame {
  const agentAddress = args.agentAddress ?? "multi@example.com";
  const live = toLiveClosureDefinition(args.definition);
  // The hash the hub would have approved for this definition. A definition
  // that does not project (a test of the deploy path's rejection) keeps the
  // placeholder: its deploy fails before any child reports.
  let projectedHash = "a".repeat(64);
  try {
    const projection = WorkflowProjectionDefinition(projectLiveToInert(live));
    if (!(projection instanceof type.errors)) {
      projectedHash = registerProjection(projection);
    }
  } catch {
    // The projector rejects the definition; the deploy path will too.
  }
  return {
    type: "agent.deploy",
    requestId: "deploy-test",
    agentAddress,
    generation: 1,
    config: { sessionId: "s" },
    workflow: {
      sources: args.sources,
      // Placeholder source-ref pin. The deploy/restore path re-materializes the
      // definition through the injected closure stub, which keys off the
      // deployment id -- not this pin's contents -- so the pin only has to be a
      // well-formed `SourceRefPin`.
      sourceRef: {
        source: { kind: "registry", registry: "test-registry" },
        closure: { schemaVersion: "1", topLevel: [], entries: [] },
      },
      // Production always stamps the hub-approved hash; default a placeholder
      // so a deploy test need not compute one, and only omit it when a test
      // explicitly exercises the fail-loud guard.
      ...(args.omitApprovedWireHash
        ? {}
        : { approvedWireHash: args.approvedWireHash ?? projectedHash }),
    },
  };
}

// Add one spawned body, an onTrigger section or childWorkflow child, whose
// only step pins `source`.
function withReferencedBody(
  frame: AgentDeployFrame,
  source: InferenceSourceFixture,
): AgentDeployFrame {
  if (frame.workflow === undefined) {
    throw new Error("withReferencedBody: the frame carries no workflow");
  }
  const definition = WorkflowProjectionDefinition.assert(
    projectLiveToInert(
      toLiveClosureDefinition({
        id: "wf-body",
        triggers: [{ type: "manual" }],
        stepOrder: ["body-step"],
        steps: { "body-step": { kind: "step" } },
      }),
    ),
  );
  return {
    ...frame,
    workflow: {
      ...frame.workflow,
      referencedDefinitions: [
        { definition, sources: { "body-step": [source] } },
      ],
    },
  };
}

function defaultMultistepSources(): WorkflowProjection["sources"] {
  return {
    "step-1": [makeInferenceSource("step-1")],
    "step-2": [makeInferenceSource("step-2")],
  };
}

describe("createClosableMailBus", () => {
  const ADDRESS = "run_closable@example.com";
  const MESSAGE = {
    to: "recipient@example.com",
    type: "conversation.message" as const,
    content: "hello",
  };

  // A transport bus whose sends and composes stay pending until the test
  // releases them, so a test can close the bus while each is in flight.
  function createHeldBus() {
    const transport = createInMemoryTransport();
    const base = wrapHubTransportAsMailBus(transport);
    let releaseSend: () => void = () => undefined;
    let releaseCompose: () => void = () => undefined;
    const sendHeld = new Promise<void>((resolve) => {
      releaseSend = resolve;
    });
    const composeHeld = new Promise<void>((resolve) => {
      releaseCompose = resolve;
    });
    const bus = {
      ...base,
      async sendOutbound() {
        await sendHeld;
        return { messageId: "<sent@example.com>", status: "queued" as const };
      },
      async composeSigned() {
        await composeHeld;
        return { messageId: "<c@example.com>", rawBytes: new Uint8Array() };
      },
    };
    return { bus, releaseSend, releaseCompose };
  }

  test("refuses sends and composes after close", async () => {
    const { bus } = createHeldBus();
    const { mailBus, closeOutbound } = createClosableMailBus(bus, ADDRESS);

    await closeOutbound();

    await expect(mailBus.sendOutbound(ADDRESS, MESSAGE)).rejects.toThrow(
      `${ADDRESS} is being undeployed; refusing to send mail as it`,
    );
    await expect(mailBus.composeSigned(ADDRESS, MESSAGE)).rejects.toThrow(
      `${ADDRESS} is being undeployed; refusing to sign mail as it`,
    );
  });

  test("close waits for a send in flight and not for a compose", async () => {
    const { bus, releaseSend, releaseCompose } = createHeldBus();
    const { mailBus, closeOutbound } = createClosableMailBus(bus, ADDRESS);

    const send = mailBus.sendOutbound(ADDRESS, MESSAGE);
    const compose = mailBus.composeSigned(ADDRESS, MESSAGE);
    let closed = false;
    const close = closeOutbound().then(() => {
      closed = true;
    });

    // The held compose does not keep the close open; the held send does.
    releaseCompose();
    await compose;
    expect(closed).toBe(false);

    releaseSend();
    await send;
    await close;
    expect(closed).toBe(true);
  });
});

describe("validateWorkflowProjection", () => {
  test("rejects an empty stepOrder", () => {
    expect(() =>
      validateWorkflowProjection({
        definition: { id: "w-1", stepOrder: [], steps: {} },
        sources: {},
      }),
    ).toThrow(/stepOrder must be a non-empty array/);
  });

  test("rejects a stepId that violates STEP_ID_PATTERN", () => {
    expect(() =>
      validateWorkflowProjection({
        definition: {
          id: "w-1",
          stepOrder: ["bad.step"],
          steps: { "bad.step": {} },
        },
        sources: { "bad.step": {} },
      }),
    ).toThrow(/must match \^/);
  });

  test("rejects a missing sources entry for a stepOrder id", () => {
    expect(() =>
      validateWorkflowProjection({
        definition: {
          id: "w-1",
          stepOrder: ["step-1"],
          steps: { "step-1": {} },
        },
        sources: {},
      }),
    ).toThrow(/sources is missing entry/);
  });

  test("rejects an empty sources chain for a stepOrder id", () => {
    expect(() =>
      validateWorkflowProjection({
        definition: {
          id: "w-1",
          stepOrder: ["step-1"],
          steps: { "step-1": {} },
        },
        sources: { "step-1": [] },
      }),
    ).toThrow(/must be a non-empty array/);
  });

  test("rejects a non-array sources entry for a stepOrder id", () => {
    expect(() =>
      validateWorkflowProjection({
        definition: {
          id: "w-1",
          stepOrder: ["step-1"],
          steps: { "step-1": {} },
        },
        sources: { "step-1": {} },
      }),
    ).toThrow(/must be a non-empty array/);
  });

  test("accepts a well-formed projection", () => {
    expect(() =>
      validateWorkflowProjection({
        definition: {
          id: "w-1",
          stepOrder: ["step-1", "step-2"],
          steps: { "step-1": {}, "step-2": {} },
        },
        sources: { "step-1": [{}], "step-2": [{}] },
      }),
    ).not.toThrow();
  });
});

describe("createSidecarDeployRouter multi-step branch", () => {
  async function buildMultistepFixture(opts: {
    spawner: SubprocessSpawner;
    storageRuntime?: StorageRuntime;
    publishWorkflowInferenceEvent?: (
      address: string,
      generation: number,
      event: EventPayload,
      sessionId: string | undefined,
    ) => void;
    multistepSubstrateEnv?: Record<string, string>;
    multistepMailRouter?: MultistepMailRouter;
    multistepGrantsRouter?: MultistepGrantsRouter;
    registerDeployment?: (args: {
      runId: string;
      agentAddress: string;
      generation: number;
    }) => void;
    /**
     * Injectable deployment-address unregister hook. Defaults to a no-op.
     * The self-termination retention test wires this to a real
     * `deploymentAddressRegistry` so it can assert the reclaim does NOT
     * remove the mapping (the buggy reclaim called this hook, which would
     * strand the supervisor's terminal `RunFailed` commit).
     */
    unregisterDeployment?: (args: {
      runId: string;
      agentAddress: string;
    }) => void;
    reportDeploymentRefTips?: Parameters<
      typeof createSidecarDeployRouter
    >[0]["reportDeploymentRefTips"];
    publishDeploymentStopped?: Parameters<
      typeof createSidecarDeployRouter
    >[0]["publishDeploymentStopped"];
    publishWorkflowSuspensionRelease?: Parameters<
      typeof createSidecarDeployRouter
    >[0]["publishWorkflowSuspensionRelease"];
    publishDeploymentWoken?: Parameters<
      typeof createSidecarDeployRouter
    >[0]["publishDeploymentWoken"];
    assertSourceBuildable?: Parameters<
      typeof createSidecarDeployRouter
    >[0]["assertSourceBuildable"];
    /**
     * Reuse an existing transport instead of a fresh one. The restore
     * tests deploy through one fixture, then build a SECOND fixture over
     * the same on-disk data dir with a FRESH transport to model a sidecar
     * process restart (the in-memory transport is process-local, so a
     * restart starts with an empty registration table).
     */
    transport?: ReturnType<typeof createInMemoryTransport>;
    /**
     * Spawn ready-handshake timeout (ms) threaded to every supervisor the
     * router constructs. The ready-timeout test uses a small value with a
     * spawner that never drives `ready`, asserting the deploy rejects with
     * the threaded value echoed in the message.
     */
    readyTimeoutMs?: number;
    dispatchDiagnostics?: DispatchDiagnostics;
    /**
     * Fixed keypair the keyStore's `loadOrGenerateKey` returns for the head.
     * The B-key test pins the single-step deploy ack to this agent key; when
     * omitted a fresh keypair is minted per call as before.
     */
    headKeyPair?: Awaited<ReturnType<typeof generateKeyPair>>;
    /**
     * Injectable deployment-record credentials updater. The credentials-seal
     * tests count or fail the seal; omitted, the router uses the real writer.
     */
    updateWorkflowRunRecordCredentials?: typeof updateWorkflowRunRecordCredentials;
    multistepCredentialsRouter?: MultistepCredentialsRouter;
    maxActiveDeployments?: number;
    maxRetainedDeployments?: number;
    removeRunRepository?: (runId: string) => Promise<void>;
    /** The host's child-state remover; "none" leaves it to the runtime. */
    removeChildState?: ((dir: string) => Promise<void>) | "none";
    deleteAgentDir?: (agentAddress: string) => Promise<void>;
    /**
     * The closure apply of the fixture's Node closure store. A source-ref
     * deploy/restore test passes a stub so the path runs without a live
     * registry; omitted, the default stub below stands in.
     */
    applyFrozenWorkflowClosure?: TestClosureApply;
    /** How the repo store's tree writes end; omitted, they succeed. */
    treeWriteFault?: TreeWriteFault;
    /** Runs before the repo store writes a tree, such as a step's grants. */
    /** The tip of every deployment's run history, for a standby restore. */
    historyTip?: string | null;
  }) {
    const transport = opts.transport ?? createInMemoryTransport();
    const keyPair = await generateKeyPair();
    const tempBase = await createTempBaseDir("sidecar-multistep-");
    const treeWrites: string[] = [];
    const repoStore = createSpawnTestRepoStore(
      tempBase,
      treeWrites,
      opts.historyTip,
      opts.storageRuntime ?? createNodeStorageRuntime(),
      opts.treeWriteFault,
    );
    // The deploy router's source-ref branch materializes the pinned closure
    // under `${SIDECAR_DATA_DIR}/workflow-definition-closures/<id>/` before
    // invoking the spawner. The test fixture defaults the data dir to a
    // per-test mkdtemp so the wiring tests do not have to touch a real /tmp
    // path; callers can override `SIDECAR_DATA_DIR` (and any other key) by
    // passing `multistepSubstrateEnv`.
    const defaultSubstrateEnv: Record<string, string> = {
      SIDECAR_DATA_DIR: await createTempBaseDir("sidecar-multistep-data-"),
    };
    const mergedSubstrateEnv: Record<string, string> = {
      ...defaultSubstrateEnv,
      ...(opts.multistepSubstrateEnv ?? {}),
    };
    const closureDataDir = mergedSubstrateEnv["SIDECAR_DATA_DIR"];
    if (closureDataDir === undefined) {
      throw new Error("the multistep fixture needs SIDECAR_DATA_DIR");
    }
    // The source-ref deploy/restore path materializes the pin's closure
    // through this injected dependency for the child to evaluate. The default
    // stub stands in for the layout: the fake children report the projection
    // the frame's hash names, so nothing reads the package dir.
    const defaultApplyFrozenWorkflowClosure: TestClosureApply = (applyArgs) => {
      const deploymentId = path.basename(applyArgs.instanceDir);
      return Promise.resolve({
        packageDir: path.join(tempBase, "closure-package", deploymentId),
      });
    };
    const { removeChildState: removeOnDisk, ...hostBindings } =
      deployHostBindings();
    const router = createSidecarDeployRouter({
      ...DEFAULT_SIDECAR_CAPACITY,
      ...hostBindings,
      ...(opts.removeChildState === "none"
        ? {}
        : { removeChildState: opts.removeChildState ?? removeOnDisk }),
      sessions: {
        deleteAgentDir: opts.deleteAgentDir ?? (async () => undefined),
      },
      keyStore: {
        loadOrGenerateKey: async () => ({
          keyPair: opts.headKeyPair ?? (await generateKeyPair()),
          isNew: false,
        }),
      },
      transport,
      repoStore,
      signingKeySeed: keyPair.privateKey,
      credentialCipher: createNoopCredentialCipher(),
      createAgentCrypto: createEd25519Crypto,
      assertSourceBuildable: opts.assertSourceBuildable ?? (() => undefined),
      registerDeployment: opts.registerDeployment ?? (() => undefined),
      removeRunRepository:
        opts.removeRunRepository ??
        removeRunDirectory(mergedSubstrateEnv["SIDECAR_DATA_DIR"] ?? tempBase),
      unregisterDeployment:
        opts.unregisterDeployment ??
        (() => {
          /* no-op */
        }),
      reportDeploymentRefTips:
        opts.reportDeploymentRefTips ?? (async () => ({})),
      ...(opts.publishDeploymentWoken !== undefined
        ? { publishDeploymentWoken: opts.publishDeploymentWoken }
        : {}),
      ...(opts.publishDeploymentStopped !== undefined
        ? { publishDeploymentStopped: opts.publishDeploymentStopped }
        : {}),
      ...(opts.publishWorkflowSuspensionRelease !== undefined
        ? {
            publishWorkflowSuspensionRelease:
              opts.publishWorkflowSuspensionRelease,
          }
        : {}),
      multistepSubprocessSpawner: opts.spawner,
      ...(opts.maxActiveDeployments !== undefined
        ? { maxActiveDeployments: opts.maxActiveDeployments }
        : {}),
      ...(opts.maxRetainedDeployments !== undefined
        ? { maxRetainedDeployments: opts.maxRetainedDeployments }
        : {}),
      multistepSubstrateEnv: mergedSubstrateEnv,
      ...(opts.publishWorkflowInferenceEvent !== undefined
        ? {
            publishWorkflowInferenceEvent: opts.publishWorkflowInferenceEvent,
          }
        : {}),
      ...(opts.multistepMailRouter !== undefined
        ? { multistepMailRouter: opts.multistepMailRouter }
        : {}),
      ...(opts.multistepGrantsRouter !== undefined
        ? { multistepGrantsRouter: opts.multistepGrantsRouter }
        : {}),
      ...(opts.readyTimeoutMs !== undefined
        ? { readyTimeoutMs: opts.readyTimeoutMs }
        : {}),
      ...(opts.dispatchDiagnostics !== undefined
        ? { dispatchDiagnostics: opts.dispatchDiagnostics }
        : {}),
      ...(opts.updateWorkflowRunRecordCredentials !== undefined
        ? {
            updateWorkflowRunRecordCredentials:
              opts.updateWorkflowRunRecordCredentials,
          }
        : {}),
      ...(opts.multistepCredentialsRouter !== undefined
        ? { multistepCredentialsRouter: opts.multistepCredentialsRouter }
        : {}),
      closureStore: createTestClosureStore(
        closureDataDir,
        opts.applyFrozenWorkflowClosure ?? defaultApplyFrozenWorkflowClosure,
      ),
    });
    return {
      router,
      tempBase,
      treeWrites,
      keyPair,
      substrateEnv: mergedSubstrateEnv,
      transport,
    };
  }

  test("validates the projection, constructs SpawnOpts from the frame, drives spawn, and acks the deployment address's public key", async () => {
    const supervisorIpcKeyPair = await generateKeyPair();
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 7321,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const multiDataDir = await createTempBaseDir("sidecar-multi-data-");
    // The deployment address's own key -- what `loadOrGenerateKey` mints.
    // Pin it so the ack assertion below is deterministic.
    const deploymentKeyPair = await generateKeyPair();
    const { router } = await buildMultistepFixture({
      spawner,
      headKeyPair: deploymentKeyPair,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: multiDataDir,
      },
    });

    // Hijack the supervisor's ipc keypair factory by routing through
    // the test-construction surface: the router constructs the
    // supervisor via createSidecarWorkflowSupervisor which does not
    // expose ipcKeyPairFactory. The supervisor's default keypair is
    // generated with generateKeyPair; the test signs the child's frames
    // with whatever channelId the spawn-time env carries plus the
    // child's keypair, and the supervisor accepts a bootstrap
    // signature from any childPublicKey carried in the `definition`
    // payload.

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-router-test",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    // The sidecar sources DEFINITION_HASH from the frame's hub-approved hash
    // verbatim (never a recompute), so assert the child receives the hash the
    // frame stamped.
    const frame = makeMultistepFrame({ definition, sources });
    const approvedWireHash = frame.workflow?.approvedWireHash;

    const deployPromise = router.deploy(frame);

    // Wait until the spawner has been invoked.
    observedEnv = await spawnObserver.first();

    const env = observedEnv;
    expect(env).toMatchObject({
      SIDECAR_DATA_DIR: multiDataDir,
      DEPLOYMENT_ID: "multi-example-com",
      MAILBOX_ADDRESS: "multi@example.com",
    });
    expect(env.DEFINITION_HASH).toBe(approvedWireHash);
    expect(env[STEP_INFERENCE_SOURCES_ENV_KEY]).toBe(JSON.stringify(sources));
    expect(env.IPC_CHANNEL_ID).toMatch(/^[0-9a-f]{32}$/);

    // Drive the `ready` handshake.
    const channelId = env.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, env, {
      childPid: 7321,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });

    const result = await deployPromise;
    // Every deployment -- single- or multi-step -- acks the deployment
    // address's own public key, so the hub can verify ownership on
    // reconnect. A multi-step deployment previously acked the supervisor
    // principal key, which the hub discarded. The hex is a 64-character
    // lowercase string.
    expect(result.publicKey).toMatch(/^[0-9a-f]{64}$/);
    expect(result.publicKey).toBe(hexEncode(deploymentKeyPair.publicKey));
    void supervisorIpcKeyPair;
  });

  test("sources the child's DEFINITION_HASH from the frame's hub-approved wire hash, not a sidecar recompute", async () => {
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      return {
        pid: 9001,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    const multiDataDir = await createTempBaseDir("sidecar-approved-hash-");
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: multiDataDir },
    });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-approved-hash",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    // A sentinel that is deliberately NOT the wire hash of `definition`, so an
    // assertion that the child received it proves the value came from the
    // frame (the hub authority) and was not recomputed at the sidecar.
    const HUB_APPROVED_HASH = "hub-approved-sentinel-hash";
    const recomputed = await computeWireDefinitionHash(definition);
    expect(HUB_APPROVED_HASH).not.toBe(recomputed);

    const frame = makeMultistepFrame({
      definition,
      sources,
      approvedWireHash: HUB_APPROVED_HASH,
    });
    const deployPromise = router.deploy(frame);

    observedEnv = await spawnObserver.first();
    const env = observedEnv;
    // The child's DEFINITION_HASH is the frame's hub-approved hash, verbatim.
    expect(env.DEFINITION_HASH).toBe(HUB_APPROVED_HASH);

    // Drive the child to exit so the deploy's spawn pumps unwind, then let the
    // deploy settle (it rejects once the child dies mid-handshake, which is
    // fine -- the env assertion above is the subject under test).
    const channelId = env.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    childToSupervisor.close();
    eventChildToSupervisor.close();
    resolveExit?.(0);
    await deployPromise.catch(() => undefined);
  });

  test("a second same-address deploy is rejected mid-spawn and never deletes the live run record", async () => {
    // Pins the synchronous hold on the address. The first deploy runs its
    // durable writes once its child reports its definition, and then
    // suspends inside supervisor.spawn awaiting the child's `ready`
    // handshake -- the window in which its incarnation is held as deploying
    // but has no supervisor yet. A second same-address
    // frame arriving in that window must be rejected at the hold (its own
    // message, distinct from the spawn-core backstop) before it touches
    // durable state, so it cannot delete the first deploy's live record via
    // the soft-fail catch.
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let spawnCount = 0;
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      spawnCount += 1;
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 4242,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const multiDataDir = await createTempBaseDir("sidecar-concurrent-deploy-");
    const registered: string[] = [];
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: multiDataDir },
      registerDeployment: ({ agentAddress }) => {
        registered.push(agentAddress);
      },
    });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-concurrent",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({
      definition,
      sources,
      agentAddress: "run_concurrent@example.com",
    });
    const anchorRunId = workflowRunRepoIdForAddress(frame.agentAddress).id;
    const recordFile = path.join(
      multiDataDir,
      "workflow-runs",
      anchorRunId,
      "deployment.json",
    );

    const firstDeploy = router.deploy(frame);
    // Wait until the first deploy has spawned and its child has reported its
    // definition. The supervisor sends `authority.set` once the deploy has
    // written the grants and the record, so the record is then on disk and
    // the deploy is suspended in the ready handshake with the reservation
    // held.
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 4242,
      childPublicKey: Buffer.from(childIpcKeyPair.publicKey).toString("hex"),
    });
    await waitForUpstreamPayload(supervisorToChild, "authority.set");
    const recordBefore = await fs.readFile(recordFile, "utf8");
    expect(recordBefore.length).toBeGreaterThan(0);

    if (router.control === undefined)
      throw new Error("router.control is undefined");
    await expect(
      router.control({
        type: "workflow.control",
        requestId: "stop-during-deploy",
        agentAddress: frame.agentAddress,
        generation: frame.generation,
        runId: "run_concurrent",
        action: "stop",
        reason: "Lifetime expired",
      }),
    ).rejects.toThrow(WORKFLOW_CONTROL_INITIALIZING_ERROR);

    // The loser is rejected at the hold, not the spawn-core backstop -- the
    // hold's message is the one asserted here.
    await expect(router.deploy(frame)).rejects.toThrow(
      /generation 1 is deploying here/,
    );
    // It never reached the spawner and never deleted the live record.
    expect(spawnCount).toBe(1);
    const recordAfter = await fs.readFile(recordFile, "utf8");
    expect(recordAfter).toBe(recordBefore);

    // Drive the first deploy's ready handshake so it completes, then confirm
    // the winner is the live, registered deployment.
    await childSender.send({ type: "ready" });

    const result = await firstDeploy;
    expect(result.publicKey).toMatch(/^[0-9a-f]{64}$/);
    expect(registered).toEqual([frame.agentAddress]);
    expect(heldAddresses(router)).toEqual([frame.agentAddress]);
  });

  test("a stop reports the deployment's ref tips and a cancellation reports none", async () => {
    const agentAddress = "run_stoptips@example.com";
    const reported: string[] = [];
    const { router } = await buildMultistepFixture({
      spawner: () => {
        throw new Error("control must not spawn");
      },
      reportDeploymentRefTips: async ({ agentAddress: address }) => {
        reported.push(address);
        return { "refs/heads/main": "main-tip", "refs/heads/events": null };
      },
    });
    if (router.control === undefined)
      throw new Error("router.control is undefined");
    const command = {
      type: "workflow.control",
      requestId: "stop-tips",
      agentAddress,
      generation: 1,
      runId: "run_stoptips",
      action: "stop",
      reason: "Lifetime expired",
    } as const;

    expect(await router.control(command)).toEqual({
      refTips: { "refs/heads/main": "main-tip", "refs/heads/events": null },
    });
    expect(
      await router.control({
        ...command,
        requestId: "cancel-tips",
        action: "cancel",
      }),
    ).toEqual({});
    expect(reported).toEqual([agentAddress]);
  });

  test("refuses to put a deployment in standby or wake it with no workflow child here", async () => {
    const { router } = await buildMultistepFixture({
      spawner: () => {
        throw new Error("control must not spawn");
      },
    });
    if (router.control === undefined)
      throw new Error("router.control is undefined");
    const command = {
      type: "workflow.control",
      requestId: "standby-missing",
      agentAddress: "run_standbymissing@example.com",
      generation: 1,
      runId: "run_standbymissing",
      action: "standby",
      reason: "Put the deployment's workflow child in standby",
    } as const;

    await expect(router.control(command)).rejects.toThrow(
      "The deployment has no workflow child to put in standby",
    );
    await expect(
      router.control({ ...command, requestId: "wake", action: "wake" }),
    ).rejects.toThrow("The deployment has no workflow child to wake");
  });

  test("registers a multistepMailRouter handler against the deployment address once spawn succeeds", async () => {
    // Drives the spawn handshake the same way the first multi-step
    // test does, but injects a `multistepMailRouter` and asserts the
    // deploy router registered a handler against the deployment's
    // mail address by the time `deploy(frame)` resolves. The handler
    // is what the sidecar hub-link's `mail.inbound` path dispatches
    // through; without this registration, an inbound mail aimed at
    // the deployment address falls into the legacy session path,
    // which has no transport entry and no `sessions` row for the
    // deployment address.
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 9123,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const mailRouter = createMultistepMailRouter();
    const { router } = await buildMultistepFixture({
      spawner,
      multistepMailRouter: mailRouter,
    });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-mail-router-test",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });

    const deployPromise = router.deploy(frame);

    observedEnv = await spawnObserver.first();

    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 9123,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });

    await deployPromise;

    // The handler must be installed against the deployment's mail
    // address (`frame.agentAddress`), and tryRoute must claim it.
    const claimed = mailRouter.tryRoute(
      frame.agentAddress,
      inboundDelivery(new Uint8Array([1, 2, 3])),
    );
    expect(claimed).not.toBeNull();
    // Settle the durable promise so its resolution/rejection is not left as an
    // unhandled rejection; this assertion only checks the address is claimed,
    // not the enqueue outcome for this synthetic payload.
    await claimed?.catch(() => undefined);
  });

  test("a run.grants frame writes the run's grants to runs/<runId>/grants.json in the workflow-run repo", async () => {
    // Drives the same spawn handshake as the mail-router test, then routes
    // a `run.grants` frame through the injected `multistepGrantsRouter` and
    // asserts the handler the deploy router installed wrote the run's
    // grants to `runs/<runId>/grants.json` inside the deployment's
    // `workflow-run` repo -- sibling to the run's `runs/<runId>/events/`
    // subtree. Nothing reads the grants back yet; the assertion is on the
    // on-disk write (right repo, right path, right content).
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 9124,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const grantsRouter = createMultistepGrantsRouter();
    const { router, tempBase } = await buildMultistepFixture({
      spawner,
      multistepGrantsRouter: grantsRouter,
    });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-grants-router-test",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });

    const deployPromise = router.deploy(frame);

    observedEnv = await spawnObserver.first();

    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 9124,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });

    await deployPromise;

    const runId = "run-abc";
    const stepGrants = [
      {
        id: "grant-1",
        resource: "tool:send-mail",
        action: "invoke",
        effect: "allow",
        origin: "creator",
        conditions: null,
        expiresAt: null,
        roleId: null,
        principalId: "prn_deployment",
      },
    ];
    const routed = await grantsRouter.tryRoute(
      {
        type: "run.grants",
        agentAddress: frame.agentAddress,
        runId,
        stepGrants,
      },
      true,
    );
    expect(routed).toBe(true);

    // The write lands in the deployment's workflow-run repo at
    // `runs/<runId>/grants.json`, the run-owned sibling of `events/`.
    const anchorRunId = workflowRunRepoIdForAddress(frame.agentAddress).id;
    const grantsFile = path.join(
      tempBase,
      "workflow-run",
      anchorRunId,
      "runs",
      runId,
      "grants.json",
    );
    const onDisk: unknown = JSON.parse(await fs.readFile(grantsFile, "utf8"));
    expect(onDisk).toEqual({ grants: stepGrants });
  });

  // Deploy a multi-step deployment through the full spawn/ready handshake so
  // the deploy router installs its grants handler, then hand back the pieces a
  // grants test needs to route a `run.grants` frame and inspect the write.
  async function deployMultistepForGrants(
    definitionId: string,
    treeWriteFault?: TreeWriteFault,
  ): Promise<{
    grantsRouter: MultistepGrantsRouter;
    agentAddress: string;
    anchorRunId: string;
    tempBase: string;
    treeWrites: string[];
    /** The `grants-updated` frames the supervisor sent the child so far. */
    grantsPushes: () => number;
  }> {
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      return {
        pid: 9124,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
    };

    const grantsRouter = createMultistepGrantsRouter();
    const { router, tempBase, treeWrites } = await buildMultistepFixture({
      spawner,
      multistepGrantsRouter: grantsRouter,
      ...(treeWriteFault !== undefined ? { treeWriteFault } : {}),
    });

    const definition = {
      id: definitionId,
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({
      definition,
      sources: defaultMultistepSources(),
    });
    const deployPromise = router.deploy(frame);

    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 9124,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });
    await deployPromise;

    return {
      grantsRouter,
      agentAddress: frame.agentAddress,
      anchorRunId: workflowRunRepoIdForAddress(frame.agentAddress).id,
      tempBase,
      treeWrites,
      grantsPushes: () =>
        supervisorToChild.flushed().filter((line) => {
          const signed = SignedEnvelope(JSON.parse(line));
          if (signed instanceof type.errors) return false;
          const payload = ControlPayload(signed.envelope.payload);
          return (
            !(payload instanceof type.errors) &&
            payload.type === "grants-updated"
          );
        }).length,
    };
  }

  test("a run.grants frame carrying the grants the run already has writes nothing", async () => {
    const { grantsRouter, agentAddress, treeWrites } =
      await deployMultistepForGrants("wf-grants-unchanged");

    const runId = "run-unchanged";
    const frame: Parameters<MultistepGrantsRouter["tryRoute"]>[0] = {
      type: "run.grants",
      agentAddress,
      runId,
      stepGrants: [
        {
          id: "grant-1",
          resource: "tool:send-mail",
          action: "invoke",
          effect: "allow",
          origin: "creator",
          conditions: null,
          expiresAt: null,
          roleId: null,
          principalId: "prn_deployment",
        },
      ],
    };
    const grantsWrites = () =>
      treeWrites.filter((file) => file === `runs/${runId}/grants.json`);

    await grantsRouter.tryRoute(frame, true);
    await grantsRouter.tryRoute(frame, true);
    expect(grantsWrites()).toHaveLength(1);

    await grantsRouter.tryRoute({ ...frame, stepGrants: [] }, true);
    expect(grantsWrites()).toHaveLength(2);
  });

  test("fails the run's grants when a sender key they carry did not land", async () => {
    // The link reports a sender key it could not cache. The run must not
    // start under a grant whose sender its recipient cannot verify, so the
    // handler throws and grants.json never lands.
    const { grantsRouter, agentAddress, anchorRunId, tempBase } =
      await deployMultistepForGrants("wf-sender-key-fault");

    const runId = "run-cache-fault";
    await expect(
      grantsRouter.tryRoute(
        { type: "run.grants", agentAddress, runId, stepGrants: [] },
        false,
      ),
    ).rejects.toThrow(/did not land in the sender-key cache/);

    const grantsFilePath = path.join(
      tempBase,
      "workflow-run",
      anchorRunId,
      "runs",
      runId,
      "grants.json",
    );
    const grantsLanded = await fs
      .stat(grantsFilePath)
      .then(() => true)
      .catch(() => false);
    expect(grantsLanded).toBe(false);
  });

  test("a run.grants frame that lands lifts the failure an earlier one recorded for the run", async () => {
    const { grantsRouter, agentAddress, grantsPushes } =
      await deployMultistepForGrants("wf-grants-recover");
    const frame: Parameters<MultistepGrantsRouter["tryRoute"]>[0] = {
      type: "run.grants",
      agentAddress,
      runId: "run-recovers",
      stepGrants: [],
    };

    await expect(grantsRouter.tryRoute(frame, false)).rejects.toThrow(
      /did not land in the sender-key cache/,
    );
    expect(grantsPushes()).toBe(0);

    // The barrier refuses a run whose grants write is recorded as failed, so
    // the refresh reaching the child shows the record is gone.
    await grantsRouter.tryRoute(frame, true);
    expect(grantsPushes()).toBe(1);
  });

  test("the run.grants frame after a failed write writes again, though the committed tree already holds its grants", async () => {
    const fault = { armed: false, writes: 0 };
    const { grantsRouter, agentAddress, grantsPushes } =
      await deployMultistepForGrants("wf-grants-rewrite", {
        afterWrite: () => {
          fault.writes += 1;
          if (fault.armed) throw new Error("ref write failed");
        },
        holds: async () => false,
      });
    const frame: Parameters<MultistepGrantsRouter["tryRoute"]>[0] = {
      type: "run.grants",
      agentAddress,
      runId: "run-rewrite",
      stepGrants: [],
    };
    const before = fault.writes;
    fault.armed = true;
    await expect(grantsRouter.tryRoute(frame, true)).rejects.toThrow(
      "ref write failed",
    );
    fault.armed = false;

    // The failed write left its file where the barrier reads grants, so the
    // next frame may not take the committed tree's word that nothing changed.
    await grantsRouter.tryRoute(frame, true);

    expect(fault.writes - before).toBe(2);
    expect(grantsPushes()).toBe(1);
  });

  test("rewrites grants when the committed tree matches but the working-tree file is stale", async () => {
    const runId = "run-stale-worktree";
    const relPath = `runs/${runId}/grants.json`;
    const expected = JSON.stringify({ grants: [] }, null, 2);
    const committedTempBase = await createTempBaseDir(
      "sidecar-grants-committed-",
    );
    const { grantsRouter, agentAddress, anchorRunId, tempBase, treeWrites } =
      await deployMultistepForGrants("wf-grants-stale-worktree", {
        afterWrite: () => undefined,
        holds: async () => true,
        committedTempBase,
      });

    const committedFile = path.join(
      committedTempBase,
      "workflow-run",
      anchorRunId,
      relPath,
    );
    const workingFile = path.join(
      tempBase,
      "workflow-run",
      anchorRunId,
      relPath,
    );
    await fs.mkdir(path.dirname(committedFile), { recursive: true });
    await fs.writeFile(committedFile, expected);
    await fs.mkdir(path.dirname(workingFile), { recursive: true });
    await fs.writeFile(workingFile, expected);

    // When both committed and working trees match, no write occurs.
    await grantsRouter.tryRoute(
      { type: "run.grants", agentAddress, runId, stepGrants: [] },
      true,
    );
    expect(treeWrites.filter((p) => p === relPath)).toHaveLength(0);

    // Overwriting the working tree forces a rewrite even though committed matches.
    await fs.writeFile(
      workingFile,
      JSON.stringify({ grants: [{ id: "stale" }] }, null, 2),
    );
    await grantsRouter.tryRoute(
      { type: "run.grants", agentAddress, runId, stepGrants: [] },
      true,
    );

    expect(treeWrites.filter((p) => p === relPath)).toHaveLength(1);
    expect(await fs.readFile(workingFile, "utf8")).toBe(expected);
  });

  describe("a grants write whose ref landed but is not durable", () => {
    const frameFor = (
      agentAddress: string,
    ): Parameters<MultistepGrantsRouter["tryRoute"]>[0] => ({
      type: "run.grants",
      agentAddress,
      runId: "run-not-durable",
      stepGrants: [],
    });
    const notDurable = (): never => {
      throw new WriteNotDurableError(
        new RefNotDurableError(
          "refs/heads/main",
          "c0ffee00c0ffee00c0ffee00c0ffee00c0ffee00",
          new Error("flush failed"),
        ),
        { commitSha: "stub-sha", newlyTerminalRuns: [] },
      );
    };

    test("lands when a durable read finds its grants", async () => {
      const { grantsRouter, agentAddress, grantsPushes } =
        await deployMultistepForGrants("wf-grants-not-durable-held", {
          afterWrite: notDurable,
          holds: async () => true,
        });

      await grantsRouter.tryRoute(frameFor(agentAddress), true);

      expect(grantsPushes()).toBe(1);
    });

    test.each([
      ["a durable read does not find them", async () => false],
      [
        "the store cannot say",
        async (): Promise<boolean> => {
          throw new Error("flush failed again");
        },
      ],
    ])("fails the run's grants when %s", async (_case, holds) => {
      const { grantsRouter, agentAddress, grantsPushes } =
        await deployMultistepForGrants("wf-grants-not-durable-lost", {
          afterWrite: notDurable,
          holds,
        });

      await expect(
        grantsRouter.tryRoute(frameFor(agentAddress), true),
      ).rejects.toBeInstanceOf(WriteNotDurableError);
      expect(grantsPushes()).toBe(0);
    });
  });

  test("does not register a multistepMailRouter handler if spawn rejects", async () => {
    const mailRouter = createMultistepMailRouter();
    const crashSpawner: SubprocessSpawner = () => {
      throw new Error("ENOENT: binary missing");
    };
    const { router } = await buildMultistepFixture({
      spawner: crashSpawner,
      multistepMailRouter: mailRouter,
    });

    const frame = makeMultistepFrame({
      agentAddress: "run_crash-noreg@example.com",
      definition: {
        id: "wf-crash-noreg",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: { "step-1": [makeInferenceSource("step-1")] },
    });

    await expect(router.deploy(frame)).rejects.toThrow(
      /ENOENT: binary missing/,
    );

    expect(
      mailRouter.tryRoute(
        frame.agentAddress,
        inboundDelivery(new Uint8Array([1])),
      ),
    ).toBeNull();
  });

  test("a soft-failed deploy (spawn rejects) leaves no restore record", async () => {
    const crashSpawner: SubprocessSpawner = () => {
      throw new Error("ENOENT: binary missing");
    };
    const { router, substrateEnv } = await buildMultistepFixture({
      spawner: crashSpawner,
    });
    const agentAddress = "run_softfail@example.com";
    const frame = makeMultistepFrame({
      agentAddress,
      definition: {
        id: "wf-softfail",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: { "step-1": [makeInferenceSource("step-1")] },
    });

    await expect(router.deploy(frame)).rejects.toThrow(/ENOENT/);

    // The record is written before the spawn, so the soft-failure catch must
    // delete it -- a boot-time restore must not re-spawn a deploy that never
    // completed. (A hard crash mid-spawn, by contrast, deliberately leaves
    // the record for the restore to re-drive.)
    const dataDir = substrateEnv.SIDECAR_DATA_DIR;
    if (dataDir === undefined)
      throw new Error("fixture SIDECAR_DATA_DIR unset");
    const recordFile = path.join(
      dataDir,
      "workflow-runs",
      workflowRunRepoIdForAddress(agentAddress).id,
      "deployment.json",
    );
    expect(
      await fs.access(recordFile).then(
        () => true,
        () => false,
      ),
    ).toBe(false);
  });

  test.each([false, true])(
    "a failed stopped mark still attempts deletion and holds capacity only if deletion fails (%s)",
    async (deletionFails) => {
      // The deploy fails after its child came up and its record was written:
      // the mail route registration that follows the spawn throws.
      const deployError = new Error("ENOSPC: route registration failed");
      const spawner = makeReadyDrivingSpawner(15500);
      const { router, substrateEnv } = await buildMultistepFixture({
        spawner: spawner.spawner,
        multistepMailRouter: {
          ...createMultistepMailRouter(),
          register: () => {
            throw deployError;
          },
        },
      });
      const agentAddress = "run_failed-mark@example.com";
      const frame = makeMultistepFrame({
        agentAddress,
        definition: {
          id: "wf-failed-mark",
          triggers: [{ type: "manual" }],
          stepOrder: ["step-1"],
          steps: { "step-1": { kind: "step" } },
        },
        sources: { "step-1": [makeInferenceSource("step-1")] },
      });
      const dataDir = substrateEnv.SIDECAR_DATA_DIR;
      if (dataDir === undefined)
        throw new Error("fixture data directory unset");
      const recordFile = path.join(
        dataDir,
        "workflow-runs",
        workflowRunRepoIdForAddress(agentAddress).id,
        "deployment.json",
      );
      const open = fs.open;
      const unlink = fs.unlink;
      let recordWrites = 0;
      let markAttempts = 0;
      let deleteAttempts = 0;
      // The first write is the deploy's record; every later one is a mark.
      const openSpy = spyOn(fs, "open").mockImplementation(
        async (target, flags, mode) => {
          if (String(target).startsWith(`${recordFile}.tmp.`)) {
            recordWrites++;
            if (recordWrites > 1) {
              markAttempts++;
              throw new Error("ENOSPC: cannot write stopped mark");
            }
          }
          return open(target, flags, mode);
        },
      );
      const unlinkSpy = spyOn(fs, "unlink").mockImplementation(
        async (target) => {
          if (target === recordFile) {
            deleteAttempts++;
            if (deletionFails) throw new Error("EIO: cannot remove record");
          }
          return unlink(target);
        },
      );
      try {
        const deploying = router.deploy(frame);
        await spawner.driveReadyFor(0);
        await expect(deploying).rejects.toBe(deployError);
        expect(markAttempts).toBe(1);
        expect(deleteAttempts).toBe(1);
        expect(router.incarnations()).toHaveLength(deletionFails ? 1 : 0);
        expect(
          await scanWorkflowRunRecords(
            recordRuntime,
            dataDir,
            createNoopCredentialCipher(),
          ),
        ).toHaveLength(deletionFails ? 1 : 0);
      } finally {
        openSpy.mockRestore();
        unlinkSpy.mockRestore();
      }
    },
  );

  test("rejects a deploy whose step pins an unbuildable provider before spawning", async () => {
    // The source-admission gate runs before any state is claimed or the
    // child is spawned. A step whose pinned source names a provider the
    // sidecar cannot build must reject the whole deploy synchronously --
    // the admission control property -- rather than spawning a child that
    // fails when the step's inference first resolves.
    let spawnCount = 0;
    const trackingSpawner: SubprocessSpawner = () => {
      spawnCount++;
      throw new Error("spawn must not be reached for an inadmissible source");
    };
    const { router } = await buildMultistepFixture({
      spawner: trackingSpawner,
      assertSourceBuildable: (source) => {
        if (source.provider === "ghost-provider") {
          throw new Error(
            `Source provider "${source.provider}" is not registered`,
          );
        }
      },
    });

    const frame = makeMultistepFrame({
      agentAddress: "run_unbuildable@example.com",
      definition: {
        id: "wf-unbuildable",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: {
        "step-1": [
          {
            ...makeInferenceSource("step-1"),
            provider: "ghost-provider",
          },
        ],
      },
    });

    await expect(router.deploy(frame)).rejects.toThrow(
      /ghost-provider.*not registered/,
    );
    expect(spawnCount).toBe(0);
  });

  test("rejects a deploy whose spawned body pins an unbuildable provider before spawning", async () => {
    let spawnCount = 0;
    const trackingSpawner: SubprocessSpawner = () => {
      spawnCount++;
      throw new Error("spawn must not be reached for an inadmissible source");
    };
    const { router } = await buildMultistepFixture({
      spawner: trackingSpawner,
      assertSourceBuildable: (source) => {
        if (source.provider === "ghost-provider") {
          throw new Error(
            `Source provider "${source.provider}" is not registered`,
          );
        }
      },
    });

    const frame = withReferencedBody(
      singleStepFrame("run_unbuildable_body@example.com", "wf-unbuildable"),
      { ...makeInferenceSource("body-step"), provider: "ghost-provider" },
    );

    await expect(router.deploy(frame)).rejects.toThrow(
      /ghost-provider.*not registered/,
    );
    expect(spawnCount).toBe(0);
  });

  test("a spawner that throws synchronously surfaces a structured rejection rather than hanging in starting", async () => {
    // Simulates `Bun.spawn` failing to launch (binary missing,
    // permissions error). The router must surface the rejection
    // through `deploy(frame)` without leaving the supervisor wedged.
    const crashSpawner: SubprocessSpawner = () => {
      throw new Error("ENOENT: binary missing");
    };

    const { router } = await buildMultistepFixture({ spawner: crashSpawner });

    const frame = makeMultistepFrame({
      agentAddress: "run_crash@example.com",
      definition: {
        id: "wf-crash",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: {
        "step-1": [makeInferenceSource("step-1")],
      },
    });

    await expect(router.deploy(frame)).rejects.toThrow(
      /ENOENT: binary missing/,
    );
  });

  test("rejects a deploy whose child could not load its definition, with the child's reason", async () => {
    const spawner = makeReadyDrivingSpawner(9700);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
    });

    const frame = makeMultistepFrame({
      agentAddress: "run_bad@example.com",
      definition: {
        id: "wf-bad",
        triggers: [{ type: "manual" }],
        // stepOrder mentions a step that has no steps[] entry
        stepOrder: ["step-1", "step-missing"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: {
        "step-1": [makeInferenceSource("step-1")],
      },
    });

    // The sidecar process never evaluates the closure. The child does, its
    // projection rejects the dangling stepOrder entry, and it reports why.
    const deploying = router.deploy(frame);
    await spawner.driveDefinitionFor(0, {
      error:
        'live->inert projector: stepOrder names "step-missing" but the steps record has no such entry',
    });
    await expect(deploying).rejects.toThrow(
      /could not load its definition: .*stepOrder names "step-missing"/,
    );
    expect(heldAddresses(router)).toEqual([]);
  });

  test("rejects a deploy whose reported definition the frame's sources do not cover", async () => {
    const spawner = makeReadyDrivingSpawner(9710);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
    });

    const frame = makeMultistepFrame({
      agentAddress: "run_uncovered@example.com",
      definition: {
        id: "wf-uncovered",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1", "step-2"],
        steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
      },
      sources: { "step-1": [makeInferenceSource("step-1")] },
    });

    // The frame carries no definition to cover, so the structural check runs
    // on the definition the child reports.
    const deploying = router.deploy(frame);
    await spawner.driveDefinitionFor(0);
    await expect(deploying).rejects.toThrow(
      /workflow\.sources is missing entry for stepId "step-2"/,
    );
    expect(heldAddresses(router)).toEqual([]);
  });

  test("refuses to deploy a workflow frame carrying no approvedWireHash rather than recomputing it", async () => {
    // The child re-verifies its own recompute against the HUB-approved wire
    // hash. A frame that carries none is a wiring bug, not a legacy case: the
    // sidecar must fail loud rather than substitute its own recompute, which
    // would collapse the re-verify to a self-check. Production always stamps
    // it, so only a malformed frame reaches this guard. The spawn core's guard
    // rejects the missing hash before any child starts.
    let spawnerInvoked = false;
    const spawner: SubprocessSpawner = () => {
      spawnerInvoked = true;
      throw new Error("spawner must not run for a hash-less frame");
    };

    const { router } = await buildMultistepFixture({ spawner });

    const frame = makeMultistepFrame({
      // A single-step deploy parses the frame address as a run address, so use
      // the canonical `run_<id>@<domain>` shape to reach the approved-wire-hash
      // guard rather than tripping address parsing first.
      agentAddress: "run_nohash@example.com",
      definition: {
        id: "wf-no-hash",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: { "step-1": [makeInferenceSource("step-1")] },
      omitApprovedWireHash: true,
    });

    await expect(router.deploy(frame)).rejects.toThrow(
      /carries no approvedWireHash/,
    );
    expect(spawnerInvoked).toBe(false);
  });

  test("does not drop the first upstream control frame the child sends after ready", async () => {
    // The supervisor's `pumpUpstreamControl` consumes the same
    // control-receive iterator `waitForReady` initialised. A buggy
    // `waitForReady` that finalised the iterator on `ready` would
    // silently drop the next upstream frame; a correct handoff
    // surfaces a `recycle.request` as a real supervisor.recycle()
    // call, which the supervisor implements by spawning a new child
    // via the injected subprocessSpawner. Counting spawner
    // invocations is the cleanest observable: 1 means the upstream
    // frame was dropped; >=2 means the pump consumed it.
    //
    // The mock spawner serves a fresh control/event pair per call so
    // the recycle path's own ready handshake completes; the test's
    // child sender signs `ready` once per spawn.
    type SpawnFixture = {
      supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
      childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
      eventChildToSupervisor: ReturnType<typeof createMemoryFrameStream>;
      env: Record<string, string>;
      childIpcKeyPair: { privateKey: Uint8Array; publicKey: Uint8Array };
    };
    const spawnsChanges = createChangeNotifier();
    const spawns: SpawnFixture[] = [];
    const spawner: SubprocessSpawner = ({ env }) => {
      const {
        supervisorToChild,
        childToSupervisor,
        eventChildToSupervisor,
        exited,
        resolveExit,
      } = createChildStreams();
      const handle: SubprocessHandle = {
        pid: 4400 + spawns.length,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      // Capture the per-spawn streams synchronously so the test can
      // drive the child side once the supervisor has wired the
      // receiver.
      const fixture: SpawnFixture = {
        supervisorToChild,
        childToSupervisor,
        eventChildToSupervisor,
        env,
        // Mint a fresh child keypair per spawn; the supervisor's
        // receiveControlChannel opens in bootstrap mode and pins on
        // the per-spawn ready frame's `childPublicKey`.
        childIpcKeyPair: {
          publicKey: new Uint8Array(),
          privateKey: new Uint8Array(),
        },
      };
      spawns.push(fixture);
      spawnsChanges.notify();
      return handle;
    };

    const { router } = await buildMultistepFixture({ spawner });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-handoff",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });

    // Helper to drive the child side of one spawn fixture's ready
    // handshake, optionally chaining an upstream `recycle.request`.
    async function driveReady(
      fixture: SpawnFixture,
      opts: { sendRecycleRequest: boolean },
    ): Promise<void> {
      const channelId = fixture.env.IPC_CHANNEL_ID;
      if (channelId === undefined) {
        throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
      }
      const childIpcKeyPair = await generateKeyPair();
      fixture.childIpcKeyPair = childIpcKeyPair;
      const childSender = createControlChannelSender({
        privateKeySeed: childIpcKeyPair.privateKey,
        channelId,
        writer: {
          write(line: string) {
            fixture.childToSupervisor.inject(line);
            return Promise.resolve();
          },
        },
      });
      await sendDefinitionFor(childSender, fixture.env, {
        childPid: 4400 + spawns.length,
        childPublicKey: hexEncode(childIpcKeyPair.publicKey),
      });
      await childSender.send({ type: "ready" });
      if (opts.sendRecycleRequest) {
        await childSender.send({
          type: "recycle.request",
          data: { reason: "iterator-handoff-test" },
        });
      }
    }

    const deployPromise = router.deploy(frame);

    // Wait for the first spawn to land.
    await spawnsChanges.until(() => spawns.length > 0);
    const first = spawns[0];
    if (first === undefined) throw new Error("unreachable");
    // Drive ready + immediate recycle.request on the first spawn.
    await driveReady(first, { sendRecycleRequest: true });

    // The initial deploy's spawn() resolves once `ready` lands. The
    // supervisor's pump consumes the recycle.request and kicks off a
    // recycle, which calls the spawner a second time.
    await deployPromise;

    // Wait for the recycle's respawn.
    await spawnsChanges.until(() => spawns.length >= 2);
    const second = spawns[1];
    if (second === undefined) throw new Error("unreachable");
    // Drive ready on the second (recycle's) spawn so the recycle path
    // unwinds cleanly. We do not assert on this spawn's effects; the
    // assertion below covers the iterator-handoff invariant.
    await driveReady(second, { sendRecycleRequest: false });

    expect(spawns.length).toBeGreaterThanOrEqual(2);
  });

  test("multistepSubstrateEnv reaches the spawn-time env", async () => {
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 7600,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };
    const bootEdgeDataDir = await createTempBaseDir("sidecar-boot-edge-data-");
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: bootEdgeDataDir,
      },
    });
    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-boot-edge",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });
    const deployPromise = router.deploy(frame);
    observedEnv = await spawnObserver.first();
    expect(observedEnv.SIDECAR_DATA_DIR).toBe(bootEdgeDataDir);
    // Round out the spawn so the test exits cleanly.
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID missing from spawn env");
    }
    const childIpcKeyPair = await generateKeyPair();
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 7600,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });
    await deployPromise;
  });

  test("a registerDeployment failure before spawn unwinds the slug and leaves the address claimable", async () => {
    // The multi-step partial-state unwind for the address-registry step.
    // `registerDeployment` runs BEFORE `supervisor.spawn` -- the replay the
    // spawn kicks off writes through the pack-pushing facade, which must
    // resolve the deployment-address mapping, so the mapping has to exist
    // before the spawn. A `registerDeployment` failure therefore throws
    // before any child is spawned; the unwind must release the slug (and
    // reverse nothing else, since nothing after it ran). The observable
    // evidence is that (a) NO child was spawned for the failed deploy and
    // (b) a subsequent deploy on the SAME address succeeds, which is only
    // possible if the slug was released.
    const childIpcKeyPair = await generateKeyPair();
    const spawnedHandlesChanges = createChangeNotifier();
    const spawnedHandles: {
      pid: number;
      killed: boolean;
      supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
      childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
      eventChildToSupervisor: ReturnType<typeof createMemoryFrameStream>;
    }[] = [];
    const observedEnvs: Record<string, string>[] = [];
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnvs.push(env);
      const {
        supervisorToChild,
        childToSupervisor,
        eventChildToSupervisor,
        exited,
        resolveExit,
      } = createChildStreams();
      const record = {
        pid: 9000 + spawnedHandles.length,
        killed: false,
        supervisorToChild,
        childToSupervisor,
        eventChildToSupervisor,
      };
      spawnedHandles.push(record);
      spawnedHandlesChanges.notify();
      const handle: SubprocessHandle = {
        pid: record.pid,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          record.killed = true;
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    let registerCallCount = 0;
    const multiDataDir = await createTempBaseDir("sidecar-multi-unwind-");
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: multiDataDir },
      registerDeployment: () => {
        registerCallCount += 1;
        if (registerCallCount === 1) {
          throw new Error("registerDeployment failure (synthetic)");
        }
      },
    });

    async function driveReadyFor(
      handleIndex: number,
      childPid: number,
    ): Promise<void> {
      await spawnedHandlesChanges.until(
        () => spawnedHandles.length > handleIndex,
      );
      const env = observedEnvs[handleIndex];
      const channelId = env?.IPC_CHANNEL_ID;
      if (channelId === undefined) {
        throw new Error("IPC_CHANNEL_ID missing in observed env");
      }
      const record = spawnedHandles[handleIndex];
      if (record === undefined) {
        throw new Error(`spawnedHandles[${String(handleIndex)}] missing`);
      }
      const childSender = createControlChannelSender({
        privateKeySeed: childIpcKeyPair.privateKey,
        channelId,
        writer: {
          write(line: string) {
            record.childToSupervisor.inject(line);
            return Promise.resolve();
          },
        },
      });
      await sendDefinitionFor(childSender, env, {
        childPid,
        childPublicKey: hexEncode(childIpcKeyPair.publicKey),
      });
      await childSender.send({ type: "ready" });
    }

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-unwind-test",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });

    // The first deploy throws at `registerDeployment`, which now runs before
    // `supervisor.spawn`, so it rejects WITHOUT spawning a child -- no ready
    // handshake to drive.
    let firstCaught: unknown;
    try {
      await router.deploy(frame);
    } catch (err) {
      firstCaught = err;
    }
    expect(firstCaught).toBeInstanceOf(Error);
    expect(firstCaught instanceof Error && firstCaught.message).toMatch(
      /registerDeployment failure \(synthetic\)/,
    );

    // No child was spawned for the failed deploy: the throw preceded spawn.
    expect(spawnedHandles).toHaveLength(0);

    // Re-deploy on the SAME address must succeed. If the unwind missed the
    // slug release, the second deploy would surface a phantom collision. The
    // router's public contract is that a failed deploy leaves the address
    // claimable again. This is the first deploy that actually spawns, so its
    // ready handshake is at index 0.
    const secondDeploy = router.deploy(frame);
    await driveReadyFor(0, 9000);
    const secondResult = await secondDeploy;
    expect(secondResult.publicKey).toMatch(/^[0-9a-f]{64}$/);
    expect(registerCallCount).toBe(2);
  });

  // ------------------------------------------------------------------
  // Boot-time restore of persisted workflow deployments
  // ------------------------------------------------------------------

  // A mock spawner that serves a fresh control/event channel per spawn and
  // lets the test complete each child's `ready` handshake. Both `deploy` and
  // `restoreWorkflowRuns` block on `supervisor.spawn` until `ready`
  // lands, so every spawned child needs its handshake driven.
  function makeReadyDrivingSpawner(pidBase: number) {
    type Spawn = {
      env: Record<string, string>;
      supervisorToChild: ReturnType<typeof createMemoryNdjsonStream>;
      childToSupervisor: ReturnType<typeof createMemoryNdjsonStream>;
      eventChildToSupervisor: ReturnType<typeof createMemoryFrameStream>;
      resolveExit?: (code: number) => void;
      childSender?: ReturnType<typeof createControlChannelSender>;
    };
    const spawnsChanges = createChangeNotifier();
    const spawns: Spawn[] = [];
    // One-shot spawn failure. When armed, the NEXT spawner invocation throws
    // instead of returning a handle, then disarms. Used to fail a recycle
    // respawn so the supervisor tears down to `stopped` (a self-termination)
    // without waiting on a ready-handshake timeout.
    let failNext = false;
    const spawner: SubprocessSpawner = ({ env }) => {
      if (failNext) {
        failNext = false;
        throw new Error("makeReadyDrivingSpawner: armed spawn failure");
      }
      const {
        supervisorToChild,
        childToSupervisor,
        eventChildToSupervisor,
        exited,
        resolveExit,
      } = createChildStreams();
      spawns.push({
        env,
        supervisorToChild,
        childToSupervisor,
        eventChildToSupervisor,
        ...(resolveExit !== undefined ? { resolveExit } : {}),
      });
      spawnsChanges.notify();
      const handle: SubprocessHandle = {
        pid: pidBase + spawns.length,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };
    // Send spawn `index`'s `definition` frame: the projection its frame
    // registered, or, with `error`, the reason its closure did not load.
    async function driveDefinitionFor(
      index: number,
      opts?: { error?: string },
    ): Promise<ReturnType<typeof createControlChannelSender>> {
      await spawnsChanges.until(() => spawns.length > index);
      const spawn = spawns[index];
      if (spawn === undefined) {
        throw new Error(`spawn ${String(index)} missing`);
      }
      const channelId = spawn.env.IPC_CHANNEL_ID;
      if (channelId === undefined) {
        throw new Error("IPC_CHANNEL_ID missing in spawn env");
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
      // Retain the sender so a later recycle.request (recycleRequestFor)
      // signs with the SAME keypair the supervisor pinned from this report.
      spawn.childSender = childSender;
      const child = {
        childPid: pidBase + index,
        childPublicKey: Buffer.from(childIpcKeyPair.publicKey).toString("hex"),
      };
      if (opts?.error === undefined) {
        await sendDefinitionFor(childSender, spawn.env, child);
      } else {
        await childSender.send({
          type: "definition",
          data: { ...child, result: { ok: false, error: opts.error } },
        });
      }
      return childSender;
    }
    async function driveReadyFor(
      index: number,
      opts?: { sendRecycleRequest?: boolean },
    ): Promise<void> {
      const childSender = await driveDefinitionFor(index);
      await childSender.send({ type: "ready" });
      if (opts?.sendRecycleRequest === true) {
        // Model the child asking to recycle; the supervisor's upstream pump
        // consumes it and respawns.
        await childSender.send({
          type: "recycle.request",
          data: { reason: "test-recycle" },
        });
      }
    }
    return {
      spawner,
      driveDefinitionFor,
      driveReadyFor,
      spawnCount: () => spawns.length,
      awaitSpawnCount: (count: number) =>
        spawnsChanges.until(() => spawns.length >= count),
      envFor: (index: number): Record<string, string> | undefined =>
        spawns[index]?.env,
      // Every control frame the supervisor sent the child, in send order.
      controlFramesFor: (index: number): ControlPayload[] =>
        (spawns[index]?.supervisorToChild.flushed() ?? []).flatMap((line) => {
          const signed = SignedEnvelope(JSON.parse(line));
          if (signed instanceof type.errors) return [];
          const payload = ControlPayload(signed.envelope.payload);
          if (payload instanceof type.errors) return [];
          return [payload];
        }),
      controlFor: (index: number) => spawns[index]?.supervisorToChild,
      async recycleRequestFor(index: number): Promise<void> {
        const sender = spawns[index]?.childSender;
        if (sender === undefined) {
          throw new Error(
            `spawn ${String(index)} has no sender; drive its ready first`,
          );
        }
        await sender.send({
          type: "recycle.request",
          data: { reason: "test-recycle" },
        });
      },
      // Arm a one-shot spawn failure for the next spawner invocation.
      failNextSpawn(): void {
        failNext = true;
      },
      // Exit the child as a crash does, without being asked to.
      crash(index: number): void {
        const spawn = spawns[index];
        if (spawn === undefined)
          throw new Error(`spawn ${String(index)} missing`);
        spawn.eventChildToSupervisor.close();
        spawn.childToSupervisor.close();
        spawn.resolveExit?.(1);
      },
      // Answer the `count`th correlation query a child asks, with none.
      async answerParkedQuery(index: number, count: number): Promise<void> {
        const spawn = spawns[index];
        const sender = spawn?.childSender;
        if (spawn === undefined || sender === undefined) {
          throw new Error(
            `spawn ${String(index)} has no sender; drive its ready first`,
          );
        }
        const query = (
          await waitForUpstreamPayloads(
            spawn.supervisorToChild,
            "parked-correlations.request",
            count,
          )
        )[count - 1];
        if (query === undefined) throw new Error("correlation query missing");
        await sender.send({
          type: "parked-correlations.response",
          data: { requestId: query.data.requestId, parked: [] },
        });
      },
      // Answer the `count`th quiet query a child asks.
      async answerQuiet(
        index: number,
        count: number,
        answer: { quiet: boolean; quietForMs?: number; ended?: true },
      ): Promise<void> {
        const spawn = spawns[index];
        const sender = spawn?.childSender;
        if (spawn === undefined || sender === undefined) {
          throw new Error(
            `spawn ${String(index)} has no sender; drive its ready first`,
          );
        }
        const query = (
          await waitForUpstreamPayloads(
            spawn.supervisorToChild,
            "quiet.request",
            count,
          )
        )[count - 1];
        if (query === undefined) throw new Error("quiet query missing");
        await sender.send({
          type: "quiet.response",
          data:
            answer.ended === true
              ? { requestId: query.data.requestId, ended: true }
              : answer.quiet
                ? {
                    requestId: query.data.requestId,
                    quiet: true,
                    quietForMs: answer.quietForMs ?? 0,
                  }
                : {
                    requestId: query.data.requestId,
                    quiet: false,
                  },
        });
      },
      async waitForQuietRequest(index: number, count: number): Promise<void> {
        const spawn = spawns[index];
        if (spawn === undefined) {
          throw new Error(`spawn ${String(index)} missing`);
        }
        await waitForUpstreamPayloads(
          spawn.supervisorToChild,
          "quiet.request",
          count,
        );
      },
      // Answer a standby attempt as the real child does: quiet for the first
      // check and the final one, no parked correlations, then exit on
      // `shutdown`.
      async putChildInStandby(
        index: number,
        opts: { quietForMs?: number } = {},
      ): Promise<void> {
        const spawn = spawns[index];
        const sender = spawn?.childSender;
        if (spawn === undefined || sender === undefined) {
          throw new Error(
            `spawn ${String(index)} has no sender; drive its ready first`,
          );
        }
        for (const count of [1, 2]) {
          const query = (
            await waitForUpstreamPayloads(
              spawn.supervisorToChild,
              "quiet.request",
              count,
            )
          )[count - 1];
          if (query === undefined) throw new Error("quiet query missing");
          await sender.send({
            type: "quiet.response",
            data: {
              requestId: query.data.requestId,
              quiet: true,
              quietForMs: opts.quietForMs ?? 0,
            },
          });
        }
        // The first correlation query is the one the child's start asks.
        const parked = (
          await waitForUpstreamPayloads(
            spawn.supervisorToChild,
            "parked-correlations.request",
            2,
          )
        )[1];
        if (parked === undefined) throw new Error("correlation query missing");
        await sender.send({
          type: "parked-correlations.response",
          data: { requestId: parked.data.requestId, parked: [] },
        });
        await waitForUpstreamPayload(spawn.supervisorToChild, "shutdown");
        spawn.eventChildToSupervisor.close();
        spawn.childToSupervisor.close();
        spawn.resolveExit?.(0);
      },
    };
  }

  function isRegistered(
    transport: ReturnType<typeof createInMemoryTransport>,
    address: string,
  ): boolean {
    try {
      transport.getTransportFor(address);
      return true;
    } catch {
      return false;
    }
  }

  // The record of a deployment that stopped on its own is written after the
  // stop, with no signal of its own, so this polls without a deadline of its
  // own, per "Synchronizing on State, Not Time" in CONVENTIONS.md.
  async function waitForRecord(
    dataDir: string,
    anchorRunId: string,
    done: (record: Record<string, unknown> | undefined) => boolean,
  ): Promise<Record<string, unknown> | undefined> {
    for (;;) {
      const record = await fs
        .readFile(
          path.join(dataDir, "workflow-runs", anchorRunId, "deployment.json"),
          "utf8",
        )
        .then(
          (raw): Record<string, unknown> | undefined => {
            const parsed: unknown = JSON.parse(raw);
            return typeof parsed === "object" && parsed !== null
              ? Object.fromEntries(Object.entries(parsed))
              : undefined;
          },
          () => undefined,
        );
      if (done(record)) return record;
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
  }

  function isStopped(router: SidecarDeployRouter, address: string): boolean {
    return router
      .incarnations()
      .some(
        (incarnation) =>
          incarnation.address === address && incarnation.state === "stopped",
      );
  }

  function recordExists(
    dataDir: string,
    anchorRunId: string,
  ): Promise<boolean> {
    return fs
      .access(
        path.join(dataDir, "workflow-runs", anchorRunId, "deployment.json"),
      )
      .then(
        () => true,
        () => false,
      );
  }

  function singleStepFrame(
    agentAddress: string,
    definitionId: string,
  ): AgentDeployFrame {
    return makeMultistepFrame({
      agentAddress,
      definition: {
        id: definitionId,
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: { "step-1": [makeInferenceSource("step-1")] },
    });
  }

  test("a deploy hands the router's dispatch diagnostics to its supervisor", async () => {
    const diagnostics: DispatchDiagnostics = {
      // Each supervisor refuses this toggle, so the deploy fails only when
      // the router passed the diagnostics on.
      repackEveryMessages: 0,
      sampleStructuralCounters: () => ({
        runsFanOut: 0,
        consumedFanOut: 0,
        looseObjects: 0,
        gitBytes: 0,
      }),
      forceRepack: () => ({ ok: true, durationMs: 0, detail: "" }),
    };
    const spawner = makeReadyDrivingSpawner(9660);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      dispatchDiagnostics: diagnostics,
    });

    await expect(
      router.deploy(
        singleStepFrame("run_diagnostics@example.com", "wf-diagnostics"),
      ),
    ).rejects.toThrow("repackEveryMessages must be a positive integer, got 0");
  });

  test("restore re-spawns a persisted single-step deployment and re-registers its head on a fresh transport", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-restart-data-");
    const head = "run_restart@example.com";

    // First process: deploy a single-step workflow. The deploy persists a
    // restore record under `dataDir` and materializes its `workflow.json`.
    const first = makeReadyDrivingSpawner(9100);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = routerA.deploy(singleStepFrame(head, "wf-restart"));
    await first.driveReadyFor(0);
    await deployPromise;

    // Second process (simulated restart): a FRESH transport (empty
    // registration table) and fresh in-memory router state over the SAME
    // on-disk data dir.
    const second = makeReadyDrivingSpawner(9200);
    const freshTransport = createInMemoryTransport();
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    // Nothing is registered before restore -- the restart started clean.
    expect(isRegistered(freshTransport, head)).toBe(false);

    const restorePromise = routerB.restoreWorkflowRuns();
    await second.driveReadyFor(0);
    await restorePromise;

    // The deployment was re-spawned exactly once and its head is live again.
    expect(second.spawnCount()).toBe(1);
    expect(isRegistered(freshTransport, head)).toBe(true);
  });

  const askedQuiet = async (
    spawner: ReturnType<typeof makeReadyDrivingSpawner>,
  ) => {
    const control = spawner.controlFor(0);
    if (control === undefined) throw new Error("no spawned child");
    return (await waitForUpstreamPayload(control, "quiet.request")).data.wait;
  };

  const HISTORY_TIP = "tip-at-stop";

  // Record a standby at `HISTORY_TIP`, then leave its restore on a fresh router
  // whose run history is at `historyTip` for the test to drive.
  async function restoreRecordedStandby(
    dataDir: string,
    head: string,
    pidBase: number,
    opts: {
      historyTip: string;
      publishDeploymentWoken?: (report: { reason: string }) => void;
    },
  ) {
    const frame = singleStepFrame(head, `wf-${head.split("@")[0] ?? head}`);
    const first = makeReadyDrivingSpawner(pidBase);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = routerA.deploy(frame);
    await first.driveReadyFor(0);
    await deployPromise;
    const deployedInStandby = routerA
      .incarnations()
      .find((incarnation) => incarnation.address === head)?.inStandby;
    const definition = projectionByHash.get(
      frame.workflow?.approvedWireHash ?? "",
    );
    if (definition === undefined) {
      throw new Error("the frame's definition is not registered");
    }
    await markWorkflowRunRecordInStandby(
      recordRuntime,
      dataDir,
      workflowRunRepoIdForAddress(head).id,
      { parked: [], tip: HISTORY_TIP, definition },
    );

    const second = makeReadyDrivingSpawner(pidBase + 100);
    const { router } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      historyTip: opts.historyTip,
      ...(opts.publishDeploymentWoken !== undefined
        ? { publishDeploymentWoken: opts.publishDeploymentWoken }
        : {}),
    });
    const restoring = router.restoreWorkflowRuns();
    return {
      frame,
      router,
      spawned: second,
      deployedInStandby,
      restoring,
      definition,
    };
  }

  const standbyMark = async (dataDir: string, head: string) =>
    (
      await waitForRecord(
        dataDir,
        workflowRunRepoIdForAddress(head).id,
        () => true,
      )
    )?.["standby"];

  test("a deploy starts its child awake, and a record in standby over unchanged history restores it without a child", async () => {
    const dataDir = await createTempBaseDir("sidecar-standby-restore-");
    const head = "run_standbydrestore@example.com";
    const reports: string[] = [];
    const { router, spawned, deployedInStandby, restoring, definition } =
      await restoreRecordedStandby(dataDir, head, 9150, {
        historyTip: HISTORY_TIP,
        publishDeploymentWoken: (report) => reports.push(report.reason),
      });
    await restoring;

    expect(deployedInStandby).toBeUndefined();
    expect(spawned.spawnCount()).toBe(0);
    expect(
      router.incarnations().find((incarnation) => incarnation.address === head)
        ?.inStandby,
    ).toBe(true);
    expect(await standbyMark(dataDir, head)).toEqual({
      parked: [],
      tip: HISTORY_TIP,
      definition,
    });
    expect(reports).toEqual([]);
  });

  test("a record in standby over history written since restores the child awake, clears the mark and reports it woken", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-moved-");
    const head = "run_restoremoved@example.com";
    const reported = Promise.withResolvers<string>();
    const { router, spawned, restoring } = await restoreRecordedStandby(
      dataDir,
      head,
      9180,
      {
        historyTip: "tip-after-a-cancellation",
        publishDeploymentWoken: (report) => reported.resolve(report.reason),
      },
    );
    await spawned.driveReadyFor(0);
    await restoring;

    expect(await reported.promise).toBe(
      "Woken by its restart, which found history written after it stopped",
    );
    expect(await standbyMark(dataDir, head)).toBeUndefined();
    expect(
      router.incarnations().find((incarnation) => incarnation.address === head)
        ?.inStandby,
    ).toBeUndefined();
  });

  test("a wake of a restored standby is answered once the cleared mark is on disk, and sends no wake report", async () => {
    const dataDir = await createTempBaseDir("sidecar-wake-mark-");
    const head = "run_wakemark@example.com";
    const reports: string[] = [];
    const { frame, router, spawned, restoring } = await restoreRecordedStandby(
      dataDir,
      head,
      9170,
      {
        historyTip: HISTORY_TIP,
        publishDeploymentWoken: (report) => reports.push(report.reason),
      },
    );
    await restoring;
    expect(await standbyMark(dataDir, head)).toBeDefined();
    if (router.control === undefined)
      throw new Error("router.control is undefined");

    const woken = router.control({
      type: "workflow.control",
      requestId: "wake-mark",
      agentAddress: head,
      generation: frame.generation,
      runId: deriveWorkflowRunId(head),
      action: "wake",
      reason: "Wake the deployment's workflow child",
    });
    await spawned.driveReadyFor(0);
    expect(await woken).toEqual({});
    expect(spawned.spawnCount()).toBe(1);
    expect(await standbyMark(dataDir, head)).toBeUndefined();
    // The Hub that asked for the wake records it from the answer.
    expect(reports).toEqual([]);
  });

  const CONTROL_REASONS = {
    standby: "Put the deployment's workflow child in standby",
    pause: "Pause the deployment's workflow child",
    wake: "Wake the deployment's workflow child",
  };

  // Deploy `head` awake for standby and wake controls, with the history
  // tips each standby answer reads.
  async function deployForStandby(
    head: string,
    pidBase: number,
    reportDeploymentRefTips: () => Promise<WorkflowRunRefTips>,
  ) {
    const frame = singleStepFrame(head, `wf-${head.split("@")[0] ?? head}`);
    const spawned = makeReadyDrivingSpawner(pidBase);
    const { router, substrateEnv } = await buildMultistepFixture({
      spawner: spawned.spawner,
      reportDeploymentRefTips,
      historyTip: HISTORY_TIP,
    });
    const deployPromise = router.deploy(frame);
    await spawned.driveReadyFor(0);
    await deployPromise;
    const control = router.control;
    if (control === undefined) throw new Error("router.control is undefined");
    return {
      router,
      frame,
      spawned,
      dataDir: substrateEnv["SIDECAR_DATA_DIR"],
      control: (action: "standby" | "pause" | "wake", requestId: string) =>
        control({
          type: "workflow.control",
          requestId,
          agentAddress: head,
          generation: frame.generation,
          runId: deriveWorkflowRunId(head),
          action,
          reason: CONTROL_REASONS[action],
        }),
    };
  }

  test("a deployment stopped in standby says so in no hello", async () => {
    const head = "run_standbystopped@example.com";
    const { router, frame, spawned, control } = await deployForStandby(
      head,
      9990,
      async () => ({ "refs/heads/main": "1".repeat(40) }),
    );
    const first = control("standby", "standby-first");
    await spawned.putChildInStandby(0);
    await first;
    await router.control({
      type: "workflow.control",
      requestId: "stop-1",
      agentAddress: head,
      generation: frame.generation,
      runId: deriveWorkflowRunId(head),
      action: "stop",
      reason: "Stop",
    });
    const incarnation = router
      .incarnations()
      .find((candidate) => candidate.address === head);
    expect(incarnation?.state).toBe("stopped");
    expect(incarnation?.inStandby).toBeUndefined();
  });

  test("a repeated standby attempt answers with the history the supervisor wrote since the child stopped", async () => {
    let reads = 0;
    const { spawned, control } = await deployForStandby(
      "run_standbyrepeat@example.com",
      9230,
      async () => {
        reads += 1;
        return { "refs/heads/main": String(reads % 10).repeat(40) };
      },
    );

    const first = control("standby", "standby-first");
    await spawned.putChildInStandby(0);
    expect(await first).toEqual({
      refTips: { "refs/heads/main": "1".repeat(40) },
    });
    expect(await control("standby", "standby-again")).toEqual({
      refTips: { "refs/heads/main": "2".repeat(40) },
    });
    expect(spawned.spawnCount()).toBe(1);
  });

  test("a standby attempt whose child ran again before it was answered is refused", async () => {
    const readStarted = Promise.withResolvers<undefined>();
    const read = Promise.withResolvers<WorkflowRunRefTips>();
    const { spawned, control } = await deployForStandby(
      "run_standbywoken@example.com",
      9250,
      () => {
        readStarted.resolve(undefined);
        return read.promise;
      },
    );

    const inStandby = control("standby", "standby-woken");
    await spawned.putChildInStandby(0);
    await readStarted.promise;
    const woken = control("wake", "wake-during-read");
    await spawned.driveReadyFor(1);
    await spawned.answerParkedQuery(1, 1);
    expect(await woken).toEqual({});
    read.resolve({ "refs/heads/main": "a".repeat(40) });
    await expect(inStandby).rejects.toThrow(
      "The deployment was not put in standby: its child ran again before the standby attempt was answered",
    );
  });

  test("a standby attempt whose mark cannot be written is refused, and the child runs again", async () => {
    const head = "run_standbyunmarked@example.com";
    const { spawned, control, dataDir } = await deployForStandby(
      head,
      9310,
      async () => ({ "refs/heads/main": "a".repeat(40) }),
    );
    if (dataDir === undefined) throw new Error("the fixture has no data dir");
    await fs.rm(
      path.join(
        dataDir,
        "workflow-runs",
        workflowRunRepoIdForAddress(head).id,
        "deployment.json",
      ),
    );

    const inStandby = control("standby", "standby-unmarked");
    await spawned.putChildInStandby(0);
    await expect(inStandby).rejects.toThrow(
      "the standby could not be recorded",
    );
    await spawned.driveReadyFor(1);
    await spawned.answerParkedQuery(1, 1);
    expect(spawned.spawnCount()).toBe(2);
  });

  test("a standby asked of a paused child ends the pause: the child runs again and stops once quiet", async () => {
    const head = "run_standbypaused@example.com";
    const tips = { "refs/heads/main": "a".repeat(40) };
    const { spawned, control, dataDir } = await deployForStandby(
      head,
      9330,
      async () => tips,
    );
    if (dataDir === undefined) throw new Error("the fixture has no data dir");

    const paused = control("pause", "pause-first");
    await spawned.putChildInStandby(0);
    expect(await paused).toEqual({ refTips: tips });
    expect(await standbyMark(dataDir, head)).toMatchObject({ paused: true });

    // As when the Hub asks for standby after a wake that never got here.
    const inStandby = control("standby", "standby-after-pause");
    await spawned.driveReadyFor(1);
    await spawned.answerParkedQuery(1, 1);
    await spawned.putChildInStandby(1);
    expect(await inStandby).toEqual({ refTips: tips });
    expect(spawned.spawnCount()).toBe(2);
    const mark = await standbyMark(dataDir, head);
    expect(mark).toBeDefined();
    expect(mark).not.toHaveProperty("paused");
  });

  test("a standby and a pause that share one stop answer as the child ends up: paused", async () => {
    const head = "run_standbyandpause@example.com";
    const tips = { "refs/heads/main": "a".repeat(40) };
    const { spawned, control, dataDir } = await deployForStandby(
      head,
      9340,
      async () => tips,
    );
    if (dataDir === undefined) throw new Error("the fixture has no data dir");

    const inStandby = control("standby", "standby-shared");
    // It is refused while the pause is still being answered.
    void inStandby.catch(() => undefined);
    const paused = control("pause", "pause-shared");
    await spawned.putChildInStandby(0);
    expect(await paused).toEqual({ refTips: tips });
    await expect(inStandby).rejects.toThrow(
      "another request paused it before this one was answered",
    );
    expect(await standbyMark(dataDir, head)).toMatchObject({ paused: true });
  });

  test("an idle check of a paused child is refused, and the child stays paused", async () => {
    const head = "run_idlecheckpaused@example.com";
    const tips = { "refs/heads/main": "a".repeat(40) };
    const { router, frame, spawned, control, dataDir } = await deployForStandby(
      head,
      9350,
      async () => tips,
    );
    if (dataDir === undefined) throw new Error("the fixture has no data dir");
    const paused = control("pause", "pause-first");
    await spawned.putChildInStandby(0);
    expect(await paused).toEqual({ refTips: tips });

    const checkIdle = router.control;
    if (checkIdle === undefined) throw new Error("router.control is undefined");
    await expect(
      checkIdle({
        type: "workflow.control",
        requestId: "idle-check-paused",
        agentAddress: head,
        generation: frame.generation,
        runId: deriveWorkflowRunId(head),
        action: "idle-check",
        minQuietMs: 10_000,
        reason: "Check idle",
      }),
    ).rejects.toThrow(
      "The deployment was not put in standby: the workflow child is paused",
    );
    expect(spawned.spawnCount()).toBe(1);
    expect(await standbyMark(dataDir, head)).toMatchObject({ paused: true });
  });

  test.each([true, false])(
    "a pause of a child in standby whose Hub disconnected (before asking: %p) leaves it in standby",
    async (closedFirst) => {
      const head = `run_pauseclosed${closedFirst ? "first" : ""}@example.com`;
      const tips = { "refs/heads/main": "a".repeat(40) };
      const { router, frame, spawned, control, dataDir } =
        await deployForStandby(
          head,
          closedFirst ? 9360 : 9370,
          async () => tips,
        );
      if (dataDir === undefined) throw new Error("the fixture has no data dir");
      const inStandby = control("standby", "standby-first");
      await spawned.putChildInStandby(0);
      expect(await inStandby).toEqual({ refTips: tips });

      const pause = router.control;
      if (pause === undefined) throw new Error("router.control is undefined");
      const connection = new AbortController();
      if (closedFirst) connection.abort();
      const paused = pause(
        {
          type: "workflow.control",
          requestId: "pause-closed",
          agentAddress: head,
          generation: frame.generation,
          runId: deriveWorkflowRunId(head),
          action: "pause",
          reason: CONTROL_REASONS.pause,
        },
        { signal: connection.signal },
      );
      if (!closedFirst) connection.abort();
      await expect(paused).rejects.toThrow(
        "The deployment was not paused: the Hub that asked for it disconnected",
      );
      const mark = await standbyMark(dataDir, head);
      expect(mark).toBeDefined();
      expect(mark).not.toHaveProperty("paused");
      expect(spawned.spawnCount()).toBe(1);
    },
  );

  test("a standby attempt a child crash puts off is answered as initializing, so the Hub asks again", async () => {
    const { spawned, control } = await deployForStandby(
      "run_standbycrash@example.com",
      9290,
      async () => ({ "refs/heads/main": "a".repeat(40) }),
    );

    const inStandby = control("standby", "standby-crash");
    await spawned.answerQuiet(0, 1, { quiet: true });
    const toChild = spawned.controlFor(0);
    if (toChild === undefined) throw new Error("spawn 0 missing");
    await waitForUpstreamPayloads(toChild, "quiet.request", 2);
    spawned.crash(0);
    await expect(inStandby).rejects.toThrow(
      WORKFLOW_CONTROL_INITIALIZING_ERROR,
    );
    await spawned.driveReadyFor(1);
    await spawned.answerParkedQuery(1, 1);
  });

  test("a standby attempt whose history tips cannot be read is put off with the child kept stopped", async () => {
    let reads = 0;
    const { spawned, control } = await deployForStandby(
      "run_standbyunread@example.com",
      9270,
      async () => {
        reads += 1;
        if (reads === 1) throw new Error("disk unreadable");
        return { "refs/heads/main": "a".repeat(40) };
      },
    );

    const inStandby = control("standby", "standby-unread");
    await spawned.putChildInStandby(0);
    await expect(inStandby).rejects.toThrow(
      WORKFLOW_CONTROL_INITIALIZING_ERROR,
    );
    expect(await control("standby", "standby-read")).toEqual({
      refTips: { "refs/heads/main": "a".repeat(40) },
    });
    expect(spawned.spawnCount()).toBe(1);
  });

  test.each(["while asking", "before asking"] as const)(
    "a standby attempt is abandoned once the connection that asked for it closes %s",
    async (when) => {
      const closedFirst = when === "before asking";
      const head = `run_standbyclosed${closedFirst ? "first" : ""}@example.com`;
      const frame = singleStepFrame(head, "wf-standby-closed");
      const spawned = makeReadyDrivingSpawner(closedFirst ? 9195 : 9190);
      const { router } = await buildMultistepFixture({
        spawner: spawned.spawner,
      });
      const deployPromise = router.deploy(frame);
      await spawned.driveReadyFor(0);
      await deployPromise;
      if (router.control === undefined)
        throw new Error("router.control is undefined");

      const connection = new AbortController();
      if (closedFirst) connection.abort();
      const inStandby = router.control(
        {
          type: "workflow.control",
          requestId: "standby-closed",
          agentAddress: head,
          generation: frame.generation,
          runId: deriveWorkflowRunId(head),
          action: "standby",
          reason: "Put the deployment's workflow child in standby",
        },
        { signal: connection.signal },
      );
      if (!closedFirst) {
        expect(await askedQuiet(spawned)).toBe(true);
        connection.abort();
      }
      await expect(inStandby).rejects.toThrow(
        "The deployment was not put in standby: the Hub that asked for it disconnected",
      );
      expect(spawned.spawnCount()).toBe(1);
    },
  );

  // A conditional attempt or idle check refuses at once while the supervisor's
  // boot replay or a dispatch scan runs, and nothing here reports those
  // ending, so this asks until one reaches the child.
  async function askOnceQuiet(
    deployed: Awaited<ReturnType<typeof deployForStandby>>,
    head: string,
    action: "standby-if-idle" | "idle-check",
    signal?: AbortSignal,
  ) {
    const control = deployed.router.control;
    if (control === undefined) throw new Error("router.control is undefined");
    const probed = deployed.spawned
      .waitForQuietRequest(0, 1)
      .then(() => "probed" as const);
    for (let asked = 1; ; asked += 1) {
      const outcome = control(
        {
          type: "workflow.control",
          requestId: `${action}-${String(asked)}`,
          agentAddress: head,
          generation: deployed.frame.generation,
          runId: deriveWorkflowRunId(head),
          action,
          minQuietMs: 10_000,
          reason: "Check idle",
        },
        signal !== undefined ? { signal } : undefined,
      );
      // Wrapped, since returning the promise itself would wait on it.
      if ((await Promise.race([outcome, probed])) === "probed")
        return { outcome };
      expect(await outcome).toEqual({
        notIdle: {
          reason: expect.stringContaining("the deployment is busy"),
          quietForMs: 0,
        },
      });
      await new Promise((resolve) => setTimeout(resolve, 0));
    }
  }

  test("idle-check answers not idle with quietForMs or idle, and leaves the child running", async () => {
    const head = "run_idlecheck@example.com";
    const deployed = await deployForStandby(head, 9210, async () => ({
      "refs/heads/main": "a".repeat(40),
    }));
    const short = await askOnceQuiet(deployed, head, "idle-check");
    await deployed.spawned.answerQuiet(0, 1, {
      quiet: true,
      quietForMs: 4_200,
    });
    expect(await short.outcome).toEqual({
      notIdle: {
        reason: expect.stringContaining("not waited long enough"),
        quietForMs: 4_200,
      },
    });

    const control = deployed.router.control;
    if (control === undefined) throw new Error("router.control is undefined");
    const idle = control({
      type: "workflow.control",
      requestId: "idle-check-idle",
      agentAddress: head,
      generation: deployed.frame.generation,
      runId: deriveWorkflowRunId(head),
      action: "idle-check",
      minQuietMs: 10_000,
      reason: "Check idle",
    });
    await deployed.spawned.answerQuiet(0, 2, {
      quiet: true,
      quietForMs: 10_000,
    });
    expect(await idle).toEqual({});
    const incarnation = deployed.router
      .incarnations()
      .find((candidate) => candidate.address === head);
    expect(incarnation?.state).toBe("live");
    expect(incarnation?.inStandby).toBeUndefined();
  });

  test("standby-if-idle maps not-idle, abandoned, and ran-again-before-answer into notIdle outcomes", async () => {
    {
      const head = "run_standbyifidleshort@example.com";
      const deployed = await deployForStandby(head, 9198, async () => ({
        "refs/heads/main": "a".repeat(40),
      }));
      const { outcome } = await askOnceQuiet(deployed, head, "standby-if-idle");
      await deployed.spawned.answerQuiet(0, 1, {
        quiet: true,
        quietForMs: 4_200,
      });
      expect(await outcome).toEqual({
        notIdle: {
          reason: expect.stringContaining("not waited long enough"),
          quietForMs: 4_200,
        },
      });
    }

    {
      const head = "run_standbyifidleabort@example.com";
      const deployed = await deployForStandby(head, 9202, async () => ({
        "refs/heads/main": "a".repeat(40),
      }));
      const connection = new AbortController();
      const { outcome } = await askOnceQuiet(
        deployed,
        head,
        "standby-if-idle",
        connection.signal,
      );
      connection.abort();
      expect(await outcome).toEqual({
        notIdle: {
          reason: expect.stringContaining("disconnected"),
          quietForMs: 0,
        },
      });
    }

    {
      const head = "run_standbyifidleranagain@example.com";
      const holdTips = Promise.withResolvers<undefined>();
      const tipsStarted = Promise.withResolvers<undefined>();
      const deployed = await deployForStandby(head, 9206, async () => {
        tipsStarted.resolve(undefined);
        await holdTips.promise;
        return { "refs/heads/main": "a".repeat(40) };
      });
      const { outcome } = await askOnceQuiet(deployed, head, "standby-if-idle");
      await deployed.spawned.putChildInStandby(0, { quietForMs: 10_000 });
      await tipsStarted.promise;
      const woken = deployed.control("wake", "idle-wake-during-tips");
      await deployed.spawned.driveReadyFor(1);
      await deployed.spawned.answerParkedQuery(1, 1);
      await woken;
      holdTips.resolve(undefined);

      expect(await outcome).toEqual({
        notIdle: {
          reason: expect.stringContaining("ran again"),
          quietForMs: 0,
        },
      });
    }
  });

  test("restore holds a record whose closure will not materialize as stopped and restores the rest", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-softfail-data-");
    const goodHead = "run_good@example.com";
    const badHead = "run_bad@example.com";

    const first = makeReadyDrivingSpawner(9300);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployGood = routerA.deploy(singleStepFrame(goodHead, "wf-good"));
    await first.driveReadyFor(0);
    await deployGood;
    const deployBad = routerA.deploy(singleStepFrame(badHead, "wf-bad"));
    await first.driveReadyFor(1);
    await deployBad;

    // Source-ref is the only deploy lineage: a restore re-materializes each
    // record's pinned closure to derive its definition. Make the bad
    // deployment's closure materialization fault (the pinned code no longer
    // resolves) so its restore soft-fails, while the good one materializes and
    // re-spawns.
    const badDeploymentId = workflowRunRepoIdForAddress(badHead).id;
    const second = makeReadyDrivingSpawner(9400);
    const freshTransport = createInMemoryTransport();
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      applyFrozenWorkflowClosure: (applyArgs) => {
        const deploymentId = path.basename(applyArgs.instanceDir);
        if (deploymentId === badDeploymentId) {
          throw new Error(
            `closure materialization faulted for ${deploymentId}: pinned code did not resolve`,
          );
        }
        return Promise.resolve({
          packageDir: path.join(dataDir, "closure-package", deploymentId),
        });
      },
    });

    // The good deployment re-spawns (exactly one handshake to drive);
    // scan order is filesystem-dependent, but only the good record spawns.
    const restorePromise = routerB.restoreWorkflowRuns();
    await second.driveReadyFor(0);
    await restorePromise;

    expect(second.spawnCount()).toBe(1);
    expect(isRegistered(freshTransport, goodHead)).toBe(true);
    expect(isRegistered(freshTransport, badHead)).toBe(false);
    // The failed deployment stays reported, stopped with why, so the Hub fails
    // and undeploys it. Its record says so too, so a later boot reports it
    // instead of trying again.
    const why = expect.stringMatching(
      /^The sidecar could not restore it: closure materialization faulted/,
    );
    expect(
      routerB
        .incarnations()
        .find((incarnation) => incarnation.address === badHead),
    ).toEqual({
      address: badHead,
      generation: 1,
      state: "stopped",
      error: why,
    });
    expect(
      await waitForRecord(dataDir, badDeploymentId, () => true),
    ).toMatchObject({ state: "stopped", error: why });
  });

  test("restore holds a deployment whose child could not load its definition as stopped", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-validator-data-");
    const head = "run_validator@example.com";
    const anchorRunId = workflowRunRepoIdForAddress(head).id;

    // A well-formed source-ref record: it clears the record schema and the
    // scan boundary, so restore reaches the spawn. The closure the child
    // evaluates, though, does not load, and the child reports why.
    const record: WorkflowRunRecord = {
      version: 1,
      agentAddress: head,
      generation: 1,
      definitionId: "wf-missing-step",
      sources: { "step-1": [makeInferenceSource("step-1")] },
      approvedWireHash: "a".repeat(64),
      lineage: "source-ref",
      sourceRef: {
        source: { kind: "registry", registry: "test-registry" },
        closure: { schemaVersion: "1", topLevel: [], entries: [] },
      },
    };
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      anchorRunId,
      record,
      createNoopCredentialCipher(),
    );

    const spawner = makeReadyDrivingSpawner(9500);
    const freshTransport = createInMemoryTransport();
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const restoring = router.restoreWorkflowRuns();
    await spawner.driveDefinitionFor(0, {
      error:
        'live->inert projector: stepOrder names "step-missing" but the steps record has no such entry',
    });
    await restoring;

    expect(isRegistered(freshTransport, head)).toBe(false);
    expect(router.incarnations()).toEqual([
      {
        address: head,
        generation: 1,
        state: "stopped",
        error: expect.stringMatching(
          /^The sidecar could not restore it: .*could not load its definition: .*step-missing/,
        ),
      },
    ]);
  });

  test("restore soft-skips a malformed source-ref record (missing sourceRef) at the scan boundary", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-srcref-bad-");
    const head = "run_srcref@example.com";
    const deploymentId = workflowRunRepoIdForAddress(head).id;

    // A source-ref record MUST carry a sourceRef pin + approvedWireHash -- the
    // record schema's discriminated union on `lineage` requires them. Write a
    // raw malformed one (lineage source-ref, none of the required fields)
    // straight to the record path, bypassing the typed writer.
    // `scanWorkflowRunRecords` validates against the schema and
    // soft-skips it as corruption, so restore never reaches a spawn -- there is
    // no bespoke source-ref guard in the restore loop to lean on.
    const recordPath = path.join(
      dataDir,
      "workflow-runs",
      deploymentId,
      "deployment.json",
    );
    await fs.mkdir(path.dirname(recordPath), { recursive: true });
    await fs.writeFile(
      recordPath,
      JSON.stringify({
        version: 1,
        agentAddress: head,
        definitionId: "wf-srcref",
        sources: { "step-1": [makeInferenceSource("step-1")] },
        lineage: "source-ref",
      }),
      "utf8",
    );

    const spawner = makeReadyDrivingSpawner(9550);
    const freshTransport = createInMemoryTransport();
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    await router.restoreWorkflowRuns();

    // Rejected at the scan boundary: no child spawned, nothing registered.
    expect(spawner.spawnCount()).toBe(0);
    expect(isRegistered(freshTransport, head)).toBe(false);
  });

  test("deploys for different addresses apply their closures through one tarball cache", async () => {
    const caches: unknown[] = [];
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9600).spawner,
      applyFrozenWorkflowClosure: (applyArgs) => {
        caches.push(applyArgs.cache);
        return Promise.reject(new Error("closure left unapplied"));
      },
    });
    const definition = {
      id: "wf-shared-cache",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const sources = defaultMultistepSources();

    const deploys = await Promise.allSettled([
      router.deploy(
        makeMultistepFrame({
          agentAddress: "cache-one@example.com",
          definition,
          sources,
        }),
      ),
      router.deploy(
        makeMultistepFrame({
          agentAddress: "cache-two@example.com",
          definition,
          sources,
        }),
      ),
    ]);

    expect(deploys.map((deploy) => deploy.status)).toEqual([
      "rejected",
      "rejected",
    ]);
    expect(caches).toHaveLength(2);
    expect(caches[0]).toBeDefined();
    expect(caches[0]).toBe(caches[1]);
  });

  test("undeploy removes the run repository and its record after the rest of the local state", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-repository-");
    const agentAddress = "run_undeploy_repo@example.com";
    const runId = workflowRunRepoIdForAddress(agentAddress).id;
    const copy = conversationStateRoot(path, dataDir, runId);
    const record = path.join(
      dataDir,
      "workflow-runs",
      runId,
      "deployment.json",
    );
    await fs.mkdir(copy, { recursive: true });
    await fs.mkdir(path.dirname(record), { recursive: true });
    await fs.writeFile(record, "{}");
    const exists = (target: string) =>
      fs.access(target).then(
        () => true,
        () => false,
      );
    const removals: {
      runId: string;
      copyLeft: boolean;
      recordLeft: boolean;
    }[] = [];
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9650).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      removeRunRepository: async (id) => {
        removals.push({
          runId: id,
          copyLeft: await exists(copy),
          recordLeft: await exists(record),
        });
        await removeRunDirectory(dataDir)(id);
      },
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-repository",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    expect(removals).toEqual([{ runId, copyLeft: false, recordLeft: true }]);
    expect(await exists(record)).toBe(false);
  });

  test("undeploy hands each child state directory to the host's remover before the record goes", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-host-");
    const agentAddress = "run_undeploy_host@example.com";
    const runId = workflowRunRepoIdForAddress(agentAddress).id;
    const scratch = path.join(dataDir, "workflow-step-state", runId);
    const copy = conversationStateRoot(path, dataDir, runId);
    const log: string[] = [];
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9651).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      removeChildState: async (dir) => {
        log.push(`remove ${dir}`);
      },
      removeRunRepository: async (id) => {
        log.push("remove record");
        await removeRunDirectory(dataDir)(id);
      },
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-host",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    expect(log).toEqual([
      `remove ${scratch}`,
      `remove ${copy}`,
      "remove record",
    ]);
  });

  test("undeploy without a child-state remover removes child state from its own runtime", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-runtime-");
    const runtimeRoot = await createTempBaseDir("sidecar-undeploy-rooted-");
    const agentAddress = "run_undeploy_runtime@example.com";
    const runId = workflowRunRepoIdForAddress(agentAddress).id;
    const scratch = path.join(dataDir, "workflow-step-state", runId);
    const copy = conversationStateRoot(path, dataDir, runId);
    const inRuntime = (target: string) => path.join(runtimeRoot, target);
    await fs.mkdir(inRuntime(path.join(scratch, "store")), { recursive: true });
    await fs.mkdir(inRuntime(copy), { recursive: true });
    const rooted = createRootedStorageRuntime(runtimeRoot);
    const log: string[] = [];
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9653).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      removeChildState: "none",
      storageRuntime: {
        ...rooted,
        sync: async (target) => {
          await rooted.sync?.(target);
          log.push(`sync ${target}`);
        },
      },
      removeRunRepository: async (id) => {
        log.push("remove record");
        await removeRunDirectory(dataDir)(id);
      },
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-runtime",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    for (const target of [inRuntime(scratch), inRuntime(copy)]) {
      await expect(fs.access(target)).rejects.toThrow();
    }
    // Both removals are durable in the runtime before the record goes.
    const record = log.indexOf("remove record");
    for (const removed of [scratch, copy]) {
      const synced = log.indexOf(`sync ${path.dirname(removed)}`);
      expect(synced).toBeGreaterThanOrEqual(0);
      expect(synced).toBeLessThan(record);
    }
  });

  test("undeploy removes child state from its own runtime after the host's remover", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-both-");
    const runtimeRoot = await createTempBaseDir(
      "sidecar-undeploy-both-rooted-",
    );
    const agentAddress = "run_undeploy_both@example.com";
    const runId = workflowRunRepoIdForAddress(agentAddress).id;
    const scratch = path.join(dataDir, "workflow-step-state", runId);
    const copy = conversationStateRoot(path, dataDir, runId);
    const inRuntime = (target: string) => path.join(runtimeRoot, target);
    await fs.mkdir(inRuntime(path.join(scratch, "store")), { recursive: true });
    await fs.mkdir(inRuntime(copy), { recursive: true });
    const rooted = createRootedStorageRuntime(runtimeRoot);
    const log: string[] = [];
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9654).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      // This host keeps only its tools' workspaces on its own disk.
      removeChildState: async (dir) => {
        log.push(`host ${dir}`);
      },
      storageRuntime: {
        ...rooted,
        sync: async (target) => {
          await rooted.sync?.(target);
          log.push(`sync ${target}`);
        },
      },
      removeRunRepository: async (id) => {
        log.push("remove record");
        await removeRunDirectory(dataDir)(id);
      },
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-both",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    for (const target of [inRuntime(scratch), inRuntime(copy)]) {
      await expect(fs.access(target)).rejects.toThrow();
    }
    const record = log.indexOf("remove record");
    for (const removed of [scratch, copy]) {
      const host = log.indexOf(`host ${removed}`);
      const synced = log.indexOf(`sync ${path.dirname(removed)}`);
      expect(host).toBeGreaterThanOrEqual(0);
      expect(synced).toBeGreaterThan(host);
      expect(synced).toBeLessThan(record);
    }
  });

  test("undeploy removes child state from its own runtime when the host's remover fails", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-host-fails-");
    const runtimeRoot = await createTempBaseDir(
      "sidecar-undeploy-host-fails-rooted-",
    );
    const agentAddress = "run_undeploy_host_fails@example.com";
    const runId = workflowRunRepoIdForAddress(agentAddress).id;
    const scratch = path.join(dataDir, "workflow-step-state", runId);
    const copy = conversationStateRoot(path, dataDir, runId);
    const inRuntime = (target: string) => path.join(runtimeRoot, target);
    await fs.mkdir(inRuntime(path.join(scratch, "store")), { recursive: true });
    await fs.mkdir(inRuntime(copy), { recursive: true });
    const rooted = createRootedStorageRuntime(runtimeRoot);
    const log: string[] = [];
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9655).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      removeChildState: () => Promise.reject(new Error("the host disk failed")),
      storageRuntime: {
        ...rooted,
        sync: async (target) => {
          await rooted.sync?.(target);
          log.push(`sync ${target}`);
        },
      },
      removeRunRepository: async (id) => {
        log.push("remove record");
        await removeRunDirectory(dataDir)(id);
      },
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await expect(
      undeploy({
        type: "agent.undeploy",
        requestId: "undeploy-host-fails",
        agentAddress,
        generation: 1,
        reason: "test",
      }),
    ).rejects.toThrow(
      "removing its step scratch from the host failed: the host disk failed; removing its conversation copy from the host failed: the host disk failed",
    );

    for (const removed of [scratch, copy]) {
      await expect(fs.access(inRuntime(removed))).rejects.toThrow();
      expect(log).toContain(`sync ${path.dirname(removed)}`);
    }
    // The record stays, so the next undeploy runs the host's remover again.
    expect(log).not.toContain("remove record");
  });

  test("undeploy calls the host's remover as a method of the bindings it came on", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-receiver-");
    const agentAddress = "run_undeploy_receiver@example.com";
    const receivers: unknown[] = [];
    // A host may implement its bindings as an object whose remover reads
    // the rest of it through `this`.
    function removeChildState(this: unknown, _dir: string): Promise<void> {
      receivers.push(this);
      return Promise.resolve();
    }
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9656).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      removeChildState,
      removeRunRepository: removeRunDirectory(dataDir),
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-receiver",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    expect(receivers).toHaveLength(2);
    for (const receiver of receivers) {
      expect(receiver).toMatchObject({ removeChildState });
    }
  });

  test("undeploy removes a run record that is not valid JSON", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-corrupt-");
    const agentAddress = "run_undeploy_corrupt@example.com";
    const runId = workflowRunRepoIdForAddress(agentAddress).id;
    const record = path.join(
      dataDir,
      "workflow-runs",
      runId,
      "deployment.json",
    );
    await fs.mkdir(path.dirname(record), { recursive: true });
    await fs.writeFile(record, "{ torn");
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9652).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      removeRunRepository: removeRunDirectory(dataDir),
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-corrupt",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    expect(
      await fs.access(record).then(
        () => true,
        () => false,
      ),
    ).toBe(false);
  });

  test("undeploy reclaims the deployment's local conversation copy", async () => {
    const dataDir = await createTempBaseDir("sidecar-conversation-undeploy-");
    const agentAddress = "conversation-undeploy@example.com";
    const copy = path.join(
      conversationStateRoot(
        path,
        dataDir,
        workflowRunRepoIdForAddress(agentAddress).id,
      ),
      "agent-key",
    );
    await fs.mkdir(copy, { recursive: true });
    await fs.writeFile(path.join(copy, "turns.json"), "[]");
    const { router } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(9620).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-test",
      agentAddress,
      generation: 1,
      reason: "test",
    });

    expect(
      await fs.access(copy).then(
        () => true,
        () => false,
      ),
    ).toBe(false);
  });

  test("an undeploy that cannot reclaim some local state stays listed as tearing down and names each failure", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-failures-");
    const head = "run_undeploy_failures@example.com";
    const runId = workflowRunRepoIdForAddress(head).id;
    const spawner = makeReadyDrivingSpawner(9640);
    const { router, transport } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = router.deploy(singleStepFrame(head, "wf-failures"));
    await spawner.driveReadyFor(0);
    await deployPromise;
    // A file where a directory is expected fails its removal with ENOTDIR,
    // which `force` does not swallow.
    for (const parent of [
      "workflow-step-state",
      "workflow-definition-closures",
    ]) {
      await fs.rm(path.join(dataDir, parent), { recursive: true, force: true });
      await fs.writeFile(path.join(dataDir, parent), "");
    }
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    const undeployed = undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-failures",
      agentAddress: head,
      generation: 1,
      reason: "test",
    });

    await expect(undeployed).rejects.toThrow(
      /^removing its step scratch from the host failed: .*; removing its step scratch failed: .*; removing its closure failed: /,
    );
    // The incarnation stays reported, and its record says why, so the Hub
    // undeploys it again even across a restart.
    expect(router.incarnations()).toEqual([
      { address: head, generation: 1, state: "tearing-down" },
    ]);
    expect(isRegistered(transport, head)).toBe(false);
    expect(
      JSON.parse(
        await fs.readFile(
          path.join(dataDir, "workflow-runs", runId, "deployment.json"),
          "utf8",
        ),
      ),
    ).toMatchObject({ state: "tearing-down" });

    for (const parent of [
      "workflow-step-state",
      "workflow-definition-closures",
    ]) {
      await fs.rm(path.join(dataDir, parent), { force: true });
    }
    await undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-again",
      agentAddress: head,
      generation: 1,
      reason: "test",
    });
    expect(await recordExists(dataDir, runId)).toBe(false);
    expect(heldAddresses(router)).toEqual([]);
  });

  test("an undeploy reclaims a step scratch a tool left without write permission", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-read-only-");
    const head = "run_undeploy_read_only@example.com";
    const runId = workflowRunRepoIdForAddress(head).id;
    const spawner = makeReadyDrivingSpawner(9660);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = router.deploy(singleStepFrame(head, "wf-read-only"));
    await spawner.driveReadyFor(0);
    await deployPromise;
    const scratch = path.join(dataDir, "workflow-step-state", runId);
    const modules = path.join(scratch, "workspace", "pkg", "mod");
    await fs.mkdir(modules, { recursive: true });
    await fs.writeFile(path.join(modules, "go.mod"), "module example\n");
    const readOnly = [path.dirname(modules), modules];
    for (const dir of readOnly) await fs.chmod(dir, 0o555);
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    try {
      await undeploy({
        type: "agent.undeploy",
        requestId: "undeploy-read-only",
        agentAddress: head,
        generation: 1,
        reason: "test",
      });

      expect(
        await fs.access(scratch).then(
          () => true,
          () => false,
        ),
      ).toBe(false);
      expect(heldAddresses(router)).toEqual([]);
    } finally {
      for (const dir of readOnly) {
        await fs.chmod(dir, 0o755).catch(() => undefined);
      }
    }
  });

  test("restore re-materializes a source-ref deployment's closure and re-spawns it as source-ref", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-srcref-ok-");
    const head = "run_srcref_ok@example.com";
    const deploymentId = workflowRunRepoIdForAddress(head).id;

    // A well-formed source-ref record: lineage source-ref with a sourceRef pin
    // (source + closure) + approvedWireHash, exactly what the deploy path
    // persists.
    const fakePackageDir = path.join(dataDir, "fake-closure-package");
    // The definition the restored child reports; the record carries its hash.
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- a minimal hand-built live definition stands in for a real closure evaluation and cannot satisfy the full `WorkflowDefinition` nominal type
    const closureDefinition = {
      id: "wf-srcref",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1"],
      steps: {
        "step-1": {
          kind: "step",
          id: "step-1",
          agent: {
            id: "agent-1",
            systemPrompt: "sys",
            capabilities: [],
            toolFactories: [],
            inference: { sources: [] },
          },
        },
      },
    } as unknown as WorkflowDefinition;
    const record: WorkflowRunRecord = {
      version: 1,
      agentAddress: head,
      generation: 1,
      definitionId: "wf-srcref",
      sources: { "step-1": [makeInferenceSource("step-1")] },
      approvedWireHash: registerProjection(
        WorkflowProjectionDefinition.assert(
          projectLiveToInert(closureDefinition),
        ),
      ),
      lineage: "source-ref",
      sourceRef: {
        source: { kind: "registry", registry: "test-registry" },
        closure: { schemaVersion: "1", topLevel: [], entries: [] },
      },
    };
    await writeWorkflowRunRecord(
      recordRuntime,
      dataDir,
      deploymentId,
      record,
      createNoopCredentialCipher(),
    );

    // The source-ref restore arm re-materializes the closure for the child,
    // and never reads an on-disk inert workflow.json. Write a
    // DELIBERATELY-CORRUPT workflow.json to prove the arm never reads it: were
    // the restore path to parse this file it would throw and soft-skip the
    // record, so a successful restore below is proof the closure is the source
    // of truth for the definition on this lineage.
    const workflowJsonPath = path.join(
      dataDir,
      "assets",
      "workflow",
      "wf-srcref",
      "workflow.json",
    );
    await fs.mkdir(path.dirname(workflowJsonPath), { recursive: true });
    await fs.writeFile(workflowJsonPath, "}{ not valid json", "utf8");

    // Stub the closure materializer: record its inputs and return a fake
    // package dir for the child to evaluate.
    const applyCalls: { registry: string; entryCount: number }[] = [];
    const applyStub: NonNullable<
      Parameters<typeof buildMultistepFixture>[0]["applyFrozenWorkflowClosure"]
    > = (args) => {
      if (args.source.kind !== "registry") {
        throw new Error(
          `applyStub expected a registry source, got ${args.source.kind}`,
        );
      }
      applyCalls.push({
        registry: args.source.registry,
        entryCount: args.closure.entries.length,
      });
      return Promise.resolve({
        packageDir: fakePackageDir,
      });
    };

    const spawner = makeReadyDrivingSpawner(9560);
    const freshTransport = createInMemoryTransport();
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: dataDir,
      },
      applyFrozenWorkflowClosure: applyStub,
    });

    const restorePromise = router.restoreWorkflowRuns();
    await spawner.driveReadyFor(0);
    await restorePromise;

    // Re-materialized (the frozen closure fed to the materializer) and spawned.
    expect(applyCalls).toEqual([{ registry: "test-registry", entryCount: 0 }]);
    expect(spawner.spawnCount()).toBe(1);
    expect(isRegistered(freshTransport, head)).toBe(true);
    // The child came back on the source-ref (evaluate-the-closure) load path:
    // the spawn env carries the freshly re-materialized closure package dir, so
    // the child evaluates the pinned code rather than reading a definition off
    // disk. Source-ref is the only lineage now, so the env always carries it.
    const spawnEnv = spawner.envFor(0);
    expect(spawnEnv?.CLOSURE_REF).toBe(fakePackageDir);
  });

  test("restore is a no-op for a deployment already live in this process", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-guard-data-");
    const head = "run_guard@example.com";

    const spawner = makeReadyDrivingSpawner(9600);
    const { router, transport } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const deployPromise = router.deploy(singleStepFrame(head, "wf-guard"));
    await spawner.driveReadyFor(0);
    await deployPromise;
    expect(spawner.spawnCount()).toBe(1);

    // The record is on disk and the address is live in this same process. A
    // restore pass must NOT spawn a second child for an address the core's
    // double-spawn guard already owns (the transition guard the B-reroute
    // follow-up leans on).
    await router.restoreWorkflowRuns();

    expect(spawner.spawnCount()).toBe(1);
    expect(isRegistered(transport, head)).toBe(true);
  });

  test("a deploy of an address held here is refused without orphaning its restore record", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-conflict-data-");
    const head = "run_conflict@example.com";
    const anchorRunId = workflowRunRepoIdForAddress(head).id;

    const spawner = makeReadyDrivingSpawner(9720);
    const { router, transport } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const deployPromise = router.deploy(singleStepFrame(head, "wf-conflict"));
    await spawner.driveReadyFor(0);
    await deployPromise;

    // The refusal fires before any overwrite; without it, deployMultiStep's
    // catch would delete the live deployment's record and release its slug,
    // silently breaking the next restart for a still-running agent. An
    // identical repeat is refused too: an address is deployed once.
    await expect(
      router.deploy(singleStepFrame(head, "wf-conflict")),
    ).rejects.toThrow(/generation 1 is live here/);
    expect(spawner.spawnCount()).toBe(1);
    expect(await recordExists(dataDir, anchorRunId)).toBe(true);
    expect(isRegistered(transport, head)).toBe(true);
  });

  test("refuses a deploy when every active slot is reserved", async () => {
    const dataDir = await createTempBaseDir("sidecar-incarnation-cap-");
    const spawner = makeReadyDrivingSpawner(9790);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
    });
    const held = "run_cap_held@example.com";
    const deployed = router.deploy(singleStepFrame(held, "wf-cap"));
    await spawner.driveReadyFor(0);
    await deployed;

    const error = await router
      .deploy(singleStepFrame("run_cap_other@example.com", "wf-cap"))
      .catch((cause: unknown) => cause);
    expect(error).toBeInstanceOf(DeploymentRejectedError);
    expect(error).toMatchObject({ code: "capacity_full" });
    expect(
      await recordExists(
        dataDir,
        workflowRunRepoIdForAddress("run_cap_other@example.com").id,
      ),
    ).toBe(false);
    expect(spawner.spawnCount()).toBe(1);
    expect(heldAddresses(router)).toEqual([held]);
    const duplicate = await router
      .deploy(singleStepFrame(held, "wf-cap"))
      .catch((cause: unknown) => cause);
    expect(duplicate).not.toBeInstanceOf(DeploymentRejectedError);
    expect(duplicate).toMatchObject({
      message: expect.stringContaining("is live here"),
    });
    expect(
      await recordExists(dataDir, workflowRunRepoIdForAddress(held).id),
    ).toBe(true);
    expect(spawner.spawnCount()).toBe(1);
  });

  function retainCommand(agentAddress: string) {
    return {
      type: "workflow.control",
      requestId: `retain-${agentAddress}`,
      action: "retain",
      agentAddress,
      runId: deriveWorkflowRunId(agentAddress),
      generation: 1,
      reason: "Keep the finished deployment",
    } as const;
  }

  test("zero retained capacity refuses retention without freeing an unremoved copy", async () => {
    const dataDir = await createTempBaseDir("sidecar-no-retention-");
    const spawner = makeReadyDrivingSpawner(14900);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 0,
    });
    const address = "run_no_retention@example.com";
    const deploying = router.deploy(
      singleStepFrame(address, "wf-no-retention"),
    );
    await spawner.driveReadyFor(0);
    await deploying;
    expect(await router.control(retainCommand(address))).toEqual({
      retention: "refused",
      refTips: {},
    });
    expect(
      (
        await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          createNoopCredentialCipher(),
        )
      )[0]?.record,
    ).toMatchObject({
      state: "stopped",
      retention: "refused",
    });
    await expect(
      router.deploy(singleStepFrame("run_next@example.com", "wf-no-retention")),
    ).rejects.toThrow("no active deployment slot");
  });

  test("moves a stopped copy into kept capacity and persists an overflow refusal", async () => {
    const dataDir = await createTempBaseDir("sidecar-kept-capacity-");
    const spawner = makeReadyDrivingSpawner(15000);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
    });
    const first = "run_kept_first@example.com";
    const second = "run_kept_second@example.com";
    const third = "run_kept_third@example.com";
    const deployed = router.deploy(singleStepFrame(first, "wf-kept"));
    await spawner.driveReadyFor(0);
    await deployed;
    expect(await router.control(retainCommand(first))).toEqual({
      retention: "kept",
      refTips: {},
    });
    expect(
      (
        await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          createNoopCredentialCipher(),
        )
      )[0]?.record,
    ).toMatchObject({ state: "stopped", retention: "kept" });
    await expect(
      router.deploy(singleStepFrame(first, "wf-kept")),
    ).rejects.toThrow("is stopped here");

    const next = router.deploy(singleStepFrame(second, "wf-kept"));
    await spawner.driveReadyFor(1);
    await next;
    expect(await router.control(retainCommand(second))).toEqual({
      retention: "refused",
      refTips: {},
    });
    await expect(
      router.deploy(singleStepFrame(third, "wf-kept")),
    ).rejects.toThrow("no active deployment slot");
    if (router.undeploy === undefined) throw new Error("Expected undeploy");
    await router.undeploy({
      type: "agent.undeploy",
      requestId: "remove-kept",
      agentAddress: first,
      generation: 1,
      reason: "test",
    });
    // A retry cannot change an already reported refusal when a slot opens.
    expect(await router.control(retainCommand(second))).toEqual({
      retention: "refused",
      refTips: {},
    });
    const restartedSpawner = makeReadyDrivingSpawner(15010);
    const { router: restarted } = await buildMultistepFixture({
      spawner: restartedSpawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
    });
    await restarted.restoreWorkflowRuns();
    expect(restartedSpawner.spawnCount()).toBe(0);
    expect(await restarted.control(retainCommand(second))).toEqual({
      retention: "refused",
      refTips: {},
    });
  });

  test.each(["kept", "refused"] as const)(
    "a %s retention reports the stopped copy's tips",
    async (retention) => {
      const dataDir = await createTempBaseDir("sidecar-retain-tips-");
      const spawner = makeReadyDrivingSpawner(15950);
      const head = "run_retain_tips@example.com";
      const reads: unknown[] = [];
      const { router } = await buildMultistepFixture({
        spawner: spawner.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxRetainedDeployments: retention === "kept" ? 1 : 0,
        reportDeploymentRefTips: async (incarnation) => {
          reads.push(incarnation);
          return STOPPED_TIPS;
        },
      });
      const deploying = router.deploy(singleStepFrame(head, "wf-tips"));
      await spawner.driveReadyFor(0);
      await deploying;
      expect(await router.control(retainCommand(head))).toEqual({
        retention,
        refTips: STOPPED_TIPS,
      });
      expect(reads).toEqual([{ agentAddress: head, generation: 1 }]);
    },
  );

  test("a retain whose copy is removed while its tips are read is not confirmed", async () => {
    const dataDir = await createTempBaseDir("sidecar-retain-removed-");
    const spawner = makeReadyDrivingSpawner(15960);
    const head = "run_retain_removed@example.com";
    const tips = Promise.withResolvers<typeof STOPPED_TIPS>();
    let reads = 0;
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips: () => {
        reads++;
        return tips.promise;
      },
    });
    const deploying = router.deploy(singleStepFrame(head, "wf-removed"));
    await spawner.driveReadyFor(0);
    await deploying;
    const undeploy = router.undeploy;
    if (undeploy === undefined) throw new Error("router.undeploy is undefined");

    const retaining = router.control(retainCommand(head));
    await waitUntil(() => reads === 1);
    const removing = undeploy({
      type: "agent.undeploy",
      requestId: "remove-while-retaining",
      agentAddress: head,
      generation: 1,
      reason: "test",
    });
    tips.resolve(STOPPED_TIPS);
    await expect(retaining).rejects.toThrow(
      "Deployment retention was not confirmed",
    );
    await removing;
  });

  test("retention of live, kept, and restored copies answers without tips it cannot read", async () => {
    const dataDir = await createTempBaseDir("sidecar-retain-history-");
    const spawner = makeReadyDrivingSpawner(15900);
    const head = "run_retain_history@example.com";
    let reads = 0;
    const reportDeploymentRefTips = async () => {
      reads++;
      throw new Error("Post-terminal history is unavailable");
    };
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips,
    });
    const deploying = router.deploy(singleStepFrame(head, "wf-history"));
    await spawner.driveReadyFor(0);
    await deploying;
    expect(await router.control(retainCommand(head))).toEqual({
      retention: "kept",
    });
    expect(await router.control(retainCommand(head))).toEqual({
      retention: "kept",
    });
    const { router: restarted } = await buildMultistepFixture({
      spawner: () => {
        throw new Error("A retained copy must not spawn");
      },
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips,
    });
    await restarted.restoreWorkflowRuns();
    expect(await restarted.control(retainCommand(head))).toEqual({
      retention: "kept",
    });
    expect(reads).toBe(3);
  });

  test("concurrent retain requests cannot take the same final kept slot", async () => {
    const dataDir = await createTempBaseDir("sidecar-concurrent-retention-");
    const spawner = makeReadyDrivingSpawner(15100);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 2,
      maxRetainedDeployments: 1,
    });
    const heads = ["run_retain_a@example.com", "run_retain_b@example.com"];
    for (const [index, head] of heads.entries()) {
      const deployed = router.deploy(singleStepFrame(head, "wf-retain"));
      await spawner.driveReadyFor(index);
      await deployed;
    }
    const outcomes = await Promise.all(
      heads.map((head) => router.control(retainCommand(head))),
    );
    expect(outcomes.map((outcome) => outcome.retention).sort()).toEqual([
      "kept",
      "refused",
    ]);
    const records = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      createNoopCredentialCipher(),
    );
    expect(records.map(({ record }) => record.retention).sort()).toEqual([
      "kept",
      "refused",
    ]);
  });

  test("a retain that waited on a stop does not overwrite a concurrent undeploy's tearing-down mark", async () => {
    const dataDir = await createTempBaseDir("retain-undeploy-race-");
    const spawner = makeReadyDrivingSpawner(16100);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      deleteAgentDir: async () => {
        throw new Error("agent directory removal failed");
      },
    });
    const head = "run_retain_race@example.com";
    const deployed = router.deploy(singleStepFrame(head, "wf-retain-race"));
    await spawner.driveReadyFor(0);
    await deployed;
    if (router.control === undefined || router.undeploy === undefined)
      throw new Error("Expected control and undeploy");
    const stop = router.control({
      ...retainCommand(head),
      requestId: "stop-first",
      action: "stop",
    });
    const retain = router.control(retainCommand(head));
    const undeploy = router.undeploy({
      type: "agent.undeploy",
      requestId: "release",
      agentAddress: head,
      generation: 2,
      reason: "release",
    });
    const settled = await Promise.allSettled([stop, retain, undeploy]);
    expect(settled.map((result) => result.status)).toEqual([
      "fulfilled",
      "rejected",
      "rejected",
    ]);
    for (const action of ["cancel", "stop", "retain"] as const) {
      await expect(
        router.control({ ...retainCommand(head), action }),
      ).rejects.toThrow("being removed");
    }
    expect(router.incarnations()).toEqual([
      { address: head, generation: 1, state: "tearing-down" },
    ]);
    const records = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      createNoopCredentialCipher(),
    );
    expect(records[0]?.record.state).toBe("tearing-down");
    expect(records[0]?.record.retention).toBeUndefined();
  });

  test("a retain committed during undeploy counts the same capacity before and after restart", async () => {
    const dataDir = await createTempBaseDir("retain-write-undeploy-");
    const spawner = makeReadyDrivingSpawner(19100);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
      deleteAgentDir: async () => {
        throw new Error("agent directory removal failed");
      },
    });
    const head = "run_retain_write_race@example.com";
    const deployed = router.deploy(singleStepFrame(head, "wf-retain-race"));
    await spawner.driveReadyFor(0);
    await deployed;
    const renamed = Promise.withResolvers<undefined>();
    const finishWrite = Promise.withResolvers<undefined>();
    const rename = fs.rename;
    let intercepted = false;
    const spy = spyOn(fs, "rename").mockImplementation(async (from, to) => {
      await rename(from, to);
      if (!intercepted && String(to).endsWith("deployment.json")) {
        intercepted = true;
        renamed.resolve(undefined);
        await finishWrite.promise;
      }
    });
    try {
      const retain = router.control(retainCommand(head));
      await renamed.promise;
      if (router.undeploy === undefined) throw new Error("Expected undeploy");
      const undeploy = router.undeploy({
        type: "agent.undeploy",
        requestId: "release",
        agentAddress: head,
        generation: 1,
        reason: "release",
      });
      finishWrite.resolve(undefined);
      const settled = await Promise.allSettled([retain, undeploy]);
      expect(settled.map((result) => result.status)).toEqual([
        "rejected",
        "rejected",
      ]);
    } finally {
      finishWrite.resolve(undefined);
      spy.mockRestore();
    }
    const records = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      createNoopCredentialCipher(),
    );
    expect(records[0]?.record).toMatchObject({
      state: "tearing-down",
      retention: "kept",
    });
    expect(router.incarnations()).toEqual([
      {
        address: head,
        generation: 1,
        state: "tearing-down",
        retention: "kept",
      },
    ]);
    const { router: restarted } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(19110).spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
    });
    await restarted.restoreWorkflowRuns();
    expect(restarted.incarnations()).toEqual(router.incarnations());

    // The persisted kept copy holds only a retained slot. A new live copy fits,
    // but retaining it must refuse rather than exceed the retained limit.
    const nextHead = "run_after_retain_race@example.com";
    const next = router.deploy(singleStepFrame(nextHead, "wf-retain-race"));
    await spawner.driveReadyFor(1);
    await next;
    expect((await router.control(retainCommand(nextHead))).retention).toBe(
      "refused",
    );
  });

  test("undeploy completes even when the stop it waited for fails to persist", async () => {
    const dataDir = await createTempBaseDir("sidecar-stop-cleanup-");
    const spawner = makeReadyDrivingSpawner(16110);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const head = "run_stop_cleanup@example.com";
    const deployed = router.deploy(singleStepFrame(head, "wf-cleanup"));
    await spawner.driveReadyFor(0);
    await deployed;
    const recordDir = path.join(
      dataDir,
      "workflow-runs",
      workflowRunRepoIdForAddress(head).id,
    );
    const syncing = Promise.withResolvers<undefined>();
    const failSync = Promise.withResolvers<undefined>();
    const open = fs.open;
    let intercepted = false;
    const spy = spyOn(fs, "open").mockImplementation(
      async (target, flags, mode) => {
        const handle = await open(target, flags, mode);
        if (target === recordDir && !intercepted) {
          intercepted = true;
          spyOn(handle, "sync").mockImplementation(async () => {
            syncing.resolve(undefined);
            await failSync.promise;
            throw new Error("stop marker sync failed");
          });
        }
        return handle;
      },
    );
    try {
      const stopping = router
        .control({ ...retainCommand(head), action: "stop" })
        .catch((error: unknown) => error);
      await syncing.promise;
      if (router.undeploy === undefined) throw new Error("Expected undeploy");
      const removing = router.undeploy({
        type: "agent.undeploy",
        requestId: "remove",
        agentAddress: head,
        generation: 2,
        reason: "release",
      });
      failSync.resolve(undefined);
      expect(await stopping).toBeInstanceOf(Error);
      await removing;
      expect(router.incarnations()).toEqual([]);
      expect(
        await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          createNoopCredentialCipher(),
        ),
      ).toEqual([]);
    } finally {
      failSync.resolve(undefined);
      spy.mockRestore();
    }
  });

  test("failed retention persistence cannot free the active slot", async () => {
    const dataDir = await createTempBaseDir("sidecar-retention-persist-");
    const spawner = makeReadyDrivingSpawner(15200);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 2,
      maxRetainedDeployments: 1,
    });
    const head = "run_retain_persist@example.com";
    const deployed = router.deploy(singleStepFrame(head, "wf-retain"));
    await spawner.driveReadyFor(0);
    await deployed;
    const second = "run_retain_other@example.com";
    const other = router.deploy(singleStepFrame(second, "wf-retain"));
    await spawner.driveReadyFor(1);
    await other;
    const recordFile = path.join(
      dataDir,
      "workflow-runs",
      workflowRunRepoIdForAddress(head).id,
      "deployment.json",
    );
    const record = await fs.readFile(recordFile);
    await fs.rm(recordFile);
    await expect(router.control(retainCommand(head))).rejects.toThrow(
      "retention record is missing",
    );
    expect(router.incarnations()).toEqual([
      { address: head, generation: 1, state: "stopped" },
      { address: second, generation: 1, state: "live" },
    ]);
    await expect(
      router.deploy(singleStepFrame("run_other@example.com", "wf-retain")),
    ).rejects.toThrow("no active deployment slot");
    expect(await router.control(retainCommand(second))).toEqual({
      retention: "kept",
      refTips: {},
    });
    await fs.writeFile(recordFile, record);
    expect(await router.control(retainCommand(head))).toEqual({
      retention: "refused",
      refTips: {},
    });
  });

  test("restart restores all active copies even when kept records sort first", async () => {
    const dataDir = await createTempBaseDir("sidecar-two-pool-restore-");
    const kept = "run_a_kept@example.com";
    const active = "run_z_active@example.com";
    const first = makeReadyDrivingSpawner(15300);
    const { router } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
    });
    const firstDeploy = router.deploy(singleStepFrame(kept, "wf-retain"));
    await first.driveReadyFor(0);
    await firstDeploy;
    await router.control(retainCommand(kept));
    const secondDeploy = router.deploy(singleStepFrame(active, "wf-retain"));
    await first.driveReadyFor(1);
    await secondDeploy;
    const second = makeReadyDrivingSpawner(15310);
    const { router: restarted } = await buildMultistepFixture({
      spawner: second.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
    });
    const restoring = restarted.restoreWorkflowRuns();
    await second.driveReadyFor(0);
    await restoring;
    expect(second.spawnCount()).toBe(1);
    expect(restarted.incarnations()).toEqual([
      { address: kept, generation: 1, state: "stopped", retention: "kept" },
      { address: active, generation: 1, state: "live" },
    ]);
  });

  test.each(["active", "kept"] as const)(
    "boot reports counts and restores nothing when the %s pool exceeds its limit",
    async (pool) => {
      const dataDir = await createTempBaseDir("sidecar-boot-capacity-");
      const spawner = makeReadyDrivingSpawner(15920);
      const { router } = await buildMultistepFixture({
        spawner: spawner.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: 2,
        maxRetainedDeployments: 2,
      });
      for (const index of [0, 1]) {
        const head = `run_boot_capacity_${String(index)}@example.com`;
        const deploying = router.deploy(singleStepFrame(head, "wf-capacity"));
        await spawner.driveReadyFor(index);
        await deploying;
        if (pool === "kept") await router.control(retainCommand(head));
      }
      const next = makeReadyDrivingSpawner(15930);
      const { router: restarted } = await buildMultistepFixture({
        spawner: next.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: pool === "active" ? 1 : 2,
        maxRetainedDeployments: pool === "kept" ? 1 : 2,
      });
      await expect(restarted.restoreWorkflowRuns()).rejects.toThrow(
        pool === "active"
          ? "2 active records (limit 1), 0 kept records (limit 2)"
          : "0 active records (limit 2), 2 kept records (limit 1)",
      );
      expect(next.spawnCount()).toBe(0);
      expect(restarted.incarnations()).toEqual([]);
      expect(
        await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          createNoopCredentialCipher(),
        ),
      ).toHaveLength(2);
    },
  );

  test.each(["write", "directory sync"] as const)(
    "a failed teardown mark %s stops the child and preserves local state until retry",
    async (failure) => {
      const dataDir = await createTempBaseDir("sidecar-teardown-mark-");
      const head = "run_teardown_mark@example.com";
      const runId = workflowRunRepoIdForAddress(head).id;
      const recordDir = path.join(dataDir, "workflow-runs", runId);
      const recordFile = path.join(recordDir, "deployment.json");
      const agentDir = path.join(dataDir, "agent-directory");
      const spawner = makeReadyDrivingSpawner(15410);
      let stopped = false;
      const { router, transport } = await buildMultistepFixture({
        spawner: (args) => {
          const child = spawner.spawner(args);
          return {
            ...child,
            kill: () => {
              stopped = true;
              child.kill();
            },
          };
        },
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: 1,
        deleteAgentDir: async () => {
          expect(stopped).toBe(true);
          await fs.rm(agentDir, { recursive: true, force: true });
        },
      });
      const deploying = router.deploy(singleStepFrame(head, "wf-mark"));
      await spawner.driveReadyFor(0);
      await deploying;
      const stateDirs = [
        agentDir,
        path.join(dataDir, "workflow-step-state", runId),
        path.join(dataDir, "workflow-definition-closures", runId),
        path.join(dataDir, "workflow-definition-sources", runId),
        path.join(dataDir, "workflow-definition-source-gits", runId),
        conversationStateRoot(path, dataDir, runId),
        recordDir,
      ];
      for (const dir of stateDirs) {
        await fs.mkdir(dir, { recursive: true });
        await fs.writeFile(path.join(dir, "preserved"), "deployment state");
      }
      const open = fs.open;
      const error = new Error(`teardown mark ${failure} failed`);
      const spy = spyOn(fs, "open").mockImplementation(
        async (target, flags, mode) => {
          if (
            failure === "write" &&
            String(target).startsWith(`${recordFile}.tmp.`)
          )
            throw error;
          const handle = await open(target, flags, mode);
          if (failure === "directory sync" && target === recordDir)
            spyOn(handle, "sync").mockRejectedValue(error);
          return handle;
        },
      );
      const frame = {
        type: "agent.undeploy",
        requestId: "failed-teardown-mark",
        agentAddress: head,
        generation: 1,
        reason: "test",
      } as const;
      if (router.undeploy === undefined) throw new Error("Expected undeploy");
      try {
        // A sync failure after the rename reports the record as replaced.
        await expect(router.undeploy(frame)).rejects.toThrow(
          new RegExp(`marking its record failed: (.*: )?${error.message}$`),
        );
        expect(stopped).toBe(true);
        expect(isRegistered(transport, head)).toBe(false);
        expect(router.incarnations()).toEqual([
          { address: head, generation: 1, state: "tearing-down" },
        ]);
        for (const dir of stateDirs) {
          expect(await fs.readFile(path.join(dir, "preserved"), "utf8")).toBe(
            "deployment state",
          );
        }
        const record = WorkflowRunRecord.assert(
          JSON.parse(await fs.readFile(recordFile, "utf8")),
        );
        expect(record.state).toBe(
          failure === "directory sync" ? "tearing-down" : undefined,
        );
        await expect(
          router.deploy(singleStepFrame("run_next@example.com", "wf-mark")),
        ).rejects.toThrow("no active deployment slot");
      } finally {
        spy.mockRestore();
      }
      await router.undeploy(frame);
      for (const dir of stateDirs) {
        await expect(fs.stat(dir)).rejects.toMatchObject({ code: "ENOENT" });
      }
      expect(router.incarnations()).toEqual([]);
    },
  );

  test("a failed state-tree sync preserves the teardown record across restart", async () => {
    const dataDir = await createTempBaseDir("sidecar-state-tree-sync-");
    const head = "run_state_sync@example.com";
    const runId = workflowRunRepoIdForAddress(head).id;
    const spawner = makeReadyDrivingSpawner(15420);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
    });
    const deploying = router.deploy(singleStepFrame(head, "wf-sync"));
    await spawner.driveReadyFor(0);
    await deploying;
    const parent = path.join(dataDir, "workflow-step-state");
    const scratch = path.join(parent, runId);
    await fs.mkdir(scratch, { recursive: true });
    await fs.writeFile(path.join(scratch, "leftover"), "state");
    const open = fs.open;
    const spy = spyOn(fs, "open").mockImplementation(
      async (target, flags, mode) => {
        const handle = await open(target, flags, mode);
        if (target === parent)
          spyOn(handle, "sync").mockRejectedValue(
            new Error("state-tree sync failed"),
          );
        return handle;
      },
    );
    const frame = {
      type: "agent.undeploy",
      requestId: "durable-state-remove",
      agentAddress: head,
      generation: 1,
      reason: "test",
    } as const;
    if (router.undeploy === undefined) throw new Error("Expected undeploy");
    try {
      await expect(router.undeploy(frame)).rejects.toThrow(
        "state-tree sync failed",
      );
      await expect(fs.stat(scratch)).rejects.toThrow();
      expect(router.incarnations()).toEqual([
        { address: head, generation: 1, state: "tearing-down" },
      ]);
      expect(
        await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          createNoopCredentialCipher(),
        ),
      ).toHaveLength(1);
      await expect(
        router.deploy(singleStepFrame("run_next@example.com", "wf-sync")),
      ).rejects.toThrow("no active deployment slot");
    } finally {
      spy.mockRestore();
    }
    const next = makeReadyDrivingSpawner(15430);
    const { router: restarted } = await buildMultistepFixture({
      spawner: next.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
    });
    await restarted.restoreWorkflowRuns();
    expect(next.spawnCount()).toBe(0);
    expect(restarted.incarnations()).toEqual([
      { address: head, generation: 1, state: "tearing-down" },
    ]);
    if (restarted.undeploy === undefined) throw new Error("Expected undeploy");
    await restarted.undeploy(frame);
    expect(restarted.incarnations()).toEqual([]);
    expect(
      await scanWorkflowRunRecords(
        recordRuntime,
        dataDir,
        createNoopCredentialCipher(),
      ),
    ).toEqual([]);
  });

  test("a failed removal sync keeps the kept slot reserved until retry succeeds", async () => {
    const dataDir = await createTempBaseDir("sidecar-removal-sync-");
    const spawner = makeReadyDrivingSpawner(15400);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      maxActiveDeployments: 1,
      maxRetainedDeployments: 1,
    });
    const kept = "run_removal_kept@example.com";
    const active = "run_removal_active@example.com";
    const deployed = router.deploy(singleStepFrame(kept, "wf-sync"));
    await spawner.driveReadyFor(0);
    await deployed;
    await router.control(retainCommand(kept));
    const next = router.deploy(singleStepFrame(active, "wf-sync"));
    await spawner.driveReadyFor(1);
    await next;
    const open = fs.open;
    const spy = spyOn(fs, "open").mockImplementation(
      async (target, flags, mode) => {
        const handle = await open(target, flags, mode);
        if (target === path.join(dataDir, "workflow-runs"))
          spyOn(handle, "sync").mockRejectedValue(
            new Error("directory sync failed"),
          );
        return handle;
      },
    );
    const undeploy = {
      type: "agent.undeploy",
      requestId: "durable-remove",
      agentAddress: kept,
      generation: 1,
      reason: "test",
    } as const;
    if (router.undeploy === undefined) throw new Error("Expected undeploy");
    try {
      await expect(router.undeploy(undeploy)).rejects.toThrow(
        "directory sync failed",
      );
      expect(router.incarnations()).toContainEqual({
        address: kept,
        generation: 1,
        state: "tearing-down",
        retention: "kept",
      });
      expect(await router.control(retainCommand(active))).toEqual({
        retention: "refused",
        refTips: {},
      });
    } finally {
      spy.mockRestore();
    }
    await router.undeploy(undeploy);
    expect(router.incarnations()).toEqual([
      {
        address: active,
        generation: 1,
        state: "stopped",
        retention: "refused",
      },
    ]);
  });

  test.each(["retain", "undeploy"])(
    "an uncertain retained reservation is resolved by %s",
    async (recovery) => {
      const dataDir = await createTempBaseDir("sidecar-retention-sync-");
      const spawner = makeReadyDrivingSpawner(15500);
      const { router } = await buildMultistepFixture({
        spawner: spawner.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: 2,
        maxRetainedDeployments: 1,
      });
      const first = "run_sync_first@example.com";
      const second = "run_sync_second@example.com";
      for (const [index, head] of [first, second].entries()) {
        const deployed = router.deploy(singleStepFrame(head, "wf-sync"));
        await spawner.driveReadyFor(index);
        await deployed;
      }
      const recordDir = path.join(
        dataDir,
        "workflow-runs",
        workflowRunRepoIdForAddress(first).id,
      );
      const open = fs.open;
      const spy = spyOn(fs, "open").mockImplementation(
        async (target, flags, mode) => {
          const handle = await open(target, flags, mode);
          if (target === recordDir)
            spyOn(handle, "sync").mockRejectedValue(
              new Error("retention sync failed"),
            );
          return handle;
        },
      );
      try {
        await expect(router.control(retainCommand(first))).rejects.toThrow(
          "retention sync failed",
        );
        expect(
          JSON.parse(
            await fs.readFile(path.join(recordDir, "deployment.json"), "utf8"),
          ),
        ).toMatchObject({ retention: "kept" });
        expect(router.incarnations()).toContainEqual({
          address: first,
          generation: 1,
          state: "stopped",
        });
        // A later missing-record result must not discard the earlier uncertain reservation.
        const recordFile = path.join(recordDir, "deployment.json");
        const record = await fs.readFile(recordFile);
        await fs.rm(recordFile);
        await expect(router.control(retainCommand(first))).rejects.toThrow(
          "retention record is missing",
        );
        await fs.writeFile(recordFile, record);
        expect(await router.control(retainCommand(second))).toEqual({
          retention: "refused",
          refTips: {},
        });
      } finally {
        spy.mockRestore();
      }
      if (recovery === "undeploy") {
        if (router.undeploy === undefined) throw new Error("Expected undeploy");
        await router.undeploy({
          type: "agent.undeploy",
          requestId: "remove-uncertain-retention",
          agentAddress: first,
          generation: 1,
          reason: "test",
        });
        const third = "run_after_uncertain_retention@example.com";
        const deployed = router.deploy(singleStepFrame(third, "wf-sync"));
        await spawner.driveReadyFor(2);
        await deployed;
        expect(await router.control(retainCommand(third))).toEqual({
          retention: "kept",
          refTips: {},
        });
        expect(
          router.incarnations().some(({ address }) => address === first),
        ).toBe(false);
        return;
      }
      expect(await router.control(retainCommand(first))).toEqual({
        retention: "kept",
        refTips: {},
      });
      expect(
        (
          await scanWorkflowRunRecords(
            recordRuntime,
            dataDir,
            createNoopCredentialCipher(),
          )
        ).filter(({ record }) => record.retention === "kept"),
      ).toHaveLength(1);
    },
  );

  test.each([
    new Error("injected spawn failure"),
    new Error(""),
    new AggregateError([]),
  ])(
    "failed initialization (%s) keeps a valid stopped record and its slot until removal",
    async (cause) => {
      const dataDir = await createTempBaseDir("sidecar-failed-record-cleanup-");
      const head = "run_failed_record@example.com";
      const recordFile = path.join(
        dataDir,
        "workflow-runs",
        workflowRunRepoIdForAddress(head).id,
        "deployment.json",
      );
      // The deploy fails after its child came up and its record was written:
      // the mail route registration that follows the spawn throws.
      const spawner = makeReadyDrivingSpawner(15700);
      const { router } = await buildMultistepFixture({
        spawner: spawner.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: 1,
        multistepMailRouter: {
          ...createMultistepMailRouter(),
          register: () => {
            throw cause;
          },
        },
      });
      const unlink = fs.unlink;
      const spy = spyOn(fs, "unlink").mockImplementation(async (target) => {
        if (target === recordFile) throw new Error("record cleanup failed");
        return unlink(target);
      });
      try {
        const deploying = router.deploy(singleStepFrame(head, "wf-failure"));
        await spawner.driveReadyFor(0);
        await expect(deploying).rejects.toBe(cause);
        const incarnations = router.incarnations();
        expect(incarnations).toEqual([
          {
            address: head,
            generation: 1,
            state: "stopped",
            error:
              cause.message || "Deployment failed without an error message",
          },
        ]);
        expect(HostedIncarnation(incarnations[0]) instanceof type.errors).toBe(
          false,
        );
        await expect(
          router.deploy(
            singleStepFrame("run_another@example.com", "wf-failure"),
          ),
        ).rejects.toThrow("no active deployment slot");
        expect(
          await recordExists(dataDir, workflowRunRepoIdForAddress(head).id),
        ).toBe(true);
        const records = await scanWorkflowRunRecords(
          recordRuntime,
          dataDir,
          createNoopCredentialCipher(),
        );
        expect(records).toHaveLength(1);
        expect(records[0]?.record).toMatchObject({
          state: "stopped",
          error: incarnations[0]?.error,
        });
        const restartedSpawner = makeReadyDrivingSpawner(15600);
        const { router: restarted } = await buildMultistepFixture({
          spawner: restartedSpawner.spawner,
          transport: createInMemoryTransport(),
          multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        });
        await restarted.restoreWorkflowRuns();
        expect(restartedSpawner.spawnCount()).toBe(0);
        expect(restarted.incarnations()).toEqual(incarnations);
      } finally {
        spy.mockRestore();
      }
      if (router.undeploy === undefined) throw new Error("Expected undeploy");
      await router.undeploy({
        type: "agent.undeploy",
        requestId: "cleanup-failed-record",
        agentAddress: head,
        generation: 1,
        reason: "test",
      });
      expect(router.incarnations()).toEqual([]);
    },
  );

  test("a deploy writes its run record only once its child reported", async () => {
    const dataDir = await createTempBaseDir("sidecar-record-after-report-");
    const head = "run_record_after_report@example.com";
    const spawner = makeReadyDrivingSpawner(15800);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deploying = router.deploy(
      singleStepFrame(head, "wf-record-after-report"),
    );
    await spawner.awaitSpawnCount(1);
    // Until the child reports its definition, a restart finds nothing to
    // re-drive.
    expect(
      await recordExists(dataDir, workflowRunRepoIdForAddress(head).id),
    ).toBe(false);

    await spawner.driveReadyFor(0);
    await deploying;
    expect(
      await recordExists(dataDir, workflowRunRepoIdForAddress(head).id),
    ).toBe(true);
  });

  test("restore holds a deployment its record marks stopped or tearing down without spawning it", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-marked-");
    const stoppedHead = "run_marked_stopped@example.com";
    const tearingHead = "run_marked_tearing@example.com";
    const first = makeReadyDrivingSpawner(12000);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    for (const [index, head] of [stoppedHead, tearingHead].entries()) {
      const deployed = routerA.deploy(singleStepFrame(head, "wf-marked"));
      await first.driveReadyFor(index);
      await deployed;
    }
    await markWorkflowRunRecord(
      recordRuntime,
      dataDir,
      workflowRunRepoIdForAddress(stoppedHead).id,
      {
        state: "stopped",
        error: "The child ended itself",
      },
    );
    await markWorkflowRunRecord(
      recordRuntime,
      dataDir,
      workflowRunRepoIdForAddress(tearingHead).id,
      {
        state: "tearing-down",
      },
    );

    const reports: unknown[] = [];
    const second = makeReadyDrivingSpawner(12100);
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips: async () => STOPPED_TIPS,
      publishDeploymentStopped: (report) => {
        reports.push(report);
      },
    });
    await routerB.restoreWorkflowRuns();

    expect(second.spawnCount()).toBe(0);
    expect(
      routerB.incarnations().sort((a, b) => a.address.localeCompare(b.address)),
    ).toEqual([
      {
        address: stoppedHead,
        generation: 1,
        state: "stopped",
        error: "The child ended itself",
      },
      { address: tearingHead, generation: 1, state: "tearing-down" },
    ]);
    // Only the deployment that stopped on its own is reported to the Hub.
    routerB.reportStoppedDeployments();
    await waitUntil(() => reports.length > 0);
    expect(reports).toEqual([
      {
        agentAddress: stoppedHead,
        generation: 1,
        error: "The child ended itself",
        refTips: STOPPED_TIPS,
      },
    ]);
  });

  test.each(["kept", "refused"] as const)(
    "does not replay a stopped error after restoring retention: %s",
    async (retention) => {
      const dataDir = await createTempBaseDir("sidecar-retained-report-");
      const head = "run_retained_report@example.com";
      const first = makeReadyDrivingSpawner(19000);
      const { router } = await buildMultistepFixture({
        spawner: first.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      });
      const deployed = router.deploy(
        singleStepFrame(head, "wf-retained-report"),
      );
      await first.driveReadyFor(0);
      await deployed;
      const error = "The child ended itself";
      await markWorkflowRunRecord(
        recordRuntime,
        dataDir,
        workflowRunRepoIdForAddress(head).id,
        {
          state: "stopped",
          error,
          retention,
        },
      );
      let reads = 0;
      const { router: restarted } = await buildMultistepFixture({
        spawner: makeReadyDrivingSpawner(19100).spawner,
        transport: createInMemoryTransport(),
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        reportDeploymentRefTips: async () => {
          reads++;
          return STOPPED_TIPS;
        },
      });
      await restarted.restoreWorkflowRuns();
      restarted.reportStoppedDeployments();
      restarted.reportStoppedDeployments();
      expect(reads).toBe(0);
      expect(restarted.incarnations()).toEqual([
        { address: head, generation: 1, state: "stopped", retention, error },
      ]);
    },
  );

  test("cuts a stop reason longer than the Hub accepts to the bound it reports", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-long-error-");
    const head = "run_long_error@example.com";
    const first = makeReadyDrivingSpawner(12200);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployed = routerA.deploy(singleStepFrame(head, "wf-long-error"));
    await first.driveReadyFor(0);
    await deployed;
    await markWorkflowRunRecord(
      recordRuntime,
      dataDir,
      workflowRunRepoIdForAddress(head).id,
      {
        state: "stopped",
        error: "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH + 100),
      },
    );

    const reports: DeploymentStoppedFrame[] = [];
    const { router: routerB } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(12250).spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips: async () => STOPPED_TIPS,
      publishDeploymentStopped: (report) => {
        reports.push({ type: "deployment.stopped", ...report });
      },
    });
    await routerB.restoreWorkflowRuns();
    routerB.reportStoppedDeployments();
    await waitUntil(() => reports.length > 0);

    const [incarnation] = routerB.incarnations();
    expect(incarnation?.error).toHaveLength(MAX_DEPLOYMENT_ERROR_LENGTH);
    expect(incarnation?.error?.endsWith("...")).toBe(true);
    expect(HostedIncarnation(incarnation) instanceof type.errors).toBe(false);
    expect(reports[0]?.error).toBe(incarnation?.error);
    expect(DeploymentStoppedFrame(reports[0]) instanceof type.errors).toBe(
      false,
    );
  });

  test("cuts a stop reason before a character it would split", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-split-error-");
    const head = "run_split_error@example.com";
    const first = makeReadyDrivingSpawner(12210);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployed = routerA.deploy(singleStepFrame(head, "wf-split-error"));
    await first.driveReadyFor(0);
    await deployed;
    // The bound falls between the two code units of the emoji.
    const kept = "x".repeat(MAX_DEPLOYMENT_ERROR_LENGTH - 4);
    await markWorkflowRunRecord(
      recordRuntime,
      dataDir,
      workflowRunRepoIdForAddress(head).id,
      {
        state: "stopped",
        error: `${kept}\u{1F600}${"x".repeat(100)}`,
      },
    );

    const { router: routerB } = await buildMultistepFixture({
      spawner: makeReadyDrivingSpawner(12260).spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    await routerB.restoreWorkflowRuns();

    const [incarnation] = routerB.incarnations();
    expect(incarnation?.error).toBe(`${kept}...`);
  });

  test("keeps an agent-directory cleanup failure recoverable across a restart", async () => {
    const dataDir = await createTempBaseDir("sidecar-undeploy-agent-dir-");
    const head = "run_agent_cleanup@example.com";
    const runId = workflowRunRepoIdForAddress(head).id;
    const agentDir = path.join(dataDir, "agent-directory");
    await fs.mkdir(agentDir);
    await fs.writeFile(path.join(agentDir, "key"), "deployment key");
    const first = makeReadyDrivingSpawner(12270);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      deleteAgentDir: async () => {
        throw new Error("EACCES: agent directory could not be removed");
      },
    });
    const deployed = routerA.deploy(singleStepFrame(head, "wf-agent-cleanup"));
    await first.driveReadyFor(0);
    await deployed;
    const frame = {
      type: "agent.undeploy",
      requestId: "undeploy-agent-cleanup",
      agentAddress: head,
      generation: 1,
      reason: "test",
    } as const;
    if (routerA.undeploy === undefined)
      throw new Error("router.undeploy is undefined");
    await expect(routerA.undeploy(frame)).rejects.toThrow(
      "deleting its agent directory failed: EACCES",
    );
    expect(await recordExists(dataDir, runId)).toBe(true);
    expect(routerA.incarnations()).toEqual([
      { address: head, generation: 1, state: "tearing-down" },
    ]);

    const second = makeReadyDrivingSpawner(12280);
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      deleteAgentDir: async (address) => {
        expect(address).toBe(head);
        expect(await recordExists(dataDir, runId)).toBe(true);
        await fs.rm(agentDir, { recursive: true });
      },
    });
    await routerB.restoreWorkflowRuns();
    expect(second.spawnCount()).toBe(0);
    expect(routerB.incarnations()).toEqual([
      { address: head, generation: 1, state: "tearing-down" },
    ]);
    if (routerB.undeploy === undefined)
      throw new Error("router.undeploy is undefined");
    await routerB.undeploy(frame);
    expect(await recordExists(dataDir, runId)).toBe(false);
    await expect(fs.stat(agentDir)).rejects.toMatchObject({ code: "ENOENT" });
    expect(routerB.incarnations()).toEqual([]);
  });

  test.each(["undeploy", "kept", "refused", "retention failed"] as const)(
    "stopped reports recheck ownership after %s during their history read",
    async (outcome) => {
      const dataDir = await createTempBaseDir("sidecar-unrestored-report-");
      const removed = "run_pending_a@example.com";
      const kept = "run_pending_b@example.com";
      const first = makeReadyDrivingSpawner(12430);
      const { router: routerA } = await buildMultistepFixture({
        spawner: first.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      });
      for (const [index, head] of [removed, kept].entries()) {
        const deployed = routerA.deploy(
          singleStepFrame(head, "wf-pending-report"),
        );
        await first.driveReadyFor(index);
        await deployed;
      }

      for (const head of [removed, kept]) {
        await markWorkflowRunRecord(
          recordRuntime,
          dataDir,
          workflowRunRepoIdForAddress(head).id,
          {
            state: "stopped",
            error: "test workflow stopped",
          },
        );
      }

      const tips = Promise.withResolvers<typeof STOPPED_TIPS>();
      const lastReported = Promise.withResolvers<undefined>();
      const reports: unknown[] = [];
      const reads: string[] = [];
      const second = makeReadyDrivingSpawner(12440);
      const { router: routerB } = await buildMultistepFixture({
        spawner: second.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxRetainedDeployments: outcome === "refused" ? 0 : 1,
        reportDeploymentRefTips: ({ agentAddress }) => {
          reads.push(agentAddress);
          return tips.promise;
        },
        publishDeploymentStopped: (report) => {
          reports.push(report);
          if (report.agentAddress === kept) lastReported.resolve(undefined);
        },
      });
      await routerB.restoreWorkflowRuns();
      const undeploy = routerB.undeploy;
      if (undeploy === undefined)
        throw new Error("router.undeploy is undefined");
      routerB.reportStoppedDeployments();
      let retained: Promise<unknown> | undefined;
      try {
        expect(reads).toEqual([removed, kept]);
        if (outcome === "undeploy") {
          await undeploy({
            type: "agent.undeploy",
            requestId: "remove-before-report",
            agentAddress: removed,
            generation: 1,
            reason: "test",
          });
        } else if (outcome === "retention failed") {
          const recordDir = path.join(
            dataDir,
            "workflow-runs",
            workflowRunRepoIdForAddress(removed).id,
          );
          const open = fs.open;
          const spy = spyOn(fs, "open").mockImplementation(
            async (target, flags, mode) => {
              const handle = await open(target, flags, mode);
              if (target === recordDir)
                spyOn(handle, "sync").mockRejectedValue(
                  new Error("Retention sync failed"),
                );
              return handle;
            },
          );
          try {
            await expect(
              routerB.control(retainCommand(removed)),
            ).rejects.toThrow("Retention sync failed");
          } finally {
            spy.mockRestore();
          }
        } else {
          // The retention is decided before its answer reads the tips, which
          // wait on the same promise as the stopped reports.
          retained = routerB.control(retainCommand(removed));
          await waitUntil(() => reads.length === 3);
          expect(reads).toEqual([removed, kept, removed]);
        }
      } finally {
        // Both reports await this promise in inventory order. The second report
        // signals that the first report's publication callback has also run.
        tips.resolve(STOPPED_TIPS);
        await lastReported.promise;
      }
      if (retained !== undefined) {
        expect(await retained).toEqual({
          retention: outcome,
          refTips: STOPPED_TIPS,
        });
      }
      expect(reports).toEqual(
        (outcome === "retention failed" ? [removed, kept] : [kept]).map(
          (agentAddress) => ({
            agentAddress,
            generation: 1,
            error: "test workflow stopped",
            refTips: STOPPED_TIPS,
          }),
        ),
      );
    },
  );

  test("restore spawns several deployments at once", async () => {
    const dataDir = await createTempBaseDir("sidecar-restore-parallel-");
    const heads = ["run_parallel_a@example.com", "run_parallel_b@example.com"];
    const first = makeReadyDrivingSpawner(12500);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    for (const [index, head] of heads.entries()) {
      const deployed = routerA.deploy(singleStepFrame(head, "wf-parallel"));
      await first.driveReadyFor(index);
      await deployed;
    }

    const second = makeReadyDrivingSpawner(12600);
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const restored = routerB.restoreWorkflowRuns();
    // Neither child is ready yet, so a restore one at a time would never
    // spawn the second.
    await waitUntil(() => second.spawnCount() === 2);
    await second.driveReadyFor(0);
    await second.driveReadyFor(1);
    await restored;

    expect(
      routerB
        .incarnations()
        .map((incarnation) => incarnation.state)
        .sort(),
    ).toEqual(["live", "live"]);
  });

  test("reports a stop without tips when its history cannot be read", async () => {
    const dataDir = await createTempBaseDir("sidecar-report-no-tips-");
    const head = "run_report_no_tips@example.com";
    const first = makeReadyDrivingSpawner(12700);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployed = routerA.deploy(singleStepFrame(head, "wf-no-tips"));
    await first.driveReadyFor(0);
    await deployed;
    await markWorkflowRunRecord(
      recordRuntime,
      dataDir,
      workflowRunRepoIdForAddress(head).id,
      {
        state: "stopped",
        error: "test workflow stopped",
      },
    );

    const reports: unknown[] = [];
    const second = makeReadyDrivingSpawner(12800);
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips: async () => {
        throw new Error("repository unreadable");
      },
      publishDeploymentStopped: (report) => {
        reports.push(report);
      },
    });
    await routerB.restoreWorkflowRuns();

    routerB.reportStoppedDeployments();
    await waitUntil(() => reports.length > 0);
    expect(reports).toEqual([
      {
        agentAddress: head,
        generation: 1,
        error: "test workflow stopped",
      },
    ]);
  });

  test("reports a deployment whose child ended itself, with its history tips, once its record says so", async () => {
    const dataDir = await createTempBaseDir("sidecar-self-term-report-");
    const head = "run_selfterm_report@example.com";
    const recordFile = path.join(
      dataDir,
      "workflow-runs",
      workflowRunRepoIdForAddress(head).id,
      "deployment.json",
    );
    const reported = Promise.withResolvers<{
      report: unknown;
      record: unknown;
    }>();
    const spawner = makeReadyDrivingSpawner(12200);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips: async () => STOPPED_TIPS,
      publishDeploymentStopped: (report) => {
        reported.resolve({
          report,
          record: JSON.parse(readFileSync(recordFile, "utf8")),
        });
      },
    });
    const deployed = router.deploy(singleStepFrame(head, "wf-report"));
    await spawner.driveReadyFor(0);
    await deployed;

    spawner.failNextSpawn();
    await spawner.recycleRequestFor(0);

    const { report, record } = await reported.promise;
    expect(report).toEqual({
      agentAddress: head,
      generation: 1,
      error: expect.stringMatching(/^Its workflow child ended itself/),
      refTips: STOPPED_TIPS,
    });
    expect(record).toMatchObject({ state: "stopped" });
  });

  test("does not report a child that ends during a Hub undeploy as stopped on its own", async () => {
    const dataDir = await createTempBaseDir("sidecar-self-term-undeploy-");
    const head = "run_selfterm_undeploy@example.com";
    const reports: unknown[] = [];
    const spawner = makeReadyDrivingSpawner(12300);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      reportDeploymentRefTips: async () => STOPPED_TIPS,
      publishDeploymentStopped: (report) => {
        reports.push(report);
      },
    });
    const deployed = router.deploy(singleStepFrame(head, "wf-undeploying"));
    await spawner.driveReadyFor(0);
    await deployed;
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }

    // The child's recycle fails while the Hub's undeploy tears it down.
    spawner.failNextSpawn();
    const recycled = spawner.recycleRequestFor(0);
    const undeployed = undeploy({
      type: "agent.undeploy",
      requestId: "undeploy-during-stop",
      agentAddress: head,
      generation: 1,
      reason: "test",
    });
    await recycled;
    await undeployed;

    expect(reports).toEqual([]);
    expect(heldAddresses(router)).toEqual([]);
    expect(
      await recordExists(dataDir, workflowRunRepoIdForAddress(head).id),
    ).toBe(false);
  });

  test("a self-terminated deployment stays held as stopped, with why, and refuses a redeploy", async () => {
    const dataDir = await createTempBaseDir("sidecar-self-term-redeploy-data-");
    const head = "run_selfterm@example.com";
    const anchorRunId = workflowRunRepoIdForAddress(head).id;

    const spawner = makeReadyDrivingSpawner(9750);
    const { router, transport } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    // Deploy and bring the supervisor to `running`.
    const deployPromise = router.deploy(singleStepFrame(head, "wf-selfterm"));
    await spawner.driveReadyFor(0);
    await deployPromise;
    expect(heldAddresses(router)).toEqual([head]);
    expect(isRegistered(transport, head)).toBe(true);

    // Drive a self-termination: a child-initiated recycle whose respawn spawn
    // fails tears the supervisor down to `stopped` through the recycle-failure
    // path, which fires `onSelfTerminate`.
    spawner.failNextSpawn();
    await spawner.recycleRequestFor(0);

    // No signal exists for this one. The stop runs off the supervisor's
    // control pump, and the router wires its own self-termination sink
    // straight to it without chaining a caller's, so nothing observable fires
    // when it completes. So this stays a poll, but it carries no deadline of
    // its own: a stop that never lands is caught by the lane timeout, per
    // "Synchronizing on State, Not Time" in CONVENTIONS.md.
    await waitUntil(() => isStopped(router, head));
    expect(router.incarnations()).toEqual([
      {
        address: head,
        generation: 1,
        state: "stopped",
        error: expect.stringMatching(/^Its workflow child ended itself/),
      },
    ]);
    expect(isRegistered(transport, head)).toBe(false);
    // Its record says so too, so a restart reports it instead of spawning it.
    expect(
      await waitForRecord(
        dataDir,
        anchorRunId,
        (record) => record?.["state"] === "stopped",
      ),
    ).toMatchObject({
      error: expect.stringMatching(/^Its workflow child ended itself/),
    });

    // An address is deployed once, so the stopped incarnation refuses a deploy.
    await expect(
      router.deploy(singleStepFrame(head, "wf-selfterm")),
    ).rejects.toThrow("generation 1 is stopped here");
    expect(spawner.spawnCount()).toBe(1);
  });

  test("a cancelled self-terminated deployment stays stopped across a restart", async () => {
    const dataDir = await createTempBaseDir("sidecar-self-term-cancel-data-");
    const head = "run_selfterm_cancel@example.com";
    const deploymentId = workflowRunRepoIdForAddress(head).id;
    const spawner = makeReadyDrivingSpawner(9780);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const deploying = router.deploy(singleStepFrame(head, "wf-st-cancel"));
    await spawner.driveReadyFor(0);
    await deploying;
    spawner.failNextSpawn();
    await spawner.recycleRequestFor(0);
    // The stop exposes no completion signal; use the existing deadline-free
    // wait for its state transition, as the neighboring tests do.
    await waitUntil(() => isStopped(router, head));
    await waitForRecord(
      dataDir,
      deploymentId,
      (record) => record?.["state"] === "stopped",
    );

    const scratch = path.join(
      dataDir,
      "workflow-step-state",
      deploymentId,
      "inspection.txt",
    );
    await fs.mkdir(path.dirname(scratch), { recursive: true });
    await fs.writeFile(scratch, "retained");
    const control = router.control;
    if (control === undefined) throw new Error("router.control is undefined");
    const command = {
      type: "workflow.control",
      requestId: "cancel-request",
      action: "cancel",
      runId: "run_selfterm_cancel",
      agentAddress: head,
      generation: 1,
      reason: "Operator cancellation after failed recycle",
    } as const;
    await Promise.all([
      control(command),
      control({ ...command, requestId: "concurrent-cancel" }),
    ]);
    await control({ ...command, requestId: "cancel-retry" });
    // The cancel keeps why the deployment stopped.
    expect(
      await waitForRecord(dataDir, deploymentId, () => true),
    ).toMatchObject({
      state: "stopped",
      error: expect.stringMatching(/^Its workflow child ended itself/),
    });
    expect(await fs.readFile(scratch, "utf8")).toBe("retained");

    const restartedSpawner = makeReadyDrivingSpawner(9790);
    const { router: restarted } = await buildMultistepFixture({
      spawner: restartedSpawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    await restarted.restoreWorkflowRuns();
    expect(restartedSpawner.spawnCount()).toBe(0);
    expect(restarted.incarnations()).toEqual([
      {
        address: head,
        generation: 1,
        state: "stopped",
        error: expect.stringMatching(/^Its workflow child ended itself/),
      },
    ]);
  });

  test("a stopped deployment stays held as stopped and refuses commands for another generation", async () => {
    const dataDir = await createTempBaseDir("sidecar-stop-held-data-");
    const head = "run_stop_held@example.com";
    const spawner = makeReadyDrivingSpawner(9800);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deploying = router.deploy(singleStepFrame(head, "wf-stop-held"));
    await spawner.driveReadyFor(0);
    await deploying;
    const control = router.control;
    if (control === undefined) throw new Error("router.control is undefined");
    const command = {
      type: "workflow.control",
      requestId: "stop-request",
      action: "stop",
      runId: "run_stop_held",
      agentAddress: head,
      generation: 1,
      reason: "Lifetime expired",
    } as const;

    await expect(
      control({ ...command, requestId: "stop-other", generation: 2 }),
    ).rejects.toThrow("generation 1 is hosted here, not generation 2");
    await control(command);
    expect(router.incarnations()).toEqual([
      { address: head, generation: 1, state: "stopped" },
    ]);
    // A repeated stop is answered. The run record marks the deployment
    // stopped, so a restart reports it instead of bringing it back, while the
    // incarnation stays held until the Hub undeploys it.
    await control({ ...command, requestId: "stop-retry" });
    const record = await waitForRecord(
      dataDir,
      workflowRunRepoIdForAddress(head).id,
      () => true,
    );
    expect(record).toMatchObject({ state: "stopped" });
    expect(record).not.toHaveProperty("error");
    expect(heldAddresses(router)).toEqual([head]);
  });

  test("an operator undeploy releases a self-terminated deployment", async () => {
    const dataDir = await createTempBaseDir("sidecar-self-term-undeploy-data-");
    const head = "run_selfterm_undeploy@example.com";

    const spawner = makeReadyDrivingSpawner(9760);
    const { router, transport } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const deployPromise = router.deploy(
      singleStepFrame(head, "wf-st-undeploy"),
    );
    await spawner.driveReadyFor(0);
    await deployPromise;

    spawner.failNextSpawn();
    await spawner.recycleRequestFor(0);
    // The stop exposes no completion signal; use the existing deadline-free
    // wait for its state transition, as the neighboring tests do.
    await waitUntil(() => isStopped(router, head));

    // The undeploy releases the stopped incarnation: the stop already dropped
    // the supervisor and the transport registration, so undeploy's idempotent
    // unregisters neither throw nor double-remove.
    const undeploy = router.undeploy;
    if (undeploy === undefined) {
      throw new Error("router.undeploy is undefined");
    }
    await expect(
      undeploy({
        type: "agent.undeploy",
        requestId: "undeploy-test",
        agentAddress: head,
        generation: 1,
        reason: "operator undeploy after self-termination",
      }),
    ).resolves.toBeUndefined();
    expect(heldAddresses(router)).toEqual([]);
    expect(isRegistered(transport, head)).toBe(false);
    expect(
      await recordExists(dataDir, workflowRunRepoIdForAddress(head).id),
    ).toBe(false);
  });

  test("a self-terminated stop retains the deployment-address mapping so the terminal RunFailed commit can still resolve its run address", async () => {
    // Regression guard for the stop/terminal-commit ordering hazard. The
    // crash-loop latch commits its `RunFailed` tombstone AFTER teardown fires
    // `onSelfTerminate`, and that commit resolves the deployment-address
    // mapping to route the outbound pack push. A stop that dropped the
    // mapping (via `unregisterDeployment`) stranded the commit with "no run
    // address registered". This wires a REAL `deploymentAddressRegistry`
    // through the register/unregister hooks -- the same registry the sidecar
    // wires in `index.ts` -- and asserts the mapping survives the stop, so
    // a subsequent `resolve` still returns the address the commit needs.
    const dataDir = await createTempBaseDir("sidecar-self-term-mapping-data-");
    const head = "run_selfterm_mapping@example.com";
    const runId = workflowRunRepoIdForAddress(head).id;

    const registry = createDeploymentAddressRegistry();

    const spawner = makeReadyDrivingSpawner(9770);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      registerDeployment: ({ runId: id, agentAddress, generation }) => {
        registry.record(id, { agentAddress, generation });
      },
      unregisterDeployment: ({ runId: id }) => {
        registry.unregister(id);
      },
    });

    const deployPromise = router.deploy(singleStepFrame(head, "wf-st-mapping"));
    await spawner.driveReadyFor(0);
    await deployPromise;
    // The deploy recorded the mapping before spawn (the replay's pack push
    // resolves it), so it is resolvable while the supervisor is live.
    expect(registry.resolve(runId)).toEqual({
      agentAddress: head,
      generation: 1,
    });

    // Drive the supervisor to a self-termination via the recycle-failure path.
    spawner.failNextSpawn();
    await spawner.recycleRequestFor(0);
    // The stop exposes no completion signal; use the existing deadline-free
    // wait for its state transition, as the neighboring tests do.
    await waitUntil(() => isStopped(router, head));

    // The stop RETAINED the address mapping: the supervisor's own terminal
    // `RunFailed` commit is the sole remaining consumer and must still
    // resolve the address. A stop that unregistered the mapping would fail
    // this assertion (and strand that commit).
    expect(registry.resolve(runId)).toEqual({
      agentAddress: head,
      generation: 1,
    });
  });

  test.each(["active", "kept"] as const)(
    "restore excludes misplaced %s records from capacity on later boots",
    async (pool) => {
      const dataDir = await createTempBaseDir("sidecar-restore-mismatch-data-");
      const head = "run_mismatch@example.com";
      // A record filed under a directory that is NOT its own derived slug --
      // a corrupt or misplaced record that must not be restored under the
      // wrong slug.
      const wrongDir = "not-the-right-slug";
      // Valid contents let the scan reach the directory-ownership check.
      const record: WorkflowRunRecord = {
        version: 1,
        agentAddress: head,
        generation: 1,
        ...(pool === "kept"
          ? { state: "stopped" as const, retention: "kept" as const }
          : {}),
        definitionId: "wf-mismatch",
        sources: { "step-1": [makeInferenceSource("step-1")] },
        approvedWireHash: "a".repeat(64),
        lineage: "source-ref",
        sourceRef: {
          source: { kind: "registry", registry: "test-registry" },
          closure: { schemaVersion: "1", topLevel: [], entries: [] },
        },
      };
      await writeWorkflowRunRecord(
        recordRuntime,
        dataDir,
        wrongDir,
        record,
        createNoopCredentialCipher(),
      );

      const spawner = makeReadyDrivingSpawner(9800);
      const freshTransport = createInMemoryTransport();
      const { router } = await buildMultistepFixture({
        spawner: spawner.spawner,
        transport: freshTransport,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: 1,
        maxRetainedDeployments: 1,
      });

      await router.restoreWorkflowRuns();

      expect(spawner.spawnCount()).toBe(0);
      expect(isRegistered(freshTransport, head)).toBe(false);
      const wrongRecordPath = path.join(
        dataDir,
        "workflow-runs",
        wrongDir,
        "deployment.json",
      );
      const wrongRecord = await fs.readFile(wrongRecordPath, "utf8");

      // Fill the real slot after skipping the misplaced record, then restart.
      // Counting the raw scan would now report two records against a limit of one.
      const valid = "run_valid_restore@example.com";
      const deployed = router.deploy(
        singleStepFrame(valid, "wf-valid-restore"),
      );
      await spawner.driveReadyFor(0);
      await deployed;
      if (pool === "kept") await router.control(retainCommand(valid));

      const nextSpawner = makeReadyDrivingSpawner(9810);
      const { router: restarted } = await buildMultistepFixture({
        spawner: nextSpawner.spawner,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        maxActiveDeployments: 1,
        maxRetainedDeployments: 1,
      });
      const restored = restarted.restoreWorkflowRuns();
      if (pool === "active")
        await Promise.race([nextSpawner.driveReadyFor(0), restored]);
      await restored;
      expect(nextSpawner.spawnCount()).toBe(pool === "active" ? 1 : 0);
      expect(restarted.incarnations()).toEqual([
        {
          address: valid,
          generation: 1,
          ...(pool === "kept"
            ? { state: "stopped", retention: "kept" }
            : { state: "live" }),
        },
      ]);
      expect(await fs.readFile(wrongRecordPath, "utf8")).toBe(wrongRecord);
    },
  );

  test("restore holds a deployment whose pinned source is no longer buildable as stopped", async () => {
    const dataDir = await createTempBaseDir(
      "sidecar-restore-unbuildable-data-",
    );
    const head = "run_unbuildable_restore@example.com";
    const anchorRunId = workflowRunRepoIdForAddress(head).id;

    // First process: a permissive gate lets the deploy through, persisting
    // the record and its workflow.json.
    const first = makeReadyDrivingSpawner(9900);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = routerA.deploy(
      singleStepFrame(head, "wf-unbuildable-restore"),
    );
    await first.driveReadyFor(0);
    await deployPromise;

    // Restart with a gate that now rejects the pinned provider.
    const second = makeReadyDrivingSpawner(10000);
    const freshTransport = createInMemoryTransport();
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      assertSourceBuildable: (source) => {
        throw new Error(
          `Source provider "${source.provider}" is not registered`,
        );
      },
    });

    await routerB.restoreWorkflowRuns();

    expect(second.spawnCount()).toBe(0);
    expect(isRegistered(freshTransport, head)).toBe(false);
    // The record stays, marked stopped with why, until the Hub undeploys the
    // deployment it fails.
    expect(await waitForRecord(dataDir, anchorRunId, () => true)).toMatchObject(
      {
        state: "stopped",
        error: expect.stringMatching(/is not registered$/),
      },
    );
  });

  test("restore holds a deployment whose spawned body's pinned source is no longer buildable as stopped", async () => {
    const dataDir = await createTempBaseDir(
      "sidecar-restore-unbuildable-body-data-",
    );
    const head = "run_unbuildable_body_restore@example.com";
    const anchorRunId = workflowRunRepoIdForAddress(head).id;

    const first = makeReadyDrivingSpawner(9950);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = routerA.deploy(
      withReferencedBody(singleStepFrame(head, "wf-unbuildable-body-restore"), {
        ...makeInferenceSource("body-step"),
        provider: "ghost-provider",
      }),
    );
    await first.driveReadyFor(0);
    await deployPromise;

    // Restart with a gate that rejects only the body's provider.
    const second = makeReadyDrivingSpawner(10050);
    const freshTransport = createInMemoryTransport();
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: freshTransport,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      assertSourceBuildable: (source) => {
        if (source.provider === "ghost-provider") {
          throw new Error(
            `Source provider "${source.provider}" is not registered`,
          );
        }
      },
    });

    await routerB.restoreWorkflowRuns();

    expect(second.spawnCount()).toBe(0);
    expect(isRegistered(freshTransport, head)).toBe(false);
    expect(await waitForRecord(dataDir, anchorRunId, () => true)).toMatchObject(
      {
        state: "stopped",
        error: expect.stringMatching(/ghost-provider.*is not registered$/),
      },
    );
  });

  test("restore isolates an unbuildable-provider record: it holds it as stopped and surfaces the failure while the healthy deployment still restores", async () => {
    const dataDir = await createTempBaseDir(
      "sidecar-restore-unbuildable-isolate-data-",
    );
    const healthyHead = "run_healthy_isolate@example.com";
    const unbuildableHead = "run_unbuildable_isolate@example.com";
    const healthyId = workflowRunRepoIdForAddress(healthyHead).id;
    const unbuildableId = workflowRunRepoIdForAddress(unbuildableHead).id;

    // The unbuildable deployment pins a source whose provider the restart's
    // gate will reject; the healthy deployment keeps the default `anthropic`
    // source the gate admits. Distinguishing on `provider` lets one
    // `assertSourceBuildable` reject exactly one of the two restored records.
    const unbuildableProvider = "phantom-provider";
    function unbuildableSingleStepFrame(): AgentDeployFrame {
      return makeMultistepFrame({
        agentAddress: unbuildableHead,
        definition: {
          id: "wf-unbuildable-isolate",
          triggers: [{ type: "manual" }],
          stepOrder: ["step-1"],
          steps: { "step-1": { kind: "step" } },
        },
        sources: {
          "step-1": [
            { ...makeInferenceSource("step-1"), provider: unbuildableProvider },
          ],
        },
      });
    }

    // First process: a permissive gate lets BOTH deploys through, persisting
    // each record and its workflow.json.
    const first = makeReadyDrivingSpawner(11400);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployHealthy = routerA.deploy(
      singleStepFrame(healthyHead, "wf-healthy-isolate"),
    );
    await first.driveReadyFor(0);
    await deployHealthy;
    const deployUnbuildable = routerA.deploy(unbuildableSingleStepFrame());
    await first.driveReadyFor(1);
    await deployUnbuildable;
    expect(await recordExists(dataDir, healthyId)).toBe(true);
    expect(await recordExists(dataDir, unbuildableId)).toBe(true);

    // Restart: a fresh transport plus a gate that rejects ONLY the phantom
    // provider. Capture the module's warn output through the default console
    // sink (threshold "warning" routes `logger.warn` to `console.warn`) so we
    // can assert the failure is surfaced loudly rather than silently dropped.
    const warnCaptured: string[] = [];
    // eslint-disable-next-line no-console -- intentionally spy on the default sink's warn target to prove the restore failure is surfaced
    const originalWarn = console.warn;
    // eslint-disable-next-line no-console
    console.warn = (...parts: unknown[]) => {
      warnCaptured.push(parts.map((part) => String(part)).join(" "));
    };
    try {
      const second = makeReadyDrivingSpawner(11500);
      const freshTransport = createInMemoryTransport();
      const { router: routerB } = await buildMultistepFixture({
        spawner: second.spawner,
        transport: freshTransport,
        multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
        assertSourceBuildable: (source) => {
          if (source.provider === unbuildableProvider) {
            throw new Error(
              `Source provider "${source.provider}" is not registered`,
            );
          }
        },
      });

      // Only the healthy deployment spawns, so its handshake is the sole one
      // to drive; the unbuildable record faults before its spawner is ever
      // reached. Restore isolates each record, so scan order does not change
      // the outcome.
      const restorePromise = routerB.restoreWorkflowRuns();
      await second.driveReadyFor(0);
      await restorePromise;

      // The unbuildable record did NOT strand the healthy one: it re-spawned
      // exactly once and its head is routable again on the fresh transport.
      expect(second.spawnCount()).toBe(1);
      expect(isRegistered(freshTransport, healthyHead)).toBe(true);

      // The unbuildable deployment was not stood up: no spawn, no route.
      expect(isRegistered(freshTransport, unbuildableHead)).toBe(false);

      // It stays reported as stopped, with why, and its record marked so.
      expect(
        routerB
          .incarnations()
          .find((incarnation) => incarnation.address === unbuildableHead),
      ).toMatchObject({ state: "stopped" });
      expect(
        await waitForRecord(dataDir, unbuildableId, () => true),
      ).toMatchObject({ state: "stopped" });

      // The failure is surfaced loudly: a warning naming the failed deployment
      // and the provider rejection reason, not a silent drop.
      const failureWarn = warnCaptured.find(
        (line) =>
          line.includes(unbuildableId) &&
          line.includes(unbuildableProvider) &&
          line.includes("is not registered"),
      );
      expect(failureWarn).toBeDefined();
    } finally {
      // eslint-disable-next-line no-console
      console.warn = originalWarn;
    }
  });

  test("a deploy whose child never signals ready times out and rejects", async () => {
    const dataDir = await createTempBaseDir("sidecar-ready-timeout-data-");
    const head = "run_readytimeout@example.com";
    const anchorRunId = workflowRunRepoIdForAddress(head).id;

    // A spawner whose child is created but never driven through the
    // handshake. With a small threaded readyTimeoutMs the supervisor times
    // out waiting for the child's definition, kills the child, and rejects
    // the spawn. The message echoes the threaded value, so this also proves
    // readyTimeoutMs reaches the supervisor across the router's forwarding.
    const spawner = makeReadyDrivingSpawner(10100);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      readyTimeoutMs: 40,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    await expect(
      router.deploy(singleStepFrame(head, "wf-readytimeout")),
    ).rejects.toThrow(/did not report its definition within 40ms/);

    // The deploy soft-failed, so its restore record was cleaned up -- a
    // wedged deploy leaves nothing for a later boot to re-spawn.
    expect(await recordExists(dataDir, anchorRunId)).toBe(false);
  });

  test("a single-step deploy acks the agent key, not the supervisor key", async () => {
    // The single-step head is the deployed agent identity, so the ack must
    // surface the agent key rather than the supervisor principal key.
    const headKeyPair = await generateKeyPair();
    const spawner = makeReadyDrivingSpawner(10300);
    const { router, keyPair: fixtureKeyPair } = await buildMultistepFixture({
      spawner: spawner.spawner,
      headKeyPair,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: await createTempBaseDir("sidecar-bkey-data-"),
      },
    });

    const deployPromise = router.deploy(
      singleStepFrame("run_bkey@example.com", "wf-bkey"),
    );
    await spawner.driveReadyFor(0);
    const result = await deployPromise;

    // The supervisor principal key is derived from the fixture's signing seed
    // (fixtureKeyPair); the head's agent key is the distinct headKeyPair.
    expect(result.publicKey).toBe(
      Buffer.from(headKeyPair.publicKey).toString("hex"),
    );
    expect(result.publicKey).not.toBe(
      Buffer.from(fixtureKeyPair.publicKey).toString("hex"),
    );
  });

  test("a restart respawn carries the recorded deploy-time sources", async () => {
    const dataDir = await createTempBaseDir("sidecar-src-restart-");
    const addr = "run_srcrestart@example.com";
    const first = makeReadyDrivingSpawner(10900);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = routerA.deploy(
      singleStepFrame(addr, "wf-srcrestart"),
    );
    await first.driveReadyFor(0);
    await deployPromise;
    const deployEnv = first.envFor(0);
    const second = makeReadyDrivingSpawner(11000);
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const restorePromise = routerB.restoreWorkflowRuns();
    await second.driveReadyFor(0);
    await restorePromise;
    const restoredEnv = second.envFor(0);
    if (restoredEnv === undefined || deployEnv === undefined)
      throw new Error("env missing");
    expect(
      JSON.parse(restoredEnv[STEP_INFERENCE_SOURCES_ENV_KEY] ?? "null"),
    ).toEqual({ "step-1": [makeInferenceSource("step-1")] });
    expect(restoredEnv[STEP_INFERENCE_SOURCES_ENV_KEY]).toBe(
      deployEnv[STEP_INFERENCE_SOURCES_ENV_KEY],
    );
  });

  test("a recycle respawn carries the deploy-time sources", async () => {
    // The sources are fixed at deploy: the spawn env pins them, and a
    // recycle respawn carries the same table.
    const spawner = makeReadyDrivingSpawner(10800);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: await createTempBaseDir("sidecar-sources-recycle-"),
      },
    });

    const addr = "run_sourcesrecycle@example.com";
    const deployPromise = router.deploy(
      singleStepFrame(addr, "wf-sourcesrecycle"),
    );
    await spawner.driveReadyFor(0);
    await deployPromise;

    await spawner.recycleRequestFor(0);
    await spawner.awaitSpawnCount(2);
    await spawner.driveReadyFor(1);

    for (const index of [0, 1]) {
      const env = spawner.envFor(index);
      if (env === undefined) throw new Error(`spawn env ${index} missing`);
      expect(JSON.parse(env[STEP_INFERENCE_SOURCES_ENV_KEY] ?? "null")).toEqual(
        { "step-1": [makeInferenceSource("step-1")] },
      );
    }
  });

  // A one-material delivery for the credentials-seal tests.
  function sealDelivery(credentialId: string, secret: string) {
    return {
      bindings: [],
      materials: [
        {
          credentialId,
          providerKey: "http",
          origin: "https://api.example.com",
          secret,
        },
      ],
    };
  }

  // The credential ids the run record restores for `addr`, sorted.
  async function sealedCredentialIds(dataDir: string, addr: string) {
    const scanned = await scanWorkflowRunRecords(
      recordRuntime,
      dataDir,
      createNoopCredentialCipher(),
    );
    const record = scanned.find(
      (s) => s.runId === workflowRunRepoIdForAddress(addr).id,
    );
    return (record?.record.credentials?.materials ?? [])
      .map((material) => material.credentialId)
      .sort();
  }

  test("a credentials update seals the merged delivery, revokes included, into the run record", async () => {
    const dataDir = await createTempBaseDir("sidecar-cred-seal-");
    const addr = "run_credseal@example.com";
    const credentialsRouter = createMultistepCredentialsRouter();
    const spawner = makeReadyDrivingSpawner(11400);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepCredentialsRouter: credentialsRouter,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = router.deploy(singleStepFrame(addr, "wf-credseal"));
    await spawner.driveReadyFor(0);
    await deployPromise;

    const update = (delivery: CredentialDelivery, revoke?: string[]) =>
      credentialsRouter.tryRoute({
        type: "credentials.update",
        agentAddress: addr,
        delivery,
        ...(revoke !== undefined ? { revoke } : {}),
      });
    expect(await update(sealDelivery("cred-a", "sk-a"))).toBe(true);
    expect(await update(sealDelivery("hub:mail", "itx-token"))).toBe(true);
    expect(await sealedCredentialIds(dataDir, addr)).toEqual([
      "cred-a",
      "hub:mail",
    ]);

    expect(await update({ bindings: [], materials: [] }, ["cred-a"])).toBe(
      true,
    );
    expect(await sealedCredentialIds(dataDir, addr)).toEqual(["hub:mail"]);
  });

  test("a credentials update that leaves the delivery unchanged writes nothing", async () => {
    const dataDir = await createTempBaseDir("sidecar-cred-same-");
    const addr = "run_credsame@example.com";
    const credentialsRouter = createMultistepCredentialsRouter();
    const spawner = makeReadyDrivingSpawner(11500);
    let seals = 0;
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepCredentialsRouter: credentialsRouter,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      updateWorkflowRunRecordCredentials: async (...args) => {
        seals += 1;
        await updateWorkflowRunRecordCredentials(...args);
      },
    });
    const deployPromise = router.deploy(singleStepFrame(addr, "wf-credsame"));
    await spawner.driveReadyFor(0);
    await deployPromise;

    for (let i = 0; i < 2; i += 1) {
      await credentialsRouter.tryRoute({
        type: "credentials.update",
        agentAddress: addr,
        delivery: sealDelivery("hub:mail", "itx-token"),
      });
    }
    expect(seals).toBe(1);
  });

  test("a failed credentials seal fails the update, and the next update seals both", async () => {
    const dataDir = await createTempBaseDir("sidecar-cred-fail-");
    const addr = "run_credfail@example.com";
    const credentialsRouter = createMultistepCredentialsRouter();
    const spawner = makeReadyDrivingSpawner(11600);
    let failNext = false;
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepCredentialsRouter: credentialsRouter,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      updateWorkflowRunRecordCredentials: async (...args) => {
        if (failNext) {
          failNext = false;
          throw new Error("synthetic seal failure");
        }
        await updateWorkflowRunRecordCredentials(...args);
      },
    });
    const deployPromise = router.deploy(singleStepFrame(addr, "wf-credfail"));
    await spawner.driveReadyFor(0);
    await deployPromise;

    failNext = true;
    await expect(
      credentialsRouter.tryRoute({
        type: "credentials.update",
        agentAddress: addr,
        delivery: sealDelivery("cred-a", "sk-a"),
      }),
    ).rejects.toThrow("synthetic seal failure");
    expect(await sealedCredentialIds(dataDir, addr)).toEqual([]);

    // The mirror kept the first update, so the next seal carries both.
    await credentialsRouter.tryRoute({
      type: "credentials.update",
      agentAddress: addr,
      delivery: sealDelivery("cred-b", "sk-b"),
    });
    expect(await sealedCredentialIds(dataDir, addr)).toEqual([
      "cred-a",
      "cred-b",
    ]);
  });

  test("a seal that replaced the record before it failed does not skip a later revoke", async () => {
    const dataDir = await createTempBaseDir("sidecar-cred-partial-");
    const addr = "run_credpartial@example.com";
    const credentialsRouter = createMultistepCredentialsRouter();
    const spawner = makeReadyDrivingSpawner(11700);
    let failAfterWrite = false;
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepCredentialsRouter: credentialsRouter,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
      // The record write lands, then the seal fails, as a failed directory
      // sync after the rename does.
      updateWorkflowRunRecordCredentials: async (...args) => {
        await updateWorkflowRunRecordCredentials(...args);
        if (failAfterWrite) {
          failAfterWrite = false;
          throw new Error("synthetic directory sync failure");
        }
      },
    });
    const deployPromise = router.deploy(
      singleStepFrame(addr, "wf-credpartial"),
    );
    await spawner.driveReadyFor(0);
    await deployPromise;

    await credentialsRouter.tryRoute({
      type: "credentials.update",
      agentAddress: addr,
      delivery: sealDelivery("hub:mail", "itx-token"),
    });
    failAfterWrite = true;
    await expect(
      credentialsRouter.tryRoute({
        type: "credentials.update",
        agentAddress: addr,
        delivery: sealDelivery("cred-a", "sk-a"),
      }),
    ).rejects.toThrow("synthetic directory sync failure");
    expect(await sealedCredentialIds(dataDir, addr)).toEqual([
      "cred-a",
      "hub:mail",
    ]);

    // The mirror is back to the last confirmed seal, and the write still runs.
    await credentialsRouter.tryRoute({
      type: "credentials.update",
      agentAddress: addr,
      delivery: { bindings: [], materials: [] },
      revoke: ["cred-a"],
    });
    expect(await sealedCredentialIds(dataDir, addr)).toEqual(["hub:mail"]);
  });

  test("a restart gives the restored child the latest sealed delivery in its first frame", async () => {
    const dataDir = await createTempBaseDir("sidecar-cred-restart-");
    const addr = "run_credrestart@example.com";
    const credentialsRouter = createMultistepCredentialsRouter();
    const first = makeReadyDrivingSpawner(11800);
    const { router: routerA } = await buildMultistepFixture({
      spawner: first.spawner,
      multistepCredentialsRouter: credentialsRouter,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const deployPromise = routerA.deploy(
      singleStepFrame(addr, "wf-credrestart"),
    );
    await first.driveReadyFor(0);
    await deployPromise;
    await credentialsRouter.tryRoute({
      type: "credentials.update",
      agentAddress: addr,
      delivery: sealDelivery("cred-a", "sk-a"),
    });
    await credentialsRouter.tryRoute({
      type: "credentials.update",
      agentAddress: addr,
      delivery: sealDelivery("hub:mail", "itx-token"),
      revoke: ["cred-a"],
    });

    // A fresh router over the same data dir models the restarted sidecar.
    const second = makeReadyDrivingSpawner(11900);
    const { router: routerB } = await buildMultistepFixture({
      spawner: second.spawner,
      transport: createInMemoryTransport(),
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });
    const restorePromise = routerB.restoreWorkflowRuns();
    await second.driveReadyFor(0);
    await restorePromise;

    const [firstFrame] = second.controlFramesFor(0);
    if (firstFrame?.type !== "authority.set") {
      throw new Error(`expected authority.set first, got ${firstFrame?.type}`);
    }
    expect(firstFrame.data.delivery).toEqual(
      sealDelivery("hub:mail", "itx-token"),
    );
  });

  test("two addresses that project to the same workflow-run repo id are rejected at the second deploy", async () => {
    // workflowRunRepoIdForAddress substitutes every disallowed character with
    // `-`, so two distinct addresses can collapse to the same slug. The slug
    // IS the workflow-run repoId, so a silent collision would let the second
    // deploy overwrite the first deploy's repo state. claimSlug rejects the
    // second deploy at the router edge, before any spawn or repo write.
    const spawner = makeReadyDrivingSpawner(10400);
    const { router } = await buildMultistepFixture({
      spawner: spawner.spawner,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: await createTempBaseDir("sidecar-collision-data-"),
      },
    });

    // `run_col.a@example.com` and `run_col-a@example.com` both project to
    // `run_col-a-example-com` under the slug derivation.
    const deployPromise = router.deploy(
      singleStepFrame("run_col.a@example.com", "wf-collide"),
    );
    await spawner.driveReadyFor(0);
    await deployPromise;

    await expect(
      router.deploy(singleStepFrame("run_col-a@example.com", "wf-collide")),
    ).rejects.toThrow(/workflow-run repo id collision/);
    expect(spawner.spawnCount()).toBe(1);
  });

  test("reEmitParkedCorrelations reaches the live supervisor and sends a parked-correlations.request downstream", async () => {
    // Trigger B: the hub-reconnect fan-out. After a deploy populates
    // `deployments` for the deployment address, the router's
    // address-dispatch wrapper must reach the live supervisor's own no-arg
    // `reEmitParkedCorrelations`, which the supervisor implements by sending a
    // `parked-correlations.request` control frame down to the child. The mock
    // child never answers, so the supervisor's watchdog eventually fires; the
    // router's fire-and-forget contract means the request frame lands on the
    // downstream stream regardless, which is the observable evidence here.
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 10500,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const dataDir = await createTempBaseDir("sidecar-reemit-data-");
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-reemit",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });

    const deployPromise = router.deploy(frame);
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 10500,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });
    await deployPromise;

    // `deployments` is keyed by the frame's run address; the router
    // routes the re-emit through that same key.
    expect(heldAddresses(router)).toEqual([frame.agentAddress]);

    // Each downstream line is a signed envelope `{ envelope: { seq, channelId,
    // payload }, sig }`; read `envelope.payload.type` without verifying the
    // signature (the supervisor's IPC public key is not exposed to the test).
    // The supervisor emits its own `parked-correlations.request` on spawn (a
    // fresh child becoming addressable), so the trigger is observed as an
    // increase in the downstream request count, not its first appearance.
    function parkedRequestCount(): number {
      return supervisorToChild
        .flushed()
        .filter((line) => downstreamPayloadType(line) === PARKED_REQUEST_TYPE)
        .length;
    }

    // The baseline has to include the spawn-time request, which is a frame on
    // this same stream -- so wait for it rather than for fifty milliseconds,
    // which on a slow enough machine would have banked a baseline of zero and
    // made the assertion below pass on the spawn-time frame alone.
    while (parkedRequestCount() < 1) {
      await supervisorToChild.nextWrite();
    }
    const baseline = parkedRequestCount();

    router.reEmitParkedCorrelations(frame.agentAddress);

    // The request frame reaching the downstream stream is the event. The
    // bounded poll this replaces made a wiring break indistinguishable from
    // slowness, since both ended at the same deadline.
    while (parkedRequestCount() <= baseline) {
      await supervisorToChild.nextWrite();
    }
    expect(parkedRequestCount()).toBeGreaterThan(baseline);
  });

  test("a child's park.release reaches the release publisher with the deployment's address and generation", async () => {
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 10510,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };
    const released = Promise.withResolvers<unknown>();
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: {
        SIDECAR_DATA_DIR: await createTempBaseDir("sidecar-release-data-"),
      },
      publishWorkflowSuspensionRelease: (release) => {
        released.resolve(release);
      },
    });
    const frame = makeMultistepFrame({
      definition: {
        id: "wf-release",
        triggers: [{ type: "manual" }],
        stepOrder: ["step-1"],
        steps: { "step-1": { kind: "step" } },
      },
      sources: defaultMultistepSources(),
    });

    const deployPromise = router.deploy(frame);
    const observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 10510,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });
    await deployPromise;

    await childSender.send({
      type: "park.release",
      data: { runId: "run-parked", correlationId: "corr-1" },
    });

    expect(await released.promise).toEqual({
      runId: "run-parked",
      correlationId: "corr-1",
      agentAddress: frame.agentAddress,
      generation: frame.generation,
    });
  });

  test("reEmitParkedCorrelations for an address with no active supervisor is a no-op", async () => {
    // The edge boundary: the hub reports an address routable, but no live
    // supervisor owns it (a torn-down or not-yet-respawned deployment). The
    // router must skip it -- neither throw nor drive any downstream frame.
    const childIpcKeyPair = await generateKeyPair();
    const {
      supervisorToChild,
      childToSupervisor,
      eventChildToSupervisor,
      exited,
      resolveExit,
    } = createChildStreams();
    let observedEnv: Record<string, string> | undefined;
    // Scoped here, not to the file: `first()` must resolve with THIS
    // fixture's spawn, not whichever spawn happened earliest in the run.
    const spawnObserver = createSpawnObserver();
    const spawner: SubprocessSpawner = ({ env }) => {
      observedEnv = env;
      spawnObserver.record(env);
      const handle: SubprocessHandle = {
        pid: 10600,
        controlWriter: supervisorToChild.writer,
        controlReader: childToSupervisor.reader,
        eventReader: eventChildToSupervisor.reader,
        kill: () => {
          childToSupervisor.close();
          eventChildToSupervisor.close();
          resolveExit?.(0);
        },
        exited,
      };
      return handle;
    };

    const dataDir = await createTempBaseDir("sidecar-reemit-miss-data-");
    const { router } = await buildMultistepFixture({
      spawner,
      multistepSubstrateEnv: { SIDECAR_DATA_DIR: dataDir },
    });

    const sources = defaultMultistepSources();
    const definition = {
      id: "wf-reemit-miss",
      triggers: [{ type: "manual" }],
      stepOrder: ["step-1", "step-2"],
      steps: { "step-1": { kind: "step" }, "step-2": { kind: "step" } },
    };
    const frame = makeMultistepFrame({ definition, sources });

    const deployPromise = router.deploy(frame);
    observedEnv = await spawnObserver.first();
    const channelId = observedEnv.IPC_CHANNEL_ID;
    if (channelId === undefined) {
      throw new Error("IPC_CHANNEL_ID not set in spawn-time env");
    }
    const childSender = createControlChannelSender({
      privateKeySeed: childIpcKeyPair.privateKey,
      channelId,
      writer: {
        write(line: string) {
          childToSupervisor.inject(line);
          return Promise.resolve();
        },
      },
    });
    await sendDefinitionFor(childSender, observedEnv, {
      childPid: 10600,
      childPublicKey: hexEncode(childIpcKeyPair.publicKey),
    });
    await childSender.send({ type: "ready" });
    await deployPromise;

    const missAddress = "run_nonexistent@wf.example";
    expect(heldAddresses(router)).not.toContain(missAddress);

    // The deployed supervisor emits its own `parked-correlations.request` on
    // spawn; the miss-address re-emit must add nothing on top of that
    // baseline. Count downstream requests before and after the no-op call.
    function parkedRequestCount(): number {
      return supervisorToChild
        .flushed()
        .filter((line) => downstreamPayloadType(line) === PARKED_REQUEST_TYPE)
        .length;
    }
    // The baseline has to include the spawn-time request, which is a frame on
    // this same stream -- so wait for it rather than for fifty milliseconds,
    // which on a slow enough machine would have banked a baseline of zero and
    // made the assertion below pass on the spawn-time frame alone.
    while (parkedRequestCount() < 1) {
      await supervisorToChild.nextWrite();
    }
    const baseline = parkedRequestCount();

    // The no-op skip must not throw for an address with no live supervisor.
    expect(() => router.reEmitParkedCorrelations(missAddress)).not.toThrow();

    // No pause. The skip path returns without starting any work -- the
    // assertion above is that the call does not even throw -- so there is no
    // fire-and-forget in flight for an interval to catch. A pause would only
    // have given an unrelated frame time to arrive and make this flaky in the
    // other direction.
    expect(parkedRequestCount()).toBe(baseline);
  });
});

describe("assembleRunCredentialsSnapshot", () => {
  // getRepoDir mirrors the production `<base>/<kind>/<id>` layout that
  // `createSpawnTestRepoStore` uses, so a file written at
  // `<base>/workflow-run/<anchorRunId>/runs/<runId>/grants.json` lands where
  // the sink's working-tree read looks.
  function createReadStubRepoStore(tempBase: string): RepoStore {
    const stub: Partial<RepoStore> = {
      directoryReads: createRepoDirectoryReads(createNodeStorageRuntime()),
      getRepoDir(repoId: RepoId): string {
        return path.join(tempBase, repoId.kind, repoId.id);
      },
    };
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- test stub; the sink reads only through getRepoDir and directoryReads
    return new Proxy(stub as RepoStore, {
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

  const anchorRunId = "dep-run-grants";
  const runId = "run-xyz";
  const stepOrder = ["step-1", "step-2"];

  async function writeRunGrantsFile(
    tempBase: string,
    contents: string,
  ): Promise<void> {
    const dir = path.join(tempBase, "workflow-run", anchorRunId, "runs", runId);
    await fs.mkdir(dir, { recursive: true });
    await fs.writeFile(path.join(dir, "grants.json"), contents);
  }

  test("a run with a per-run grants file reads those grants", async () => {
    const tempBase = await createTempBaseDir("sidecar-run-grants-");
    const repoStore = createReadStubRepoStore(tempBase);

    const runGrants = [
      { id: "run-grant", resource: "tool:send-mail", effect: "allow" },
    ];
    await writeRunGrantsFile(tempBase, JSON.stringify({ grants: runGrants }));

    const snapshot = await assembleRunCredentialsSnapshot({
      repoStore,
      anchorRunId,
      runId,
      stepOrder,
    });
    if (snapshot === null) throw new Error("expected a snapshot");

    // Every step carries the single flat per-run grant set, with a shared
    // content hash.
    expect(snapshot.steps).toHaveLength(2);
    for (const step of snapshot.steps) {
      expect(step.grants).toEqual(runGrants);
    }
    expect(snapshot.steps[0]?.stepId).toBe("step-1");
    expect(snapshot.steps[1]?.stepId).toBe("step-2");
    expect(snapshot.steps[0]?.contentHash).toBe(
      snapshot.steps[1]?.contentHash ?? "",
    );
  });

  test("a run without a per-run grants file has no snapshot", async () => {
    const tempBase = await createTempBaseDir("sidecar-run-grants-");
    const repoStore = createReadStubRepoStore(tempBase);

    // No per-run file: the run has no grants, so the barrier fails it closed
    // and a new child starts with no snapshot.

    expect(
      await assembleRunCredentialsSnapshot({
        repoStore,
        anchorRunId,
        runId,
        stepOrder,
      }),
    ).toBeNull();
  });

  test("a run with a malformed per-run grants file throws", async () => {
    const tempBase = await createTempBaseDir("sidecar-run-grants-");
    const repoStore = createReadStubRepoStore(tempBase);

    // The file exists but is not valid JSON.
    await writeRunGrantsFile(tempBase, "{ not valid json");

    await expect(
      assembleRunCredentialsSnapshot({
        repoStore,
        anchorRunId,
        runId,
        stepOrder,
      }),
    ).rejects.toThrow(/is not valid JSON/);

    // A file that is valid JSON but violates the `{ grants: [] }` envelope
    // also throws, rather than falling back -- the presence of the file
    // implies a grants frame was delivered.
    await writeRunGrantsFile(tempBase, JSON.stringify({ grants: "not-array" }));
    await expect(
      assembleRunCredentialsSnapshot({
        repoStore,
        anchorRunId,
        runId,
        stepOrder,
      }),
    ).rejects.toThrow(/failed validation/);
  });

  test("a re-dispatched run re-reads the durable per-run grants", async () => {
    // On a child respawn the supervisor's `replayProcessingToInbox` moves an
    // already-consumed run's orphaned `processing/` entry back to `inbox/`,
    // so the fresh dispatch loop re-dequeues it and the `onRunStart` grants
    // barrier fires AGAIN for the same runId. The per-run grants file is a
    // durable commit -- `readRunGrants` never deletes it -- so this second
    // resolution must still read `runs/<runId>/grants.json`.
    const tempBase = await createTempBaseDir("sidecar-run-grants-");
    const repoStore = createReadStubRepoStore(tempBase);

    const runGrants = [
      { id: "run-grant", resource: "tool:send-mail", effect: "allow" },
    ];
    await writeRunGrantsFile(tempBase, JSON.stringify({ grants: runGrants }));

    const first = await assembleRunCredentialsSnapshot({
      repoStore,
      anchorRunId,
      runId,
      stepOrder,
    });

    // The re-dispatch: resolve the same run a second time with no rewrite of
    // the grants file in between.
    const second = await assembleRunCredentialsSnapshot({
      repoStore,
      anchorRunId,
      runId,
      stepOrder,
    });
    if (first === null || second === null) {
      throw new Error("expected both snapshots");
    }

    for (const snapshot of [first, second]) {
      expect(snapshot.steps).toHaveLength(2);
      for (const step of snapshot.steps) {
        expect(step.grants).toEqual(runGrants);
      }
    }
    // The second resolution is byte-identical to the first: same flat grant
    // set, same content hash across every step.
    expect(second.steps.map((s) => s.contentHash)).toEqual(
      first.steps.map((s) => s.contentHash),
    );
  });
});
