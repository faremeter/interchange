// Substrate factory the sidecar's `bin/workflow-child` hands to
// `runWorkflowChildFromProcessEnv`. The factory closes over the
// production substrate (`createWorkflowRunLocalRepoStore`-backed `RepoStore`),
// the host-process scheduler singleton (adapted to the runtime's
// `Scheduler` shape), and the sidecar's grant-rule evaluator.
//
// The factory consumes the workflow-host's typed `SubstrateFactoryEnv`
// -- the parsed `SpawnTimeEnv` plus a narrow `substrateConfig`
// record carrying only the keys the binary listed in
// `RunWorkflowChildFromProcessEnvOpts.substrateConfigKeys`. The
// factory does not read `process.env` itself; the binary owns the
// only crossing of that boundary.
//
// Single-writer architecture: the workflow-run repo's ref has exactly
// one writer at a time -- the supervisor. The child opens a bare
// `createWorkflowRunLocalRepoStore` against the data dir in the injected
// runtime for read-only operations (`getRepoDir`, `subscribe`, `resolveRef`,
// etc.) and exposes a proxy `RepoStore` whose
// `writeTreePreservingPrefix` and `writeTreeDelta` forward every write
// over the control IPC into the supervisor's substrate. The supervisor's
// substrate is wrapped with the boot-edge pack-push facade, so the hub
// push fires as part of the supervisor's normal write path -- the child
// does not open its own pack-push pipeline.

import { type } from "arktype";

import { InferenceSource } from "@intx/types/inference-config";
import type { InferenceEvent } from "@intx/types/inference-events";
import {
  MAX_STEP_PLACE_SEGMENT_BYTES,
  measureStepPlaceKey,
  stepPlaceKey,
  type StepPlace,
} from "@intx/types/step-place";
import { deriveWorkflowRunId } from "@intx/types/workflow-run-id";
import { hexDecode } from "@intx/types/hex";
import type { AssertReadsSource } from "@intx/types/type-equality";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { ConversationTurn } from "@intx/types/conversation";
import type { MessageTransport } from "@intx/types/mail-transport";
import type { PersistedPendingOperation } from "@intx/types/reactor";
import type { MailSigner } from "@intx/types/mail-signer";
import {
  type AdapterManifest,
  parseAdapterManifestEnv,
} from "@intx/types/adapter-manifest";
import { createDependencies, type AdapterRegistry } from "@intx/inference";
import {
  loadAdapterRegistry,
  type ModuleImporter,
} from "@intx/inference/providers";
import type { AnnotatedPluginFactory, DirectorRegistry } from "@intx/agent";
import {
  builtinCredentialProviders,
  createCredentialProviderRegistry,
  createHarnessRuntimeCapabilities,
  createInferenceCredentialResolver,
  type CredentialProviderRegistry,
} from "@intx/harness";
import { createSSHSignature } from "@intx/crypto";
import { getLogger } from "@intx/log";
import {
  createWorkflowRunLocalRepoStore,
  workflowRunGrantsPath,
  type Principal,
  type ReconstructedStepState,
  type RepoId,
  type RepoStore,
  type StepStateInvocation,
  type WorkflowRunWorkflowProcessPrincipal,
} from "@intx/hub-sessions/substrate";
import {
  createIsogitStorage,
  flushRuntime,
  type NormalizedStorageRuntime,
  type StoragePath,
  type StorageRuntime,
  type IsogitStorage,
} from "@intx/storage-isogit";
import type { MailToolEnv } from "@intx/tools-mail";
import type { PosixToolEnv } from "@intx/tools-posix";
import {
  baseStepId,
  collectDeclaredPluginNames,
  createDefaultActionInvoker,
  createInMemoryEffectLedger,
  createLoopIterationHandle,
  createNoopDrainController,
  createSuspendableChildHandle,
  eagerlyResolveLoopFns,
  emptyState,
  enumerateInlineLoopBodies,
  rewriteInlineChildWorkflowBodies,
  unavailableActionCredentials,
  walkWorkflowSteps,
  LOOP_BODY_DESCENT,
  type ActionHandler,
  type LoadParkedApproval,
  type LoopFnRegistry,
  type ParkedApprovalOp,
  type PersistRecoveredPark,
  type ReadParkedApprovalOps,
  type Scheduler,
  type StepInvokeRequest,
  type StepInvokeResult,
  type WorkflowAuthorizeFn,
  type WorkflowDefinition,
  type WorkflowRuntimeEnv,
} from "@intx/workflow";
import {
  collectDeclaredCredentialConsumers,
  collectDeclaredResources,
  filterGrantsToDeclaredResources,
} from "@intx/workflow-deploy/child-grants";
import { createWorkflowRunBlobSubstrate } from "../adapters/blob-substrate";
import {
  createWorkflowRunRepoStore,
  readStagedRunGrants,
  stageRunGrants,
} from "../adapters/repo-store";
import {
  createInMemorySpawnChild,
  createInMemorySpawnSuspendableChild,
  type ChildInheritance,
  type RunChildWorkflow,
  type RunSuspendableChild,
} from "../adapters/spawn-child";
import {
  createWorkflowStepInvoker,
  type StepBuild,
} from "../adapters/step-invoker";
import {
  createDurableConversationStore,
  isLocalStateCurrent,
  isOwnStepState,
  readStepState,
} from "../conversation-state";
import { readRunGrants } from "../run-grants";
import {
  adaptHostScheduler,
  createWorkflowHostScheduler,
  createWorkflowHostSignalChannel,
} from "../seams/index";
import {
  hashGrants,
  isErrnoNotFound,
  type CredentialsSnapshot,
} from "../supervisor/credentials";
import {
  loadWorkflowActionHandlersFromClosure,
  loadWorkflowDirectorRegistryFromClosure,
  loadWorkflowLoopFnsFromClosure,
  loadWorkflowPluginFactoriesFromClosure,
  loadWorkflowPluginToolDefinitionsFromClosure,
} from "../workflow-definition-loader";
import {
  createSidecarActionCredentialsFactory,
  stepGrantsResolver,
  type SidecarStepCredentialContext,
} from "./action-credentials";
import type { SubstrateFactory, SubstrateFactoryEnv } from "./boot-child";
import { createMailboxWatchRegistry } from "./mailbox-watch-registry";
import type { ChildOutboundMailBridge } from "./outbound-mail-bridge";
import type { ParkReleases } from "./park-releases";
import { createProxyWorkflowRunRepoStore } from "./proxy-repo-store";
import {
  createCredentialsBackedAuthorize,
  createGrantEvaluator,
  createSnapshotGrantsResolver,
  type CredentialsSnapshotRef,
  type GrantEvaluator,
  type RunGrantsReader,
  type StepGrantsResolver,
} from "./credentials-backed-authorize";
import {
  eagerlyResolveActionHandlers,
  type CredentialWiring,
  type RunWorkflowChildBindings,
  type StepSources,
} from "./run-child";
import {
  attachStepCredentialWiring,
  attachStepTools,
  createToolBearingAgentFactory,
  sourceStepToolFactories,
  type StepToolRuntime,
} from "./step-tools";
import { createSupervisorBackedMailPartReader } from "./supervisor-backed-mail-part-reader";
import {
  createSupervisorBackedTransport,
  type SupervisorBackedTransportInbound,
} from "./supervisor-backed-transport";
import { createStoreStepConversation } from "./store-step-conversation";
import { createSpawnedRunCleanup } from "./spawned-run-cleanup";
import type { WorkflowClosure } from "../workflow-closure";

const logger = getLogger(["workflow-host", "child"]);

// The child does not construct a workflow-run pack-push pipeline of
// its own. The supervisor owns the workflow-run repo's write
// contract; the supervisor's substrate is wrapped at the sidecar's
// boot edge with the pack-pushing facade so any successful workflow-
// run write fires the hub push automatically. The child's proxy
// `RepoStore` forwards `writeTreePreservingPrefix` and `writeTreeDelta`
// over IPC into the supervisor's wrapped substrate.

const SubstrateConfig = type({
  SIDECAR_DATA_DIR: "string > 0",
  WORKFLOW_RUN_REPO_ID: "string > 0",
  WORKFLOW_RUN_REF: "string > 0",
  SIDECAR_SIGNING_PUBLIC_KEY: "string > 0",
  SIDECAR_SIGNING_PRIVATE_KEY: "string > 0",
  STEP_INFERENCE_SOURCES: "string > 0",
  // JSON `{ [definitionId]: { [stepId]: InferenceSource[] } }` of every spawned
  // body's plaintext inference sources, decrypted sidecar-side from the run
  // record. Always serialized by the deploy router (at least "{}" when the
  // deployment spawns no bodies), so a missing key child-side is a serialization
  // bug and must fail loud here.
  WORKFLOW_BODY_SOURCES: "string > 0",
  // JSON-encoded custom inference adapter manifest. Required: the boot
  // edge always serializes it into `substrateEnv` (defaulting to "[]"
  // when no custom adapters are configured), so a missing key child-side
  // is a serialization bug and must fail loud here. Validated as a non-empty string at this boundary;
  // its JSON shape is re-validated against `AdapterManifest` in
  // `parseAdapterManifest` before any module is imported.
  SIDECAR_ADAPTER_MANIFEST: "string > 0",
}).onUndeclaredKey("ignore");
type SubstrateConfig = typeof SubstrateConfig.infer;

/**
 * Required substrate-config keys the sidecar's binary forwards into
 * the factory's `substrateConfig` slot. The binary passes this list to
 * the helper, which enforces presence-and-non-empty against it before
 * the factory runs.
 */
export const SIDECAR_SUBSTRATE_CONFIG_KEYS: readonly (keyof SubstrateConfig)[] =
  SubstrateConfig.props.map(({ key }) => key);

/** The substrate-config keys the sidecar's boot edge writes once. */
export type SidecarBootSubstrateEnv = Pick<
  SubstrateConfig,
  | "SIDECAR_DATA_DIR"
  | "SIDECAR_SIGNING_PUBLIC_KEY"
  | "SIDECAR_SIGNING_PRIVATE_KEY"
  | "SIDECAR_ADAPTER_MANIFEST"
>;

/** The substrate-config keys the deploy router writes for each deploy. */
export type RunSubstrateEnv = Pick<
  SubstrateConfig,
  | "WORKFLOW_RUN_REPO_ID"
  | "WORKFLOW_RUN_REF"
  | "STEP_INFERENCE_SOURCES"
  | "WORKFLOW_BODY_SOURCES"
>;

// The child reads each config key from one of the two writers. A key that
// neither writer names fails the build here.
const _writersCoverSubstrateConfig: AssertReadsSource<
  SidecarBootSubstrateEnv & RunSubstrateEnv,
  SubstrateConfig
> = true;

/**
 * Per-step inference-source table parsed from the spawn-time
 * `STEP_INFERENCE_SOURCES` env entry. The deploy router serializes
 * `frame.workflow.sources` (a `Record<stepId, InferenceSource[]>`) as
 * JSON and threads it through the supervisor's `substrateEnv`; the
 * factory parses and validates the table once at construction time and
 * hands it to the run loop, whose `buildEnv` reads it for each step.
 * Each value is the step's ordered failover chain -- element 0 is the
 * active source, the tail are the reactor's forward-only failover
 * targets -- so the list is non-empty.
 */
const StepInferenceSourceTable = type({
  "[string]": InferenceSource.array().atLeastLength(1),
});
type StepInferenceSourceTable = typeof StepInferenceSourceTable.infer;

// The shared decoder does not know which variable it reads, so the error
// names it here: the two signing keys are otherwise indistinguishable.
function decodeSigningKey(
  config: SubstrateConfig,
  key: "SIDECAR_SIGNING_PUBLIC_KEY" | "SIDECAR_SIGNING_PRIVATE_KEY",
): Uint8Array {
  try {
    return hexDecode(config[key]);
  } catch (cause) {
    throw new Error(`${key} is not valid hex`, { cause });
  }
}

/**
 * Parse and validate the JSON-encoded `STEP_INFERENCE_SOURCES` entry
 * the supervisor threaded through `substrateEnv`. A malformed JSON
 * payload, a non-object root, or a value that does not match
 * `Record<string, InferenceSource>` is rejected at the boundary with
 * a structured error rather than being deferred to a deep-stack
 * `buildEnv` failure.
 */
function parseStepInferenceSources(raw: string): StepInferenceSourceTable {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    throw new Error(
      `sidecar workflow-child substrate config: STEP_INFERENCE_SOURCES is not valid JSON: ${reason}`,
    );
  }
  const validated = StepInferenceSourceTable(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `sidecar workflow-child substrate config: STEP_INFERENCE_SOURCES failed validation: ${validated.summary}`,
    );
  }
  return validated;
}

/**
 * Every spawned body's per-step inference-source table, keyed by the body's
 * definition id. Parsed from the `WORKFLOW_BODY_SOURCES` env entry the deploy
 * router serializes from the run record's decrypted body sources. Empty when the
 * deployment spawns no bodies.
 */
const BodyInferenceSources = type({
  "[string]": StepInferenceSourceTable,
});
type BodyInferenceSources = typeof BodyInferenceSources.infer;

/**
 * Parse and validate the JSON-encoded `WORKFLOW_BODY_SOURCES` entry. Mirrors
 * `parseStepInferenceSources`: a malformed payload is rejected at the boundary
 * rather than deep in a body spawn.
 */
function parseBodyInferenceSources(raw: string): BodyInferenceSources {
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch (cause) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    throw new Error(
      `sidecar workflow-child substrate config: WORKFLOW_BODY_SOURCES is not valid JSON: ${reason}`,
    );
  }
  const validated = BodyInferenceSources(parsed);
  if (validated instanceof type.errors) {
    throw new Error(
      `sidecar workflow-child substrate config: WORKFLOW_BODY_SOURCES failed validation: ${validated.summary}`,
    );
  }
  return validated;
}

/**
 * Parse and validate the JSON-encoded `SIDECAR_ADAPTER_MANIFEST` entry
 * the supervisor threaded through `substrateEnv` from the boot edge's
 * `readAdapterManifest`.
 *
 * Trust boundary: the child's substrate config is operator-supplied
 * (the supervisor's `Bun.spawn` env), so this re-validation is
 * defense-in-depth at the deserialization boundary, NOT a trust
 * upgrade. The manifest was already trusted operator config on the
 * parent side; the same channel already carries the sidecar's signing
 * private key, so it is not a lower-trust surface. Re-asserting the
 * shape here keeps the typed-config contract honest rather than
 * importing modules off an unvalidated wire value.
 *
 * Host contract for custom adapters: a manifest `specifier` must
 * resolve from BOTH the sidecar's and this child's module-resolution
 * roots (the child is a separate `bun` process spawned by the
 * supervisor), and an adapter module MUST be import-side-effect-free —
 * it is imported once per process by `loadAdapterRegistry`, and any
 * top-level side effect would run independently in the parent and in
 * every child.
 */
export function parseAdapterManifest(raw: string): AdapterManifest {
  let manifest: AdapterManifest | undefined;
  try {
    manifest = parseAdapterManifestEnv(raw);
  } catch (cause) {
    const message = cause instanceof Error ? cause.message : String(cause);
    throw new Error(`sidecar workflow-child substrate config: ${message}`, {
      cause,
    });
  }
  if (manifest === undefined) {
    throw new Error(
      "sidecar workflow-child substrate config: SIDECAR_ADAPTER_MANIFEST must be a serialized manifest",
    );
  }
  return manifest;
}

/**
 * Resolve the per-step inference-source failover chain from the table a
 * build reads. The supervisor only invokes a step whose `stepId`
 * appears in `frame.workflow.sources`; a lookup
 * miss here is a programmer error in the supervisor, not a wire-side
 * failure, and the resolver surfaces it with the missing base step id
 * named (plus the scoped invocation id, for a map iteration). The
 * returned list is the step's ordered chain (element 0 the active
 * source, the tail the reactor's failover targets); the table's arktype
 * guarantees it is non-empty.
 *
 * A `map` iteration runs under a scoped step id `<base>[<index>]`, but
 * deploy pins one source per base step, so the scoped id is resolved to
 * its base before the lookup -- every iteration shares the base step's
 * pinned source. `baseStepId` is the identity on an unscoped id, so a
 * plain step is unaffected.
 */
function createStepInferenceSourceResolver(
  table: StepInferenceSourceTable,
): (stepId: string) => InferenceSource[] {
  return (stepId: string): InferenceSource[] => {
    const base = baseStepId(stepId);
    const sources = table[base];
    if (sources === undefined) {
      const scopedNote =
        base === stepId
          ? ""
          : ` (normalized from scoped invocation id ${JSON.stringify(stepId)})`;
      throw new Error(
        `sidecar workflow-child step invoker buildEnv: no InferenceSource pinned for stepId ${JSON.stringify(base)}${scopedNote}; the supervisor must populate frame.workflow.sources for every stepOrder entry`,
      );
    }
    return sources;
  };
}

/**
 * Host-side workspace hooks for runtimes that materialize per-step working
 * directories outside `StorageRuntime` (e.g. Node hosts running POSIX tools).
 * Paired in one object so a host that creates workspaces also removes them.
 */
export interface HostWorkspaces {
  prepare(workdir: string): Promise<void>;
  remove(dir: string): Promise<void>;
}

/**
 * Dependencies `createSidecarSubstrateFactory` closes over.
 * `createBareRepoStore` stays optional so tests can inject an in-memory
 * store.
 */
export interface SidecarSubstrateFactoryDeps {
  /**
   * Filesystem the child keeps its git state in: the bare store's
   * repositories, per-step stores and conversation copies under
   * `SIDECAR_DATA_DIR`. It must reach the same repositories the supervisor
   * writes. Node hosts pass `createNodeStorageRuntime()`.
   */
  runtime: StorageRuntime;
  /**
   * Host-side workspace hooks, or `null` on a host without local workspaces.
   * A Node sidecar prepares workspace directories on disk and removes
   * spawned-run scratch trees (including directories a tool made read-only);
   * passing `null` opts out explicitly rather than skipping them silently.
   * The hooks get the same paths under `SIDECAR_DATA_DIR` as `runtime` does,
   * since the step stores and workspaces share one tree, so with hooks set
   * `runtime` must take host paths, as `createNodeStorageRuntime()` does.
   */
  hostWorkspaces: HostWorkspaces | null;
  /**
   * Custom module importer for loading entries listed in
   * `SIDECAR_ADAPTER_MANIFEST`. Defaults to dynamic `import()`. Hosts without
   * dynamic `import()` (such as Cloudflare Workers) supply an importer backed
   * by their static module map so the manifest stays the single source of
   * truth for which custom adapters the child loads.
   */
  importAdapter?: ModuleImporter;
  /**
   * Override the bare-store constructor. Production callers omit this
   * to get the `createWorkflowRunLocalRepoStore`-backed `RepoStore` against
   * `SIDECAR_DATA_DIR`; tests inject an in-memory recording stub.
   *
   * The bare store backs the child's read-only operations
   * (`getRepoDir`, `subscribe`, `resolveRef`, `listRefs`,
   * `resolveHead`, `createPack`). The child's workflow-run writes do
   * NOT flow through this store; the proxy `RepoStore` forwards them
   * over IPC into the supervisor's substrate.
   */
  createBareRepoStore?: (config: {
    dataDir: string;
    signingKey: { publicKey: Uint8Array; privateKey: Uint8Array };
  }) => RepoStore;
}

/**
 * `CommitSigner` the per-step isogit stores use to sign every commit.
 * The factory's Ed25519 signing keypair (the same key the child's bare
 * `RepoStore` carries) is bound into an `sshsig`-shaped signer so the
 * per-step step-state commits are attributable to the sidecar's
 * substrate identity, matching the signing surface the production
 * `RepoStore` uses for workflow-run writes.
 */
function createStepStorageSigner(signingKey: {
  publicKey: Uint8Array;
  privateKey: Uint8Array;
}): (payload: string) => Promise<string> {
  return (payload: string) =>
    Promise.resolve(
      createSSHSignature(payload, signingKey.privateKey, signingKey.publicKey),
    );
}

/**
 * Root directory for a single step invocation's storage and
 * workspace, derived from the sidecar data dir and the run/step/attempt
 * coordinates the workflow runtime owns.
 *
 * The per-step agent storage is a distinct isogit repo, deliberately
 * rooted OUTSIDE the workflow-run repo's working tree. The workflow-run
 * repo's single writer is the supervisor, and its working tree carries
 * the run-event log under `runs/<runId>/events/...`; nesting a second
 * git repo inside that tree would collide with the event subtree and
 * with the supervisor's write contract. Rooting the per-step store under
 * a dedicated `workflow-step-state/` sibling subtree keyed by the
 * workflow-run repo id keeps every step's storage isolated per run and
 * per step while never touching the run-event tree.
 *
 * Resume-attempt invariant: a suspended agent step commits its pending-op
 * + turns under the `attempt-N` directory where N is the step's attempt
 * at suspend time. On crash-resume the runtime (`runStep` in
 * `packages/workflow`) recovers that attempt from the reduced state's
 * `currentAttempt` and re-invokes with it, so this function reopens the
 * SAME `attempt-N` store and the reactor's `rehydrateGates` finds the
 * pending-op the delivered decision correlates against. This is why the
 * resume path recovers `currentAttempt` rather than assuming attempt 1:
 * attempt 1 is correct only for a step that never retried before
 * suspending; a retried-then-suspended step lives under `attempt-2`+, and
 * reopening `attempt-1` would rehydrate an empty store and hang on a
 * decision that correlates nothing. `createSidecarStepBuildEnv` asserts
 * this invariant loudly (a resume opening a store that lacks the resumed
 * correlationId's pending-op throws).
 */
export function stepStorageRoot(args: {
  dataDir: string;
  workflowRunRepoId: RepoId;
  runId: string;
  stepId: string;
  attempt: number;
  path: Pick<StoragePath, "join">;
}): string {
  return args.path.join(
    args.dataDir,
    "workflow-step-state",
    args.workflowRunRepoId.id,
    "runs",
    args.runId,
    "steps",
    args.stepId,
    `attempt-${String(args.attempt)}`,
  );
}

const STEP_WORKSPACE_DIRNAME = "workspace";

/**
 * The workspace (the step's working directory) of one step invocation's
 * attempt, inside its `stepStorageRoot`. A workspace lives for one attempt:
 * a retry gets a new one and does not see the files of the attempt before
 * it. Only the step's conversation continues across attempts and
 * invocations.
 */
export function stepWorkspaceDir(args: {
  dataDir: string;
  workflowRunRepoId: RepoId;
  runId: string;
  stepId: string;
  attempt: number;
  path: Pick<StoragePath, "join">;
}): string {
  return args.path.join(stepStorageRoot(args), STEP_WORKSPACE_DIRNAME);
}

/**
 * Root directory for a single workflow-run subtree's per-step scratch:
 * `<dataDir>/workflow-step-state/<repoId>/runs/<runId>/`. Each step's
 * per-attempt `stepStorageRoot` nests under this, so reclaiming this
 * subtree when the terminal event of a spawned run is durable drops every
 * step/attempt the run produced: its workspaces on the host and its stores
 * in the runtime. A spawned run is a `childWorkflow`
 * child, an onTrigger body or a loop iteration, at any depth. The top-level
 * run's subtree is not reclaimed on run completion. Kept distinct from
 * `stepStorageRoot` so the deletion granularity (a whole run, not a single
 * step/attempt) is expressed at the call site that owns run-completion
 * cleanup.
 */
function runStepStorageRoot(args: {
  dataDir: string;
  workflowRunRepoId: RepoId;
  runId: string;
  path: Pick<StoragePath, "join">;
}): string {
  return args.path.join(
    args.dataDir,
    "workflow-step-state",
    args.workflowRunRepoId.id,
    "runs",
    args.runId,
  );
}

/**
 * Reclaim a run's local storage, its `runStepStorageRoot` subtree: the
 * workspaces on the host, where a tool can leave a directory without write
 * permission, and the stores in `runtime`, which hands the
 * removal to its storage before this resolves, or a restart brings back the
 * finished run's stores. The
 * callers are the `createSpawnedRunCleanup` teardowns. A spawned run's handle
 * runs its teardown when the run settles, and the teardown calls this only on
 * a `terminal` settlement: the run's `complete` resolved, so its terminal
 * event is durable. After a durable terminal nothing
 * opens that subtree again: a resume reads the run log and the step's
 * committed state, not the local store. A run whose `complete` rejects has no
 * terminal in its log. Recovery of a parked step in that run reads the local
 * store, so nothing calls this for that run, and the subtree stays for
 * recovery. When nothing recovers the run, it stays until undeploy.
 *
 * The top-level run's subtree belongs to the deployment and stays for
 * inspection until allocation cleanup, so a call with `topLevelRunId` does
 * nothing. The storage is local only: a step's durable state lives in the
 * repo under the top-level run, which this does not touch.
 *
 * Best effort: each removal runs whether or not the other fails, a failure
 * is logged, and the returned promise resolves. A
 * failure never changes a run's terminal, and a caller does not await or
 * catch this call. A crash after a run's terminal and before this call ends
 * leaves the subtree until undeploy, which removes the whole data directory
 * of the deployment.
 */
export function createRunStorageCleanup(args: {
  dataDir: string;
  workflowRunRepoId: RepoId;
  topLevelRunId: string;
  runtime: NormalizedStorageRuntime;
  removeHostTree?: (dir: string) => Promise<void>;
}): (runId: string) => Promise<void> {
  const { dataDir, workflowRunRepoId, topLevelRunId, runtime, removeHostTree } =
    args;
  return async (runId) => {
    if (runId === topLevelRunId) return;
    const root = runStepStorageRoot({
      dataDir,
      workflowRunRepoId,
      runId,
      path: runtime.path,
    });
    const report = (where: string) => (cause: unknown) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`workflow-step-state cleanup ${where} failed for runId=${runId}: ${message}`;
    };
    if (removeHostTree !== undefined) {
      try {
        await removeHostTree(root);
      } catch (cause) {
        report("on the host")(cause);
      }
    }
    try {
      await runtime.fs.remove(root, { recursive: true, force: true });
      await runtime.syncRemovedPath(root);
      await flushRuntime(runtime);
    } catch (cause) {
      report("in the storage runtime")(cause);
    }
  };
}

function findApprovalSnapshot(
  pendingOperations: readonly PersistedPendingOperation[],
  correlationId: string,
): ApprovalSnapshot | undefined {
  return pendingOperations.find((op) => op.correlationId === correlationId)
    ?.approvalSnapshot;
}

/**
 * Where a step invocation's state lives and which invocation it is. The
 * state lives under the deployment's top-level run at the key of the step's
 * place, which many invocations share. The invocation (`runId`, the scoped
 * `stepId` and `attempt`) names the one invocation whose stamp makes that
 * state its own, and roots the invocation's local store.
 */
type StepStateArgs = {
  dataDir: string;
  /** Storage the step's local store lives in. */
  isogit: IsogitStorage;
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  principal: Principal;
  topLevelRunId: string;
  runId: string;
  stepId: string;
  attempt: number;
  place: StepPlace;
};

function stepStateInvocation(args: StepStateArgs): StepStateInvocation {
  return { runId: args.runId, stepId: args.stepId, attempt: args.attempt };
}

/**
 * The committed state of a step invocation's key, or `null` when the
 * key holds none or holds state another invocation wrote. A read for the
 * approval park `correlationId` also takes state with no stamp that is parked
 * on that gate as the invocation's own (`isOwnStepState`).
 */
async function readOwnState(
  args: StepStateArgs & { correlationId?: string },
): Promise<ReconstructedStepState | null> {
  // Each write of a step's state refuses a key too long to name its state
  // directory (`stepPlaceKey`), so no state can exist at such a key.
  const { key, segmentBytes } = measureStepPlaceKey(args.place);
  if (segmentBytes > MAX_STEP_PLACE_SEGMENT_BYTES) return null;
  const committed = await readStepState({
    substrate: args.substrate,
    workflowRunRepoId: args.workflowRunRepoId,
    workflowRunRef: args.workflowRunRef,
    principal: args.principal,
    runId: args.topLevelRunId,
    stepId: key,
  });
  if (
    committed === null ||
    !isOwnStepState(committed, stepStateInvocation(args), args.correlationId)
  ) {
    return null;
  }
  return committed;
}

/**
 * Read a parked step's durable pending operations. Every invocation
 * commits the step's state to the workflow-run substrate
 * before it returns, including one that suspends on an approval, but the
 * reactor records a suspension in the attempt's local store first. A crash
 * between the two leaves the park only in the local store, so the attempt's
 * local store answers while it is current (`isLocalStateCurrent`), which on
 * the host that ran the attempt is whenever it holds anything. Otherwise --
 * on a replacement host -- the committed state stamped with the invocation
 * answers. A read for the approval park `correlationId` takes committed state
 * with no stamp that is parked on that gate too (see `readOwnState`).
 * Returns an empty list when neither holds state for that invocation.
 */
export async function readParkedPendingOperations(
  args: StepStateArgs & { correlationId?: string },
): Promise<PersistedPendingOperation[]> {
  const own = await readOwnState(args);
  const local = await readLocalState(args);
  if (
    local !== null &&
    isLocalStateCurrent(local, own === null ? null : own.turns)
  ) {
    return local.pendingOperations;
  }
  return own === null ? [] : own.pendingOperations;
}

/**
 * Commit the state behind a step's recovered park before the runtime
 * records the park. `readParkedPendingOperations` answers from the
 * attempt's local store when a crash beat the settle mirror, and a park
 * recorded over state only this host holds names a pending operation a
 * replacement host cannot find. When the committed state already holds the
 * operation this writes nothing; otherwise it commits the local store the way
 * the settle mirror would have.
 */
export async function commitRecoveredPark(
  args: StepStateArgs & {
    signer: (payload: string) => Promise<string>;
    correlationId: string;
    mailboxAddress: string;
  },
): Promise<void> {
  const key = stepPlaceKey(args.place);
  const label = `recovered park ${args.correlationId} of step ${args.stepId} (run ${args.runId}, attempt ${String(args.attempt)})`;
  const own = await readOwnState(args);
  if (holdsPendingOperation(own, args.correlationId)) return;
  const local = await readLocalState(args);
  // The park came from the local store only if it is current; persisting a
  // store that is not would overwrite it with the committed copy instead.
  if (
    local === null ||
    !isLocalStateCurrent(local, own === null ? null : own.turns)
  ) {
    throw new Error(
      `${label}: neither the committed step state nor a current local store holds its pending operation`,
    );
  }
  // No `resumes`: the recovered park's correlation is the new gate, and
  // nothing here records the gate the crashed turn resumed. So an unstamped
  // park commits a guessed turn start.
  const store = await createDurableConversationStore({
    isogit: args.isogit,
    localStoreDir: stepStorageRoot({
      ...args,
      path: args.isogit.normalizedRuntime.path,
    }),
    signer: args.signer,
    substrate: args.substrate,
    workflowRunRepoId: args.workflowRunRepoId,
    workflowRunRef: args.workflowRunRef,
    principal: args.principal,
    runId: args.topLevelRunId,
    stepId: key,
    lifetime: { invocation: stepStateInvocation(args) },
    mailboxAddress: args.mailboxAddress,
  });
  await store.restoreFromSubstrate();
  await store.mirrorToSubstrate();
  if (!holdsPendingOperation(await readOwnState(args), args.correlationId)) {
    throw new Error(
      `${label}: committing the local store left the pending operation out of the committed step state`,
    );
  }
}

function holdsPendingOperation(
  state: { pendingOperations: readonly PersistedPendingOperation[] } | null,
  correlationId: string,
): boolean {
  return (
    state !== null &&
    state.pendingOperations.some((op) => op.correlationId === correlationId)
  );
}

/**
 * The conversation and pending operations in a step attempt's local
 * store, or `null` when the store directory is absent. Checked first rather
 * than manufacturing an empty repo on the read path: `createIsogitStore`
 * calls `initAgentRepo`, which would `mkdir` and init a fresh repo for a
 * non-existent dir. On an existing store `initAgentRepo` finds a repo and
 * commits nothing, so no signer is needed (`load()` never signs).
 */
async function readLocalState(args: {
  dataDir: string;
  /** Storage the step's local store lives in. */
  isogit: IsogitStorage;
  workflowRunRepoId: RepoId;
  runId: string;
  stepId: string;
  attempt: number;
}): Promise<{
  turns: ConversationTurn[];
  pendingOperations: PersistedPendingOperation[];
} | null> {
  const storeDir = stepStorageRoot({
    ...args,
    path: args.isogit.normalizedRuntime.path,
  });
  if (!(await directoryExists(args.isogit, storeDir))) return null;
  const store = await args.isogit.createIsogitStore(storeDir);
  return store.load();
}

async function directoryExists(
  isogit: IsogitStorage,
  dir: string,
): Promise<boolean> {
  try {
    return (await isogit.normalizedRuntime.fs.stat(dir)).isDirectory();
  } catch (cause) {
    if (isErrnoNotFound(cause)) return false;
    throw cause;
  }
}

export async function readParkedApprovalSnapshot(
  args: StepStateArgs & { correlationId: string },
): Promise<ApprovalSnapshot | undefined> {
  return findApprovalSnapshot(
    await readParkedPendingOperations(args),
    args.correlationId,
  );
}

/**
 * Project a parked step's durable pending operations down to the minimal
 * approval records the resume classifier needs. Filters to `approval` (the only
 * control-plane kind today) and keeps only the correlationId and the optional
 * epoch-ms deadline; the runtime reconstructs the lost `SignalAwaited` from
 * those alone, and must not see the reactor's pending-operation internals.
 */
export function toParkedApprovalOps(
  pendingOperations: PersistedPendingOperation[],
): ParkedApprovalOp[] {
  return pendingOperations
    .filter((op) => op.kind === "approval")
    .map((op) => ({
      correlationId: op.correlationId,
      ...(op.timeoutAt !== undefined ? { timeoutAtMs: op.timeoutAt } : {}),
    }));
}

export interface ParkedApprovalHooks {
  loadParkedApproval: LoadParkedApproval;
  readParkedApprovalOps: ReadParkedApprovalOps;
  persistRecoveredPark: PersistRecoveredPark;
}

/**
 * The durable park reads, and the recovered-park write, for every run of a
 * deployment. Every step's state lives under the deployment's top-level run,
 * `topLevelRunId`, at the key of the step's place. One step invoker runs
 * every run of the sidecar's deployments: the top-level run, each loop
 * iteration body, each `childWorkflow` child and each onTrigger body. It
 * stamps each step's state with the invocation that wrote it.
 */
export function createParkedApprovalHooks(args: {
  dataDir: string;
  /** Storage the step's local store lives in. */
  isogit: IsogitStorage;
  substrate: RepoStore;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  principal: Principal;
  signer: (payload: string) => Promise<string>;
  mailboxAddress: string;
  topLevelRunId: string;
}): ParkedApprovalHooks {
  const { signer, mailboxAddress, ...store } = args;
  return {
    loadParkedApproval: (park) =>
      readParkedApprovalSnapshot({ ...store, ...park }),
    readParkedApprovalOps: async (step) =>
      toParkedApprovalOps(
        await readParkedPendingOperations({ ...store, ...step }),
      ),
    persistRecoveredPark: (park) =>
      commitRecoveredPark({ ...store, signer, mailboxAddress, ...park }),
  };
}

export interface SidecarStepBuildEnvDeps {
  /**
   * Host path the step stores and workspaces are under: the stores in
   * `isogit`'s runtime, the workspaces on the host.
   */
  dataDir: string;
  isogit: IsogitStorage;
  workflowRunRepoId: RepoId;
  /**
   * Proxy workflow-run substrate, ref, and principal a step's durable state
   * is committed through.
   */
  substrate: RepoStore;
  workflowRunRef: string;
  principal: Principal;
  signer: (payload: string) => Promise<string>;
  /**
   * The deployment's one top-level run. Every step's durable state
   * lives under it, at the key of the step's place, whichever run the step
   * runs in.
   */
  topLevelRunId: string;
  /**
   * Deployment mailbox address the supervisor threaded into the child
   * (`MAILBOX_ADDRESS`). Used as the step agent's outbound mail `address`:
   * the supervisor signs the agent's
   * outbound mail as this address through the host transport (OUTBOUND
   * half of mailbox ownership, §3a). For the single-agent deploy this is
   * the run address the host registered the agent's `CryptoProvider`
   * against.
   */
  mailboxAddress: string;
  /**
   * Child-side outbound-mail bridge over the upstream control channel
   * (OUTBOUND half of mailbox ownership, §3a). The per-step env builder
   * wraps it in a supervisor-backed `MessageTransport` it supplies as
   * the step agent's `env.transport`; the agent's mail tools call
   * `transport.send`, which routes through the bridge to the supervisor
   * for the actual signed send. The step agent never holds the signing
   * key.
   */
  outboundMailBridge: ChildOutboundMailBridge;
  /**
   * Composes mail signed as `mailboxAddress`, offered to the step's
   * tools as the `mail.signer` capability. Every agent step's tools get
   * it.
   */
  mailSigner: MailSigner;
  /**
   * Inbound surface for the step agent's supervisor-backed transport
   * (INBOUND half of mailbox ownership, §3b). Bundles the shared mailbox
   * watch registry (the same instance the child's control loop fires
   * `mailbox.notify` into), the mutation bridge for flag writes and expunge,
   * and the call bridge for every other mailbox method. The step agent's
   * mail tools ask the supervisor through it, in the top-level build and in
   * a spawned child's build alike.
   */
  inbound: SupervisorBackedTransportInbound;
  /**
   * Adapter registry the step agent resolves inference adapters through.
   * The child builds this eagerly at boot from the validated
   * `SIDECAR_ADAPTER_MANIFEST` (built-ins merged with operator custom
   * adapters) and the env builder sets it on `env.deps`, so a step whose
   * source names a custom provider resolves in the child exactly as it
   * does on the sidecar main path. Without it the step agent would fall
   * back to `createAgent`'s built-ins-only default and a custom-provider
   * source would fail to resolve at run time.
   */
  adapters: AdapterRegistry;
  /**
   * The materialized workflow-definition closure (`env.closure`). The
   * invoker loads each step agent's declared plugin packages
   * (`req.agent.plugins`) from it as direct dependencies of the workflow
   * package, no re-download, and feeds the resulting plugin factories into
   * the per-step plugin chain. A
   * plugin package contributes no agent-visible tool factory, so this closure
   * load is the only channel that reaches an `env.plugins` a source workflow's
   * posix bundle consumes.
   */
  closure: WorkflowClosure;
  /**
   * Director registry each step env carries. Required: the source-ref lineage
   * supplies the closure-composed registry so a step agent's `director` ref
   * resolves against a custom director shipped by the workflow package or
   * one of its direct dependencies. Tests pass
   * `createDefaultDirectorRegistry()` explicitly rather than inheriting a
   * silent built-ins fallback.
   */
  directors: DirectorRegistry;
  /**
   * Optional host-side workspace preparation (e.g. creating a host directory
   * for POSIX tools). Omitted on hosts without local workspaces.
   */
  prepareWorkspace?: (workdir: string) => Promise<void>;
}

/**
 * Materialize the plugin factories a source-ref step agent declares
 * (`req.agent.plugins`) from the workflow's frozen closure. Returns an
 * empty list when the agent declares no plugins.
 *
 * The closure was already materialized by the deploy-side apply, so this
 * is a load-only pass -- no re-download -- resolving each plugin package as
 * a direct dependency of the workflow package and collecting its
 * `definePlugin` factories.
 */
async function materializeSourcePluginFactories(
  deps: SidecarStepBuildEnvDeps,
  req: StepInvokeRequest,
): Promise<readonly AnnotatedPluginFactory[]> {
  const plugins = req.agent.plugins ?? [];
  if (plugins.length === 0) {
    return [];
  }
  return loadWorkflowPluginFactoriesFromClosure({
    closure: deps.closure,
    plugins,
  });
}

/**
 * Build the step-invoker `buildEnv` callback the workflow-host's
 * adapter consumes. Pulled out of `createSidecarSubstrateFactory` so
 * the per-step env construction is observable without standing up the
 * full substrate.
 *
 * The closure takes the per-step source table as the `stepSources`
 * argument of each build, derives the `stepId` / `runId` / `attempt`
 * from the runtime's `AuthorizeContext`, resolves the per-step
 * `InferenceSource` from that table, and stands up
 * a per-step isogit `ContextStore` (also serving as the audit store)
 * plus a per-step workspace directory rooted under the run. A
 * construction failure (mkdir, isogit init) surfaces here rather than
 * being papered over with a stub, because every agent step runs a real
 * agent against real storage.
 *
 * A step's build returns the connector conversation over the store it
 * opened for the invocation, which sends replies through the outbound
 * bridge and whose `settle` commits the store to the substrate.
 */
export function createSidecarStepBuildEnv(
  deps: SidecarStepBuildEnvDeps,
): (
  req: StepInvokeRequest,
  stepSources: StepSources,
  credentialContext?: SidecarStepCredentialContext,
) => Promise<StepBuild> {
  return async (
    req: StepInvokeRequest,
    stepSources: StepSources,
    credentialContext?: SidecarStepCredentialContext,
  ): Promise<StepBuild> => {
    const resolveStepInferenceSource =
      createStepInferenceSourceResolver(stepSources);
    const { stepId, runId, attempt } = req.authzContext;
    if (stepId === undefined) {
      throw new Error(
        "sidecar workflow-child step invoker buildEnv: AuthorizeContext.stepId is required for per-step InferenceSource resolution; the workflow runtime must populate stepId on every step-originated invocation",
      );
    }
    if (runId === undefined) {
      throw new Error(
        "sidecar workflow-child step invoker buildEnv: AuthorizeContext.runId is required to root per-step storage under the run; the workflow runtime must populate runId on every step-originated invocation",
      );
    }
    if (attempt === undefined) {
      throw new Error(
        "sidecar workflow-child step invoker buildEnv: AuthorizeContext.attempt is required to root per-step storage per attempt; the workflow runtime must populate attempt on every step-originated invocation",
      );
    }
    const sources = resolveStepInferenceSource(stepId);
    // The resolver's arktype guarantees a non-empty chain; assert it here so
    // the reactor's initial-source pin (element 0) is a checked fact rather
    // than an unchecked index.
    const activeSource = sources[0];
    if (activeSource === undefined) {
      throw new Error(
        `sidecar workflow-child step invoker buildEnv: empty InferenceSource chain pinned for stepId ${JSON.stringify(stepId)}`,
      );
    }

    // Root the per-step scratch (the workspace) per run/step/attempt: each
    // turn builds the agent over its attempt's scratch. A spawned run's
    // whole `runs/<runId>/` subtree is reclaimed when the run's terminal
    // event is durable. The top-level run's subtree is kept until allocation cleanup.
    const attemptScratch = {
      dataDir: deps.dataDir,
      workflowRunRepoId: deps.workflowRunRepoId,
      runId,
      stepId,
      attempt,
      path: deps.isogit.normalizedRuntime.path,
    };
    const storeDir = stepStorageRoot(attemptScratch);
    // Conversation storage. Every agent step's conversation is committed to
    // its state directory in the workflow-run substrate (design §3c) and
    // restored from there before the agent's reactor loads, so it survives a
    // child respawn and a move to a replacement host. The state directory
    // belongs to the step's place, under the deployment's top-level run,
    // whichever run the step runs in. A step opens a store per invocation
    // over the per-attempt local store, and stamps the state with the
    // invocation. An approval resume names the gate it resumes, so it
    // also continues a park on that gate in state with no stamp.
    // Its conversation's `settle` commits it once the turn settles, so the
    // next invocation of the step's place, or a resume of the same
    // invocation, continues the conversation that turn left. The workdir and
    // tools stay local.
    const store = await createDurableConversationStore({
      isogit: deps.isogit,
      localStoreDir: storeDir,
      signer: deps.signer,
      substrate: deps.substrate,
      workflowRunRepoId: deps.workflowRunRepoId,
      workflowRunRef: deps.workflowRunRef,
      principal: deps.principal,
      runId: deps.topLevelRunId,
      stepId: stepPlaceKey(req.place),
      lifetime: {
        invocation: { runId, stepId, attempt },
        ...(req.resume !== undefined
          ? { resumes: req.resume.correlationId }
          : {}),
      },
      mailboxAddress: deps.mailboxAddress,
    });
    await store.restoreFromSubstrate();
    const storage = store.storage;

    // Resume keying assertion (correct-by-construction guard for
    // the resume-attempt invariant documented on `stepStorageRoot`). An
    // APPROVAL resume re-invocation delivers the correlated decision to the
    // reactor, which rehydrates its gate from THIS store's pending
    // operations. A re-dispatchable ask-rail approval gate carries a
    // `suspendedCall` (the call the approval re-runs); an async-tool pending
    // marker shares `kind: "approval"` but has no `suspendedCall`, and on
    // resume the reactor clears its gate WITHOUT re-running the approved
    // call. So the resume must find a `suspendedCall`-bearing op for its
    // correlationId, mirroring the reactor's own discriminator. Three failure
    // modes make that false: the runtime reopened the wrong `attempt`'s
    // store (`stepStorageRoot` above), so no pending op matches at all and
    // the reactor comes up gateless -- a silent forever-hang; the only
    // match is an async marker, so the gate clears and the approved call is
    // silently skipped; or the committed state carries another invocation's
    // stamp, so the store rolled it back and dropped the gate. Make each
    // loud here, at the single seam that both
    // opened the store AND knows an approval resume must find its gate,
    // rather than letting it surface as a hang or a skipped call.
    if (req.resume !== undefined) {
      const resumeCorrelationId = req.resume.correlationId;
      const loaded = await storage.load();
      const hasPendingGate = loaded.pendingOperations.some(
        (op) =>
          op.correlationId === resumeCorrelationId &&
          op.suspendedCall !== undefined,
      );
      if (!hasPendingGate) {
        throw new Error(
          `sidecar workflow-child step invoker buildEnv: resume of step ${JSON.stringify(stepId)} (run ${JSON.stringify(runId)}, attempt ${String(attempt)}) reopened a ContextStore with no re-dispatchable approval gate for correlationId ${JSON.stringify(resumeCorrelationId)}. The local store is per invocation, keyed by run, step and attempt (${storeDir}), and the durable conversation is keyed by the step's place; a resume that finds no suspendedCall-bearing pending operation here means it reopened the wrong attempt's store (the reactor would come up gateless and the decision would correlate against nothing), matched only an async pending marker (the reactor would clear the gate without re-running the approved call), or found the committed state of the step's place stamped by another invocation, so the store rolled that state back and dropped its pending operations. This is a keying violation, not a recoverable state.`,
        );
      }
    }

    const workdir = stepWorkspaceDir(attemptScratch);
    if (deps.prepareWorkspace !== undefined) {
      await deps.prepareWorkspace(workdir);
    }

    // Assemble the step's tool runtime from the step agent's OWN evaluated tool
    // factories. The child holds the live re-verified `WorkflowDefinition`, and
    // the runtime threads each step's live agent in as `req.agent`, so
    // `req.agent.toolFactories` are the real callable `AnnotatedToolFactory`s,
    // bare-named. `factoryId` is the factory's bundle `id` (the credential
    // Gate-2 key), and its `defineTool` declaration feeds the declared-versus-
    // bound check; a mail/plain tool declares no credentials, so it stays inert.
    // Plugin factories -- which have no agent slot -- are materialized separately
    // from the frozen closure the child already holds
    // (`materializeSourcePluginFactories`), and the per-step plugin chain wires
    // them onto `env.plugins`.
    const stepTools: StepToolRuntime = {
      factories: sourceStepToolFactories(req.agent.toolFactories),
      pluginFactories: await materializeSourcePluginFactories(deps, req),
    };

    // Supervisor-backed transport for the step agent's mail tools (both
    // halves of mailbox ownership, §3a OUTBOUND and §3b INBOUND). Outbound
    // (`send`) routes over the control IPC to the supervisor, which performs
    // the actual signed send through the host transport as `address`.
    // `address` is the deployment mailbox address: the same identity the host
    // registered the agent's `CryptoProvider` against, so the outbound mail
    // carries the agent's signature with parity to the in-process path.
    // Inbound (`deps.inbound`) forwards every mailbox method other than `send`
    // to the supervisor. The mail tools reach this transport through the
    // `mail.transport` capability below, not through `env.transport`.
    const transport = createSupervisorBackedTransport(
      deps.outboundMailBridge,
      deps.mailboxAddress,
      deps.inbound,
    );

    // The host owns capability assembly: it builds the RuntimeCapabilities
    // bag here (`mail.transport` and `mail.signer`) and puts it on
    // `env.capabilities`,
    // so a bundle consumes the assembled bag rather than re-wrapping a raw
    // env key of its own. `@intx/tools-mail`'s sidecar bundle (`requires:
    // ["capabilities", "address"]`) resolves `mail.transport` from it.
    const capabilities = createHarnessRuntimeCapabilities({
      transport,
      signer: deps.mailSigner,
    });

    // The step env carries the keys the posix and mail bundles declare beyond
    // `BaseEnv`, and the `satisfies` check holds it to both bundles' env
    // types, so a key a bundle renames fails the type check here. `toolCwd`
    // is the working tree the posix tools operate on; `capabilities` is what
    // the mail bundle reads; `transport` remains a raw env surface for tool
    // packages that read it directly. `address` is observability-only. These
    // widen the returned `StepEnvBase` structurally, which the build's `env`
    // (`StepEnvBase`) accepts (a wider object is assignable to the narrower
    // type).
    const env = {
      // Feed the reactor the step's full ordered failover chain and pin
      // its initial source to element 0. The reactor resolves the initial
      // source by id and fails over forward through `sources`, so this
      // restores cross-source failover inside the workflow-child.
      sources,
      defaultSource: activeSource.id,
      storage,
      workdir,
      // The per-step workspace is both the lock boundary and the tree the
      // filesystem tools operate on; a deployed step gets a throwaway
      // scratch dir, so the two coincide.
      toolCwd: workdir,
      audit: storage,
      directors: deps.directors,
      // Resolve inference adapters through the child's boot-built
      // registry (built-ins + operator custom adapters), so a
      // custom-provider step source resolves in the child the same way
      // it does on the sidecar main path rather than hitting
      // `createAgent`'s built-ins-only default.
      deps: createDependencies(deps.adapters),
      transport,
      address: deps.mailboxAddress,
      capabilities,
      // Inference resolves its source's secret from the SAME live cell binding
      // credentials resolve from, by `credentialId`, so the step's sources
      // carry no inline key and the child never holds the cipher key.
      ...(credentialContext !== undefined
        ? {
            readCurrentMaterial: createInferenceCredentialResolver(
              credentialContext.materialCell,
            ),
          }
        : {}),
    } satisfies Omit<PosixToolEnv & MailToolEnv, "authorize"> & {
      transport: MessageTransport;
    };
    // Carry the tool runtime to the tool-bearing
    // `agentFactory` via the env's symbol-keyed slot. The step-invoker
    // adapter spreads this env (`{ ...envBase, authorize }`) before
    // handing it to `agentFactory`; object spread preserves own
    // symbol-keyed properties, so the slot survives the spread.
    attachStepTools(env, stepTools);
    // Attach the credential wiring so the `agentFactory` can assemble each
    // bundle's consumer-scoped `credentials` capability. Grants are wired as a
    // THUNK, resolved only when a factory actually needs a capability -- a
    // step with no credential-consuming factory never reads them, so a
    // self-discovery resume that precedes the grants barrier does not fault on
    // a missing snapshot. Omitted when no credential context was
    // threaded, in which case a credential-consuming tool fails closed and loud
    // at its own `resolve("credentials")`.
    if (credentialContext !== undefined) {
      attachStepCredentialWiring(env, {
        materialCell: credentialContext.materialCell,
        resolveGrants: stepGrantsResolver(credentialContext, stepId),
        providers: credentialContext.providers,
      });
    }
    const conversation = createStoreStepConversation(store, (message) =>
      deps.outboundMailBridge.submit(deps.mailboxAddress, message),
    );
    return { env, conversation };
  };
}

/**
 * Real per-step invoker for a spawned child's steps -- a childWorkflow child
 * and an onTrigger section body alike. It widens the workflow-runtime
 * `StepInvoker` with the child's credentials-backed `authorize` (the seam that
 * resolves each tool call against the run's grants), the child's own per-step
 * inference sources (built fresh per spawn from the env-delivered body
 * sources, disjoint from the top-level's table), and the parent run's
 * `onEvent` funnel (so the child's live inference events reach the hub
 * timeline).
 */
export type SidecarChildStepInvoker = (
  req: StepInvokeRequest,
  authorize: WorkflowAuthorizeFn,
  stepSources: StepSources,
  onEvent: (event: InferenceEvent) => void,
  credentialContext?: SidecarStepCredentialContext,
) => Promise<StepInvokeResult>;

/**
 * Inputs required to construct the sidecar's in-process child runtime.
 * Lifted out of `createSidecarSubstrateFactory` so the implementation
 * is exercisable in isolation (the co-located test wires a hand-built
 * substrate/principal/scheduler/invokeStep against this surface).
 *
 * Sub-namespace scoping: the child runtime is invoked with
 * `runId: childRunId`. The runtime body threads that id through every
 * `repoStore.read/append/subscribe` call, every `blobs.recordOutput`
 * call, and every `signalChannel.deliver/awaitNext` call. The host-
 * adapter implementations (`createWorkflowRunRepoStore`,
 * `createWorkflowRunBlobSubstrate`, `createWorkflowHostSignalChannel`)
 * each compute their on-disk path as `runs/<runId>/...` against the
 * supplied workflow-run repo. The net effect is that the child's
 * events land under `runs/<childRunId>/events/<seq>.json` of the
 * parent's workflow-run repo, sibling to the parent's own
 * `runs/<parentRunId>/...` subtree.
 *
 * Substrate identity: the child reuses the parent's wrapped `RepoStore`
 * (the workflow-run pack-pushing wrap installed by the factory) so a
 * successful child write fires the same hub pack push the parent's
 * writes do. The substrate's signing principal (a workflow-process
 * principal scoped to the parent's anchorRunId) is reused verbatim
 * because the child runs under the same supervisor authority.
 */
interface SidecarRunChildDeps {
  /** Wrapped workflow-run substrate (the factory's `substrate`). */
  substrate: RepoStore;
  /**
   * The step store's approval snapshot read, so a nested run's resume can
   * relay an approval its own body parked and it never relayed.
   */
  loadParkedApproval?: LoadParkedApproval;
  /**
   * The step store's pending approval read and recovered-park write, so a
   * nested run's step that crashed after it stored its approval park
   * re-commits that park on resume, as a top-level step does.
   */
  readParkedApprovalOps?: ReadParkedApprovalOps;
  persistRecoveredPark?: PersistRecoveredPark;
  /**
   * Reclaim the local storage of a spawned run once its terminal event is
   * durable (see `createRunStorageCleanup`). Every handle this factory
   * builds, a loop iteration's included, calls it from its teardown, at
   * every depth, and only when the run's `complete` resolves. It must not
   * reject.
   */
  cleanupRunStorage: (runId: string) => Promise<void>;
  /** Workflow-run repo identifying the parent's deployment. */
  workflowRunRepoId: RepoId;
  /** Workflow-run ref the child reads/writes against. */
  workflowRunRef: string;
  /** Principal the child presents on every substrate operation. */
  principal: Principal;
  /** Host-process scheduler singleton; shared with the parent. */
  scheduler: Scheduler;
  /**
   * Step invoker the child runtime delegates per-step invocations to.
   *
   * The in-process child runs a WorkflowDefinition whose stepIds are
   * disjoint from the parent's. The parent's
   * `STEP_INFERENCE_SOURCES`-pinned `buildStepEnv` knows only the
   * parent's stepIds and throws on any other id; routing the child's
   * step invocations through that closure surfaces a misleading
   * "no InferenceSource pinned" error for every child step. Callers
   * therefore supply a SEPARATE invokeStep for the child. The substrate
   * factory's default (`childInvokeStep` in
   * `createSidecarSubstrateFactory`) runs a real, tool-bearing agent
   * against the child's own staged sources; a test may inject its own.
   * One invoker serves every spawned child's steps -- a childWorkflow
   * child, an onTrigger section body, and a body's own grandchildren --
   * because each of them runs real inference and so must be able to call
   * tools.
   *
   * The invoker receives the child's credentials-backed `authorize`
   * alongside the request, mirroring the workflow-process child's
   * `ChildStepInvoker`: the runtime body calls `env.invokeStep` with the
   * request only, so the invoker -- not the runtime -- is the seam that
   * gates each tool call against the run's grants.
   */
  invokeStep: SidecarChildStepInvoker;
  /**
   * Every spawned body's plaintext inference-source table, keyed by definition
   * id, decrypted sidecar-side from the run record and delivered through the
   * spawn env. Each body path resolves its own table from here by definition id,
   * so the child never holds the sidecar cipher key. A body whose id is absent --
   * a deployment restored from a legacy record written before body sources moved
   * into the record -- falls back to the `dataDir` file in the child's runtime.
   */
  bodySources: BodyInferenceSources;
  /**
   * Sidecar data dir. The legacy fallback for a body absent from `bodySources`
   * reads its `assets/workflow/<childRef>/sources.json`; the terminal
   * childWorkflow / body paths resolve per-step storage under it. Required.
   */
  dataDir?: string;
  /** Storage the files under `dataDir` live in. */
  isogit: IsogitStorage;
  /**
   * Grant evaluator the child's credentials-backed `authorize` delegates
   * each `(resource, action)` decision to. The parent factory owns the
   * sidecar's grant-rule grammar and supplies its adapter here so the
   * child resolves authorization against the same evaluator the parent's
   * steps use.
   */
  evaluateGrants: GrantEvaluator;
  /**
   * Sidecar-static credential provider registry, shared with the top level.
   * The child's build combines it with the run's live material cell and the
   * child's capped grants to assemble each bundle's consumer `credentials`
   * capability, and to resolve its inference source secret against the same
   * material.
   */
  credentialProviders: CredentialProviderRegistry;
  /** Director registry the child runtime uses. Required; tests pass `createDefaultDirectorRegistry()` explicitly. */
  directors: DirectorRegistry;
  /** The signer behind each body action's `perform` scope `mailSigner`. */
  mailSigner: MailSigner;
  /**
   * The materialized workflow-definition closure (`env.closure`), the
   * source-ref lineage's only closure.
   * `buildChildRunEnv` loads the child body's declared plugin tool definitions
   * from it so a plugin-contributed `tool:<name>` the child loads is declared
   * when capping the child's inherited grants, and loads `interchange.actions`
   * when this body can reach an action. A body that declares neither a plugin
   * nor an action needs no closure read.
   */
  closure: WorkflowClosure;
  /** Clock for timestamp generation; defaults to `() => new Date()`. */
  clock?: () => Date;
  /**
   * Random id generator for run ids, signal ids, timer ids; defaults to
   * a monotonic counter combined with a random suffix.
   */
  newId?: (prefix: string) => string;
  /**
   * The child-grant cap. Production passes the `child-grants` functions, and
   * tests replace them to observe or fix the cap's inputs and output.
   */
  collectDeclaredResources: typeof collectDeclaredResources;
  collectDeclaredCredentialConsumers: typeof collectDeclaredCredentialConsumers;
  filterGrantsToDeclaredResources: typeof filterGrantsToDeclaredResources;
}

/**
 * Construct the `RunChildWorkflow` callback the spawn-child adapter
 * delegates to. The returned callback, when invoked with the parent
 * runtime's attribution + the parent-allocated `childRunId` + the
 * resolved `WorkflowDefinition`, builds a fresh `WorkflowRuntimeEnv`
 * scoped to `childRunId` and returns a live handle. The parent drives
 * the child across its parks. The child run stays unaddressable.
 *
 * Abort propagation: the parent-supplied `signal` is the handle's
 * local-abort seam. If it aborts -- mid-flight or pre-aborted -- the
 * child's own cancel controller aborts, an in-flight step fails, and the
 * handle's terminal is `"failed"`. There is no durable `CancelRequested`:
 * an in-process child writes through the proxy substrate and cannot sign
 * the supervisor cancel one would require.
 *
 * Resource lifecycle: the child's per-run signal channel is stopped when the
 * child settles, from the handle's cleanup, so `resume` and `deliverSignal`
 * can still write while a park is open. The same cleanup reclaims the run's
 * local storage when the child's terminal event is durable. The blob
 * substrate, repo store, and scheduler entries are
 * either per-call (no handle to dispose) or shared with the parent
 * (the scheduler).
 */
export function createSidecarRunChild(
  deps: SidecarRunChildDeps,
): RunChildWorkflow {
  const clock = deps.clock ?? defaultClock;
  const newId = deps.newId ?? defaultNewId;
  // No `controlPlanePrincipal`: an in-process child tears down through the
  // runtime's local-abort seam (the handle aborts the child controller), not a durable
  // `CancelRequested`, so it never writes a control-plane cancel this repo store
  // would have to sign. Run-body events use the workflow-process `principal`.
  // Created once and shared across every child this factory spawns (the
  // runtime scopes reads/subscribes by runId), so sibling and grandchild
  // spawns route through one repo-store handle rather than a fresh one each.
  const repoStore = createWorkflowRunRepoStore({
    substrate: deps.substrate,
    repoId: deps.workflowRunRepoId,
    principal: deps.principal,
    ref: deps.workflowRunRef,
  });
  // Self-referential `RunChildWorkflow` so a child env's recursive
  // `spawnChild` (built via `createInMemorySpawnChild` in `buildChildRunEnv`)
  // can route grandchild spawns back through the same adapter. Each invocation
  // builds a per-runId env that itself wires a `spawnChild` slot whose
  // `runChild` is this same `runChild` constant -- the recursion bottoms
  // out when a rung's `WorkflowDefinition` has no `childWorkflow`
  // primitive. Sub-namespace scoping continues to hold at every depth
  // because `childRunId` flows verbatim into the per-rung
  // `blobs`/`signalChannel` and the handle's run, keeping every rung's
  // events under `runs/<runId>/...` of the parent's workflow-run repo.
  const runChild: RunChildWorkflow = async (
    {
      definition,
      childRunId,
      input,
      parentRunId,
      signal,
      depth,
      maxChildSpawnDepth,
      stepPathPrefix,
      resumeFromEvents,
    },
    onEvent,
    inherited,
  ) => {
    const {
      env,
      signalChannel,
      definition: rewrittenDefinition,
    } = await buildChildRunEnv({
      deps,
      clock,
      newId,
      repoStore,
      runChild,
      definition,
      childRunId,
      parentRunId,
      onEvent,
      // The parent drives this child across its parks and relays each one
      // down onto this channel. The child run itself stays unaddressable.
      hasUpstreamSignalResolver: true,
      ...(inherited !== undefined ? { inherited } : {}),
    });
    // Thread this rung's depth/ceiling into the child run so its own
    // childWorkflow spawns keep counting against the tree-wide bound (the
    // guard lives in the runtime's runChildWorkflow). Without this the
    // in-process sidecar recursion would reset to depth 0 each rung.
    // A parent abort tears the child down through the handle's local-abort
    // seam, not a control-plane cancel: the in-process child writes through
    // the workflow-run PROXY substrate, which cannot sign the supervisor
    // `CancelRequested` a cancel needs (the kind handler refuses a
    // workflow-process-signed cancel). Local teardown aborts the child's own
    // controller directly, so an in-flight step fails and the child settles
    // `failed` under its own principal, with no durable cancel.
    // The channel stays up until the child settles. `resume` and
    // `deliverSignal` still write to it while a park is open.
    return createSuspendableChildHandle(env, {
      definition: rewrittenDefinition,
      childRunId,
      input,
      depth,
      maxChildSpawnDepth,
      stepPathPrefix,
      ...(resumeFromEvents !== undefined ? { resumeFromEvents } : {}),
      signal,
      cleanup: createSpawnedRunCleanup({
        signalChannel,
        cleanupRunStorage: deps.cleanupRunStorage,
        childRunId,
      }),
    });
  };
  return runChild;
}

/**
 * Construct the `RunSuspendableChild` callback the suspendable-spawn
 * adapter delegates to. Like {@link createSidecarRunChild}, it returns a
 * live {@link SuspendableChildHandle}. The caller (`runOnTrigger`) drives
 * that handle across the body's approval parks.
 *
 * Park surfacing: the built env's `onPark` sink translates the child body's
 * control-plane parks into the handle's `next()` stream. An `"approval"`
 * park is queued for the caller to proxy up on the same correlation; the
 * caller's granted decision returns through `resume`, which delivers it on
 * the child's own signal channel so the parked step unblocks. No current
 * body parks on a control-plane `"input"` channel: definition validation
 * rejects a nested onTrigger and `runStep` refuses a step-level input park.
 * Such a park can come only from a run log that holds one. The caller proxies approvals only, so
 * nothing would ever deliver that input and the child would park forever.
 * Rather than drop the park and hang, `onPark` surfaces it as a hard error
 * on `next()` and tears the child down locally so the section run ends
 * loudly (failed). The `childWorkflow` handle from
 * {@link createSidecarRunChild} rejects an input park the same way.
 *
 * Signal-channel lifecycle: the channel stays up until the child settles,
 * so `resume` can deliver on an open park. Teardown is the handle's
 * cleanup, the same place {@link createSidecarRunChild} stops its channel
 * and reclaims the run's local storage.
 * That runs when the run settles: normal completion, a parent-abort local
 * teardown, an illegal-input-park local teardown, or a runtime failure. The
 * storage reclaim runs only when the terminal event is durable. Stopping the channel on each `next()` would drop it
 * when a parent abort makes `runOnTrigger` stop calling `next()` mid-park.
 *
 * Abort propagation: the parent-supplied `signal` tears the body down through
 * `createSuspendableChildHandle`'s local-teardown seam -- the in-process body
 * runs under the `workflow-process` principal and cannot sign the control-plane
 * `CancelRequested` a durable cancel needs, so on abort its own step fails and
 * the run settles `failed` (not `cancelled`), and the terminal-tied teardown
 * runs.
 */
export function createSidecarSpawnSuspendableChild(
  deps: SidecarRunChildDeps,
): RunSuspendableChild {
  const clock = deps.clock ?? defaultClock;
  const newId = deps.newId ?? defaultNewId;
  // No `controlPlanePrincipal`: an in-process body tears down through the shared
  // handle's local-abort seam (`createSuspendableChildHandle`), not a durable
  // `CancelRequested`, so it never writes a control-plane cancel this repo store
  // would have to sign. Run-body events use the workflow-process `principal`.
  const repoStore = createWorkflowRunRepoStore({
    substrate: deps.substrate,
    repoId: deps.workflowRunRepoId,
    principal: deps.principal,
    ref: deps.workflowRunRef,
  });
  // A body's own `childWorkflow` grandchildren use this same live handle:
  // `buildChildRunEnv` wires the body env's `spawnChild` to
  // `createSidecarRunChild`, so a park inside the grandchild relays through
  // the body. A nested onTrigger inside a body still fails loud.
  // `spawnSuspendableChild` is not wired on a body env.
  const runChild = createSidecarRunChild(deps);

  return async (
    {
      definition,
      childRunId,
      input,
      parentRunId,
      signal,
      depth,
      maxChildSpawnDepth,
      stepPathPrefix,
      resumeFromEvents,
    },
    onEvent,
    inherited,
  ) => {
    const {
      env: baseEnv,
      signalChannel,
      definition: rewrittenDefinition,
    } = await buildChildRunEnv({
      deps,
      clock,
      newId,
      repoStore,
      runChild,
      definition,
      childRunId,
      parentRunId,
      // The live event sink is always threaded (both a body step and a
      // grandchild childWorkflow step run a real agent). The body's own steps
      // and its childWorkflow grandchildren, built via the internal
      // `createSidecarRunChild(deps)` above, both run through the tool-bearing
      // `deps.invokeStep`.
      onEvent,
      // The run's live credential-material cell so the body's inference resolves
      // its source secret against the parent's current delivery; a grandchild
      // spawned from the body inherits it through the recursive spawnChild.
      //
      // Park-aware: the container drives this body across its parks and relays
      // a decision back down onto the body's own channel, so a park here is
      // answerable even though the body run carries no address of its own.
      hasUpstreamSignalResolver: true,
      ...(inherited !== undefined ? { inherited } : {}),
    });

    return createSuspendableChildHandle(baseEnv, {
      definition: rewrittenDefinition,
      childRunId,
      input,
      depth,
      maxChildSpawnDepth,
      stepPathPrefix,
      ...(resumeFromEvents !== undefined ? { resumeFromEvents } : {}),
      signal,
      cleanup: createSpawnedRunCleanup({
        signalChannel,
        cleanupRunStorage: deps.cleanupRunStorage,
        childRunId,
      }),
    });
  };
}

/**
 * Read the parent run's grants, cap them to what the child body declares
 * (`capInputs`), and stage the capped set as the child run's own
 * `runs/<childRunId>/grants.json`, which lands in the commit of the child's
 * first events -- the file the next spawn hop (a childWorkflow grandchild)
 * reads back as its ceiling. Returns the capped grants so a caller building a fresh child env can
 * also key its credentials snapshot on them.
 *
 * `capInputs` MUST collect from the PRE-rewrite body, its childWorkflow
 * grandchildren still INLINE: both collectors skip a `{ ref }` body, so a rewritten
 * definition would drop the grandchild's declared resources and the factories
 * only its inline body instantiates, and under-authorize it. Every birth path
 * stages a run's grants file, so a
 * missing parent file is a defect, not a run that legitimately holds none --
 * fail closed. The cap only removes rules (the parent stays the ceiling),
 * matching the top level's "authority bounded by declared capabilities" model.
 *
 * The grants file is the child's birth record, and the input that the birth
 * record of a later spawn from this child (a childWorkflow grandchild or a
 * loop iteration) is filtered from. No inherited run authorizes against the
 * file: a child authorizes against its parent's current grants under its cap
 * (`createInheritedGrantsResolver`), so a grant that the top-level run loses
 * leaves a running child on its next tool call or step.
 *
 * The grants file is WRITE-ONCE per run, so this reads back an existing
 * `runs/<childRunId>/grants.json`, or the grants staged for a run whose
 * first events have not landed, rather than computing them again. A born run
 * stages its grants on the event adapter, and the file lands in the same
 * commit as the run's first events (`stageRunGrants`), so a fresh child-env
 * caller keys its credentials snapshot on the grants the file holds.
 */
async function capAndStageChildGrants(args: {
  deps: SidecarRunChildDeps;
  childRunId: string;
  parentRunId: string;
  // Called only when the grants file is born, so a read-back costs nothing.
  capInputs: () => Promise<ChildCapInputs>;
}): Promise<readonly unknown[]> {
  const { deps, childRunId, parentRunId } = args;
  const existingChildGrants =
    readStagedRunGrants(deps.substrate, deps.workflowRunRepoId, childRunId) ??
    (await readRunGrants({
      repoStore: deps.substrate,
      anchorRunId: deps.workflowRunRepoId.id,
      runId: childRunId,
    }));
  if (existingChildGrants !== undefined) return existingChildGrants;
  const parentGrants = await readRunGrants({
    repoStore: deps.substrate,
    anchorRunId: deps.workflowRunRepoId.id,
    runId: parentRunId,
  });
  if (parentGrants === undefined) {
    throw new Error(
      `sidecar runChild: parent run ${parentRunId} has no grants file at ${workflowRunGrantsPath(parentRunId)}; refusing to spawn child ${childRunId} under-authorized`,
    );
  }
  const { declaredResources, credentialConsumers } = await args.capInputs();
  const childGrants = deps.filterGrantsToDeclaredResources(
    parentGrants,
    declaredResources,
    credentialConsumers,
  );
  stageRunGrants(
    deps.substrate,
    deps.workflowRunRepoId,
    childRunId,
    childGrants,
  );
  return childGrants;
}

// What a child body declares: the inputs of its grant cap.
type ChildCapInputs = {
  declaredResources: ReadonlySet<string>;
  credentialConsumers: ReadonlySet<string>;
};

/**
 * Collect a child body's cap inputs. `definition` MUST be the PRE-rewrite
 * body, for the reason `capAndStageChildGrants` states.
 */
async function collectChildCapInputs(
  deps: SidecarRunChildDeps,
  definition: WorkflowDefinition,
): Promise<ChildCapInputs> {
  const pluginDefs = await loadWorkflowPluginToolDefinitionsFromClosure({
    closure: deps.closure,
    plugins: collectDeclaredPluginNames(definition),
  });
  return {
    declaredResources: deps.collectDeclaredResources(
      definition,
      deps.directors,
      pluginDefs,
    ),
    credentialConsumers: deps.collectDeclaredCredentialConsumers(
      definition,
      deps.directors,
      pluginDefs,
    ),
  };
}

/**
 * The grants of a live child run that inherits from the run that spawns it:
 * its cap applied to its parent's current grants. The result is what a new
 * spawn of the same body would get, so a parent grant that is removed,
 * regained, or changed (an effect, a condition, or a standing decision)
 * reaches the child on its next tool call or step. The cap only removes
 * rules, so the child never holds more than its parent.
 *
 * Each rung filters its own parent's current grants, not the top-level
 * run's. A grandchild's declared resources are not always a subset of its
 * parent's: an inline child's own triggers and `mailAccept` add declared
 * resources that its parent's capability walk does not fold in. Filtering the
 * top-level grants directly could then give a grandchild an `allow` that its
 * parent does not hold.
 *
 * `read` returns the child's capped grants, for a grandchild to inherit, and
 * `resolve` returns them for one of the child's steps. The filter runs again
 * only when the parent's array object changes, and the child returns the same
 * array until then, so a grandchild's cache keys on it in turn. A read that
 * the parent cannot serve (a top-level run with no active snapshot) throws,
 * and `resolve` names the step in the error.
 */
function createInheritedGrantsResolver(args: {
  parentGrants: RunGrantsReader;
  childSnapshot: CredentialsSnapshot;
  capInputs: ChildCapInputs;
  filterGrantsToDeclaredResources: SidecarRunChildDeps["filterGrantsToDeclaredResources"];
}): { read: RunGrantsReader; resolve: StepGrantsResolver } {
  let cached:
    | {
        parent: readonly unknown[];
        grants: readonly unknown[];
        resolve: StepGrantsResolver;
      }
    | undefined;
  const current = () => {
    const parent = args.parentGrants();
    if (cached?.parent !== parent) {
      const grants = args.filterGrantsToDeclaredResources(
        parent,
        args.capInputs.declaredResources,
        args.capInputs.credentialConsumers,
      );
      cached = {
        parent,
        grants,
        resolve: createSnapshotGrantsResolver(
          {
            current: {
              steps: args.childSnapshot.steps.map((step) => ({
                ...step,
                grants,
              })),
            },
          },
          "sidecar child",
        ),
      };
    }
    return cached;
  };
  return {
    read: () => current().grants,
    resolve: (stepId) => {
      let resolved: ReturnType<typeof current>;
      try {
        resolved = current();
      } catch (cause) {
        const reason = cause instanceof Error ? cause.message : String(cause);
        throw new Error(
          `sidecar child: cannot read the grants for step ${stepId}: ${reason}`,
          { cause },
        );
      }
      return resolved.resolve(stepId);
    },
  };
}

/**
 * Build the per-childRunId `WorkflowRuntimeEnv` a spawned child runs
 * against: inherit the parent's grants, assemble the child's credentials
 * snapshot, and wire the per-run repo store / blob substrate / signal
 * channel plus a recursive `spawnChild`. Returned alongside the child's
 * signal channel so the caller can `stop()` it once the child settles.
 * Shared by the child-drive callers so the env construction lives in one
 * place.
 */
async function buildChildRunEnv(args: {
  deps: SidecarRunChildDeps;
  clock: () => Date;
  newId: (prefix: string) => string;
  repoStore: ReturnType<typeof createWorkflowRunRepoStore>;
  runChild: RunChildWorkflow;
  definition: WorkflowDefinition;
  childRunId: string;
  parentRunId: string;
  /**
   * Per-run live inference-event sink, threaded from the parent run's event
   * channel. Required for both paths -- a childWorkflow step and an onTrigger
   * body step both run a real agent whose inference the hub stream must see, so
   * a missing sink is a wiring defect, not a silent drop.
   */
  onEvent: (event: InferenceEvent) => void;
  /**
   * What the child inherits from the run that spawns it: the top-level run's
   * credential-material cell and its parent's current grants. Absent when a
   * non-sidecar executor carries no credential material, in which case no
   * credential context is assembled and the child's inference reader stays
   * unset.
   */
  inherited?: ChildInheritance;
  /**
   * Whether a park in this child can be answered from outside it. The two
   * seams that share this builder differ precisely here, so neither gets a
   * default: a suspendable body is driven across its parks by a container
   * that relays a decision back down, while a childWorkflow child is
   * driven by its parent, which relays each park down onto this channel.
   */
  hasUpstreamSignalResolver: boolean;
}): Promise<{
  env: WorkflowRuntimeEnv;
  signalChannel: ReturnType<typeof createWorkflowHostSignalChannel>;
  definition: WorkflowDefinition;
}> {
  const {
    deps,
    clock,
    newId,
    repoStore,
    runChild,
    definition,
    childRunId,
    parentRunId,
    onEvent,
    inherited,
  } = args;
  // A rung may itself embed a child (grandchild recursion) as an inline
  // `childWorkflow`. Lift each to an internal `{ ref }` and run the rewritten
  // definition whose children are refs -- the shape the runtime dispatches --
  // and keep the lifted definitions in an in-memory map the rung's own
  // terminal resolver serves from, so a grandchild spawns with no on-disk read
  // at any depth. Returned to the caller so the handle drives the rewritten
  // form.
  const { workflow: rewrittenDefinition, bodies: grandchildBodies } =
    rewriteInlineChildWorkflowBodies(definition);
  const grandchildMap = new Map(
    grandchildBodies.map((b) => [b.ref, b.definition]),
  );
  // Enumerate any `loop` bodies nested in this spawned body so a loop can run
  // here (the runtime needs `env.loopFns` + `env.spawnLoopIteration`, wired
  // below). A loop body stays inline on its primitive, so mint a ref-keyed copy
  // for the loop-iteration host, keep the pre-rewrite form for the per-iteration
  // grant cap, and merge each loop body's own childWorkflow grandchildren into
  // `grandchildMap` so a grandchild spawned from a loop body resolves in-memory.
  // Mirrors the top-level loop-body registration in run-child.ts.
  const loopBodies = enumerateInlineLoopBodies(definition);
  const loopBodiesMap = new Map<string, WorkflowDefinition>();
  const loopBodyPreRewrite = new Map<string, WorkflowDefinition>();
  for (const loopBody of loopBodies) {
    loopBodyPreRewrite.set(loopBody.ref, loopBody.definition);
    const bodyRewrite = rewriteInlineChildWorkflowBodies(loopBody.definition);
    loopBodiesMap.set(loopBody.ref, bodyRewrite.workflow);
    for (const grandchild of bodyRewrite.bodies) {
      grandchildMap.set(grandchild.ref, grandchild.definition);
    }
  }
  // Resolve the loop while/carry fns from the closure so a loop in this body can
  // run. Only load when the body contains a loop.
  let loopFns: LoopFnRegistry | undefined;
  if (loopBodies.length > 0) {
    loopFns = await loadWorkflowLoopFnsFromClosure({
      closure: deps.closure,
    });
    eagerlyResolveLoopFns(
      [
        rewrittenDefinition,
        ...loopBodiesMap.values(),
        ...grandchildMap.values(),
      ],
      loopFns,
    );
  }
  // Read the parent's grants, cap them to what this body declares, and stage
  // the capped set as the child's own `runs/<childRunId>/grants.json` (the file
  // a grandchild reads as its ceiling). `definition` here is the childWorkflow-
  // inline form, so the cap keeps a grandchild's declared resources.
  // The cap inputs are needed on a birth and, to cap the parent's current
  // grants, on every build of a live child; collect them once.
  let capInputsOnce: Promise<ChildCapInputs> | undefined;
  const capInputs = (): Promise<ChildCapInputs> => {
    capInputsOnce ??= collectChildCapInputs(deps, definition);
    return capInputsOnce;
  };
  const childGrants = await capAndStageChildGrants({
    deps,
    childRunId,
    parentRunId,
    capInputs,
  });
  // The child's credentials snapshot applies the capped grant set
  // uniformly across every step the child definition declares, keyed on
  // each step's id (the same shape the per-run snapshot assembly
  // produces).
  //
  // "Every step the child definition declares" reaches past `stepOrder` into
  // this body's `loop` bodies: a loop iteration runs under the inherited env,
  // so its steps authorize against THIS snapshot under their own plain ids. A
  // snapshot built from `stepOrder` alone leaves a loop nested one rung down
  // with no entry, and the authorize throws on the body's first tool call. The
  // capped set applies to them unchanged -- the cap is taken once, against the
  // spawned body, and a loop inherits its enclosing run's authority rather than
  // narrowing it again.
  const credentialStepIds = new Set<string>();
  walkWorkflowSteps({
    definition: rewrittenDefinition,
    descent: LOOP_BODY_DESCENT,
    context: "sidecar child credentials snapshot: ",
    visit: ({ stepId }) => {
      credentialStepIds.add(stepId);
    },
  });
  const contentHash = await hashGrants(childGrants);
  const credentialsSnapshot: CredentialsSnapshot = {
    steps: [...credentialStepIds].map((stepId) => ({
      stepId,
      grants: childGrants,
      contentHash,
    })),
  };
  const blobs = createWorkflowRunBlobSubstrate({
    substrate: deps.substrate,
    repoId: deps.workflowRunRepoId,
    principal: deps.principal,
    runId: childRunId,
    ref: deps.workflowRunRef,
  });
  const signalChannel = createWorkflowHostSignalChannel({
    repoStore: deps.substrate,
    runtimeStore: args.repoStore,
    principal: deps.principal,
    repoId: deps.workflowRunRepoId,
    ref: deps.workflowRunRef,
    runId: childRunId,
    readState: () => emptyState(childRunId),
    newId: () => newId("sig"),
    clock,
  });
  // The child's `env.authorize` binds to the inherited credentials
  // snapshot: each `(resource, action)` decision looks up the step's
  // grants and delegates to the parent factory's grant evaluator. The
  // runtime body stores this on the env; the child's `invokeStep`
  // wrapper below is the seam that consults it per tool call, and an
  // action step's `EffectContext` calls it directly for each effect.
  const credentialsRef: CredentialsSnapshotRef = {
    current: credentialsSnapshot,
  };
  // Shared by `authorize` and the credential context below, so both read the
  // same grants. A child that inherits from a top-level run caps its parent's
  // current grants on each read, and passes the result down as the grants its
  // own grandchildren inherit. One with no inheritance (a non-sidecar
  // executor) reads its capped snapshot.
  const inheritedGrants =
    inherited === undefined
      ? undefined
      : createInheritedGrantsResolver({
          parentGrants: inherited.parentGrants,
          childSnapshot: credentialsSnapshot,
          capInputs: await capInputs(),
          filterGrantsToDeclaredResources: deps.filterGrantsToDeclaredResources,
        });
  const resolveChildStepGrants =
    inheritedGrants === undefined
      ? createSnapshotGrantsResolver(credentialsRef, "sidecar child")
      : inheritedGrants.resolve;
  const grandchildInheritance: ChildInheritance | undefined =
    inherited === undefined || inheritedGrants === undefined
      ? undefined
      : {
          material: inherited.material,
          parentGrants: inheritedGrants.read,
          hostStop: inherited.hostStop,
        };
  const authorize = createCredentialsBackedAuthorize(
    resolveChildStepGrants,
    deps.evaluateGrants,
  );
  // An action this env can run needs its own invoker: the same
  // `createDefaultActionInvoker` the top-level run uses, closed over THIS
  // body's capped authorize and a fresh ledger. Load only when the pre-rewrite
  // body reaches an action under `LOOP_BODY_DESCENT` (loop bodies share this
  // env; an inline childWorkflow or onTrigger does not). A grandchild action
  // is resolved when that grandchild builds its own env.
  let actionReachable = false;
  walkWorkflowSteps({
    definition,
    descent: LOOP_BODY_DESCENT,
    context: "sidecar child action handlers: ",
    visit: ({ step }) => {
      if (step.kind === "action") actionReachable = true;
    },
  });
  let actionResolver: ((ref: string) => ActionHandler) | undefined;
  if (actionReachable) {
    actionResolver = await loadWorkflowActionHandlersFromClosure({
      closure: deps.closure,
    });
    eagerlyResolveActionHandlers([definition], actionResolver);
  }
  const drain = createNoopDrainController(rewrittenDefinition);
  // Both the terminal childWorkflow path and the onTrigger BODY path run a real
  // agent that resolves inference against its OWN per-step source table, keyed by
  // the rewritten ref, and funnels live events to the parent run's channel. So
  // `onEvent` is required for both; a missing one is a wiring defect, not a
  // silent drop.
  if (onEvent === undefined) {
    throw new Error(
      "sidecar child: onEvent is missing; child inference events would be silently dropped from the hub stream",
    );
  }
  const childOnEvent = onEvent;
  // Resolve fresh per spawn into a table disjoint from the top-level's. The
  // sources are delivered plaintext through the spawn env (`deps.bodySources`),
  // decrypted sidecar-side, so the child never holds the cipher key.
  const stepSources: StepSources = await resolveBodyStepSources(
    deps,
    rewrittenDefinition.id,
  );
  // Recursive `spawnChild`: a grandchild embedded inline in this rung is
  // resolved from the in-memory map lifted above and flows back into this same
  // `runChild` callback. Inject THIS run's event funnel (mirroring the rung-0
  // wrap in run-child.ts) so the grandchild's agent steps ride this run's
  // channel; the runtime env keeps the narrow `SpawnChildWorkflow` (no event
  // slot). Sub-namespace scoping holds at every depth via `childRunId`.
  const spawnHost = createInMemorySpawnChild({
    bodies: grandchildMap,
    runChild,
  });
  const spawnChild: WorkflowRuntimeEnv["spawnChild"] = (spawnInput) =>
    spawnHost(spawnInput, childOnEvent, grandchildInheritance);
  // Assemble the per-step credential context from the run's live material cell
  // (threaded in from the parent) when one is present, so the child's inference
  // resolves its source secret by `credentialId` against the parent's current
  // delivery. Every spawned child's steps are tool-bearing and may run
  // actions, so the context resolves the child's capped grants (mirroring the
  // top level's snapshot lookup) and carries the sidecar-static providers for
  // the tool and action `credentials` capabilities. Absent when no material was
  // threaded (a non-sidecar executor), which leaves the child's inference
  // reader unset and gives action handlers no credential source.
  const childCredentialContext: SidecarStepCredentialContext | undefined =
    inherited === undefined
      ? undefined
      : {
          materialCell: inherited.material,
          resolveStepGrants: resolveChildStepGrants,
          providers: deps.credentialProviders,
        };
  // Per-step invocation seam. The runtime body invokes `env.invokeStep` with
  // the request alone; the wrapper forwards the child's credentials-backed
  // authorize (so each tool call gates against the inherited grants), the run's
  // `stepSources`, the event funnel, and the credential context (so the step's
  // inference reads the run's live material). One invoker serves both the
  // childWorkflow path and the onTrigger body path: each runs a real
  // tool-bearing agent against the same `stepSources`.
  const invokeStep: WorkflowRuntimeEnv["invokeStep"] = (req) =>
    deps.invokeStep(
      req,
      authorize,
      stepSources,
      childOnEvent,
      childCredentialContext,
    );
  let effects: ReturnType<typeof createInMemoryEffectLedger> | undefined;
  let invokeAction: ReturnType<typeof createDefaultActionInvoker> | undefined;
  if (actionResolver !== undefined) {
    effects = createInMemoryEffectLedger();
    // An action handler resolves its declared handles against the run's live
    // material and this body's capped grants. With no material threaded (a
    // non-sidecar executor) there is no credential source, so an action that
    // declares credentials fails before its handler runs.
    invokeAction = createDefaultActionInvoker(
      authorize,
      effects,
      actionResolver,
      childCredentialContext === undefined
        ? unavailableActionCredentials
        : createSidecarActionCredentialsFactory(childCredentialContext),
      deps.mailSigner,
    );
  }
  const env: WorkflowRuntimeEnv = {
    repoStore,
    scheduler: deps.scheduler,
    signalChannel,
    blobs,
    directors: deps.directors,
    authorize,
    invokeStep,
    spawnChild,
    clock,
    newId,
    drain,
    hasUpstreamSignalResolver: args.hasUpstreamSignalResolver,
    ...(loopFns !== undefined ? { loopFns } : {}),
    ...(effects !== undefined && invokeAction !== undefined
      ? { effects, invokeAction }
      : {}),
    ...(args.deps.loadParkedApproval !== undefined
      ? { loadParkedApproval: args.deps.loadParkedApproval }
      : {}),
    ...(args.deps.readParkedApprovalOps !== undefined
      ? { readParkedApprovalOps: args.deps.readParkedApprovalOps }
      : {}),
    ...(args.deps.persistRecoveredPark !== undefined
      ? { persistRecoveredPark: args.deps.persistRecoveredPark }
      : {}),
    ...(inherited !== undefined ? { hostStop: inherited.hostStop } : {}),
  };
  // Wire loop-iteration spawning for a `loop` nested in this body. Assigned
  // AFTER the env literal because the iteration host closes over `env`: a loop
  // iteration re-enters THIS body env, so a nested loop composes and inherits
  // the body's step invoker, capped grants, invokeAction, effect ledger, and
  // in-memory spawnChild.
  //
  // This deliberately REPLICATES the top-level loop host in run-child.ts rather
  // than sharing a helper. The two differ in the grants seam (here
  // `capAndStageChildGrants` is in scope and called directly; the top level
  // injects it as a binding), and the loop-in-body crash-resume path is not
  // yet proven identical to the top level's. Extract a shared helper only once
  // a deployed loop-in-body resume test shows the two paths match.
  //
  // Boundary: the suspendable-child seam services APPROVAL parks only. A loop
  // iteration in a body that awaits an externally-delivered signal, or re-arms
  // an onTrigger, inherits that approvals-only limit and cannot park on an
  // external input channel.
  if (loopFns !== undefined) {
    const loopIterationHost = createInMemorySpawnSuspendableChild({
      bodies: loopBodiesMap,
      runSuspendableChild: async (loopInput, _onEvent) => {
        const preRewriteBody = loopBodyPreRewrite.get(loopInput.definitionRef);
        if (preRewriteBody === undefined) {
          throw new Error(
            `sidecar child: no pre-rewrite loop body for ref ${loopInput.definitionRef}`,
          );
        }
        // Cap the iteration's grants against the body's own grants (the
        // iteration's parent IS the body run) and stage them, so they land
        // in the commit of the iteration's first events.
        await capAndStageChildGrants({
          deps,
          childRunId: loopInput.childRunId,
          parentRunId: loopInput.parentRunId,
          capInputs: () => collectChildCapInputs(deps, preRewriteBody),
        });
        const iterationSignalChannel = createWorkflowHostSignalChannel({
          repoStore: deps.substrate,
          runtimeStore: args.repoStore,
          principal: deps.principal,
          repoId: deps.workflowRunRepoId,
          ref: deps.workflowRunRef,
          runId: loopInput.childRunId,
          readState: () => emptyState(loopInput.childRunId),
          newId: () => newId("sig"),
          clock,
        });
        return createLoopIterationHandle(env, {
          definition: loopInput.definition,
          childRunId: loopInput.childRunId,
          input: loopInput.input,
          depth: loopInput.depth,
          maxChildSpawnDepth: loopInput.maxChildSpawnDepth,
          stepPathPrefix: loopInput.stepPathPrefix,
          ...(loopInput.resumeFromEvents !== undefined
            ? { resumeFromEvents: loopInput.resumeFromEvents }
            : {}),
          signal: loopInput.signal,
          signalChannel: iterationSignalChannel,
          cleanup: createSpawnedRunCleanup({
            signalChannel: iterationSignalChannel,
            cleanupRunStorage: deps.cleanupRunStorage,
            childRunId: loopInput.childRunId,
          }),
        });
      },
    });
    env.spawnLoopIteration = (spawnInput) =>
      loopIterationHost(spawnInput, childOnEvent);
  }
  return { env, signalChannel, definition: rewrittenDefinition };
}

/**
 * Resolve a spawned body's per-step inference sources by definition id. The
 * primary path is sidecar-mediated: the sources arrive plaintext in
 * `deps.bodySources`, decrypted sidecar-side from the sealed run record, so the
 * child holds no cipher key.
 *
 * LEGACY FALLBACK: a body whose id is absent from the delivered set -- a
 * deployment restored from a record written before body sources moved into the
 * record -- reads its plaintext `sources.json` from the runtime. That file
 * predates the change and is plaintext, so the fallback constructs no cipher
 * and the child stays key-free. Removable once no restorable record predates the
 * record-carried body sources.
 */
async function resolveBodyStepSources(
  deps: SidecarRunChildDeps,
  definitionId: string,
): Promise<StepInferenceSourceTable> {
  const delivered = deps.bodySources[definitionId];
  if (delivered !== undefined) {
    return delivered;
  }
  if (deps.dataDir === undefined) {
    throw new Error(
      `sidecar child: body ${definitionId} is absent from the delivered sources and deps.dataDir is missing, so its legacy sources cannot be read`,
    );
  }
  return readChildStepInferenceSources(deps.isogit, deps.dataDir, definitionId);
}

/**
 * Legacy fallback reader (see `resolveBodyStepSources`): a spawned body's
 * plaintext per-step pins from `${dataDir}/assets/workflow/<childRef>/sources.json`,
 * staged by a pre-record deploy. Parsed through the same
 * `parseStepInferenceSources` boundary the top-level `STEP_INFERENCE_SOURCES` env
 * entry uses. Only reached for a body the delivered set does not carry, so a
 * missing or malformed file is a defect and surfaces loudly.
 */
async function readChildStepInferenceSources(
  isogit: IsogitStorage,
  dataDir: string,
  childRef: string,
): Promise<StepInferenceSourceTable> {
  const sourcesPath = isogit.normalizedRuntime.path.join(
    dataDir,
    "assets",
    "workflow",
    childRef,
    "sources.json",
  );
  let raw: string;
  try {
    raw = await isogit.normalizedRuntime.fs.readTextFile(sourcesPath);
  } catch (cause) {
    const reason = cause instanceof Error ? cause.message : String(cause);
    throw new Error(
      `sidecar child: failed to read child inference sources at ${sourcesPath}: ${reason}`,
      { cause },
    );
  }
  return parseStepInferenceSources(raw);
}

function defaultClock(): Date {
  return new Date();
}

let runChildIdCounter = 0;
function defaultNewId(prefix: string): string {
  runChildIdCounter += 1;
  return `${prefix}-${String(runChildIdCounter)}-${Math.random().toString(36).slice(2, 8)}`;
}

/**
 * The host scheduler over one deployment's run history. Its commits and
 * barriers can flush the runtime's buffered events for the deployment's own
 * runs, a retire or run end among them, so its runtime store sends
 * `park.release` first.
 */
export function createDeploymentHostScheduler(args: {
  substrate: RepoStore;
  principal: WorkflowRunWorkflowProcessPrincipal;
  workflowRunRepoId: RepoId;
  workflowRunRef: string;
  parkReleases: ParkReleases;
}): ReturnType<typeof createWorkflowHostScheduler> {
  return createWorkflowHostScheduler({
    repoStore: args.substrate,
    runtimeStore: args.parkReleases.wrap(
      createWorkflowRunRepoStore({
        substrate: args.substrate,
        principal: args.principal,
        repoId: args.workflowRunRepoId,
        ref: args.workflowRunRef,
      }),
    ),
    principal: args.principal,
    listActiveDeployments: () => [args.workflowRunRepoId],
    ref: args.workflowRunRef,
    clock: () => new Date(),
  });
}

/**
 * Build a `SubstrateFactory` closed over the supplied dependencies.
 *
 * Construction order:
 *   1. Narrow the `substrateConfig` record against the typed schema.
 *      A missing or empty key already threw inside the helper; this
 *      pass enforces the exact shape the factory consumes.
 *   2. Open a bare `RepoStore` via `createWorkflowRunLocalRepoStore` against the
 *      sidecar's data dir and Ed25519 keypair. This store backs the
 *      child's read-only operations against the workflow-run repo;
 *      the injected runtime reaches the repositories the supervisor's
 *      substrate writes, so reads see whatever it has committed.
 *   3. Construct a proxy `RepoStore` whose `writeTreePreservingPrefix`
 *      and `writeTreeDelta` forward over the upstream control channel
 *      via the substrate-write bridge. The supervisor's handler runs
 *      the same write on its own substrate (wrapped at the boot edge
 *      with the pack-push facade) under the per-repo lock and replies
 *      with the resulting `commitSha`.
 *   4. Create the host-process scheduler singleton against the proxy
 *      substrate, then adapt it to the runtime's `Scheduler` shape.
 *   5. Construct the production `invokeStep` and `spawnChild`
 *      adapters.
 *   6. Start the scheduler, last, so a factory that throws leaves no
 *      timer running, and return the `RunWorkflowChildBindings` the
 *      runtime body consumes, with the proxy store in the `substrate`
 *      slot.
 */
export function createSidecarSubstrateFactory(
  deps: SidecarSubstrateFactoryDeps,
): SubstrateFactory {
  const createBareRepoStore =
    deps.createBareRepoStore ??
    (({ dataDir, signingKey }) =>
      createWorkflowRunLocalRepoStore({
        runtime: deps.runtime,
        dataDir,
        signingKey,
      }));

  const isogit = createIsogitStorage(deps.runtime);

  return async (env: SubstrateFactoryEnv) => {
    const validated = SubstrateConfig(env.substrateConfig);
    if (validated instanceof type.errors) {
      throw new Error(
        `sidecar workflow-child substrate config failed validation: ${validated.summary}`,
      );
    }
    const stepInferenceSources = parseStepInferenceSources(
      validated.STEP_INFERENCE_SOURCES,
    );

    // Build the child's adapter registry eagerly at boot from the
    // operator-supplied manifest. `loadAdapterRegistry` imports every
    // custom module now, so a bad specifier crashes the child loudly at
    // construction rather than silently degrading to built-ins-only at
    // first resolve. The closure registry the sidecar built at its own
    // boot edge cannot cross the fork; the child rebuilds an equivalent
    // one from the serialized-and-revalidated manifest.
    const childAdapterRegistry = await loadAdapterRegistry(
      parseAdapterManifest(validated.SIDECAR_ADAPTER_MANIFEST),
      deps.importAdapter !== undefined
        ? { import: deps.importAdapter }
        : undefined,
    );

    const signingKey = {
      publicKey: decodeSigningKey(validated, "SIDECAR_SIGNING_PUBLIC_KEY"),
      privateKey: decodeSigningKey(validated, "SIDECAR_SIGNING_PRIVATE_KEY"),
    };

    const bareStore: RepoStore = createBareRepoStore({
      dataDir: validated.SIDECAR_DATA_DIR,
      signingKey,
    });

    const workflowRunRepoId = {
      kind: "workflow-run" as const,
      id: validated.WORKFLOW_RUN_REPO_ID,
    };
    const principal: WorkflowRunWorkflowProcessPrincipal = {
      kind: "workflow-process",
      anchorRunId: env.spawn.anchorRunId,
    };

    // Proxy substrate: writes are forwarded over IPC into the
    // supervisor's substrate; reads consult the bare store.
    // The supervisor is the sole writer of the workflow-run ref so
    // the child's writes never race against the supervisor's
    // claim-check writes (inbox / processing / consumed).
    const substrate: RepoStore = createProxyWorkflowRunRepoStore({
      bareStore,
      bridge: env.substrateWriteBridge,
      workflowRunRepoId,
    });

    // INBOUND half of mailbox ownership (§3b). One watch registry per child,
    // created at boot and shared by the step agent's supervisor-backed
    // transport (its `watch` registers callbacks here, backing `mail_wait`) and
    // the child's control loop (which fires each `mailbox.notify` into it). The
    // registry rides out on the returned bindings so `runWorkflowChild` routes
    // notifications to this same instance. Mail methods other than `send` ask
    // the supervisor; this child does not open the mailbox to answer them.
    const mailboxWatchRegistry = createMailboxWatchRegistry();
    const transportInbound: SupervisorBackedTransportInbound = {
      watchRegistry: mailboxWatchRegistry,
      mutationBridge: env.mailboxMutationBridge,
      callBridge: env.mailboxCallBridge,
    };

    const hostScheduler = createDeploymentHostScheduler({
      substrate,
      principal,
      workflowRunRepoId,
      workflowRunRef: validated.WORKFLOW_RUN_REF,
      parkReleases: env.parkReleases,
    });
    const scheduler = adaptHostScheduler(hostScheduler);

    // Each agent step runs a real agent with real tools built in the child.
    // The per-step env builder stands up real per-step
    // storage/workdir/audit/directors rooted under the run (see
    // `createSidecarStepBuildEnv`) and resolves the per-step
    // `InferenceSource` from the pinned table. The step invoker builds the
    // agent through the tool-bearing `agentFactory` below, which attaches
    // the agent's evaluated factories to the step's `AgentDefinition` and
    // builds the plugin chain. The invoker delivers the resolved input as a
    // synthesized inbound message and captures the agent's reply as the
    // step output.
    const conversationSigner = createStepStorageSigner(signingKey);
    // The deployment's one addressable top-level run, whose id is the local
    // part of the deployment mailbox address. Every step's durable state is
    // filed under its steps.
    const topLevelRunId = deriveWorkflowRunId(env.spawn.mailboxAddress);

    // The step env's director registry is the closure-composed one, built
    // from the SAME frozen closure the run-child runs, so a step agent's
    // `director` ref resolves to a custom director shipped by the workflow
    // package or one of its direct dependencies. The loader resolves only the
    // ids the verified definition references.
    const stepDirectors = await loadWorkflowDirectorRegistryFromClosure({
      closure: env.closure,
      definition: env.definition,
    });

    // One build serves the top-level steps and the spawned children's steps.
    // It keeps no conversation across turns in memory. Its steps get the
    // deployment's inbound mailbox surface: a body step's mail tools ask the
    // supervisor through the same bundle a top-level step does.
    const stepBuildEnvBase: SidecarStepBuildEnvDeps = {
      dataDir: validated.SIDECAR_DATA_DIR,
      isogit,
      workflowRunRepoId,
      substrate,
      workflowRunRef: validated.WORKFLOW_RUN_REF,
      principal,
      signer: conversationSigner,
      topLevelRunId,
      mailboxAddress: env.spawn.mailboxAddress,
      outboundMailBridge: env.outboundMailBridge,
      mailSigner: env.mailSigner,
      adapters: childAdapterRegistry,
      // The closure the invoker loads each step agent's declared plugin
      // packages from.
      closure: env.closure,
      directors: stepDirectors,
      inbound: transportInbound,
      ...(deps.hostWorkspaces !== null
        ? { prepareWorkspace: deps.hostWorkspaces.prepare }
        : {}),
    };

    const buildStepEnv = createSidecarStepBuildEnv(stepBuildEnvBase);

    // The tool-bearing agent factory reads the tool
    // runtime off the per-step env (set by `buildStepEnv` via
    // `attachStepTools`), attaches the tool factories to the
    // step's `AgentDefinition`, builds the plugin chain on
    // `env.plugins`, and wraps `agent.close()` so every plugin (the LSP
    // subprocess included) and tool bundle is torn down with the agent
    // on every exit path. The factory is stateless across steps, so it
    // is pinned once here and shared by every per-step invoker built
    // below.
    const stepAgentFactory = createToolBearingAgentFactory();

    // The credential provider registry that shapes a delivered credential into
    // a mediated handle. Built once here from the sidecar-static built-ins (the
    // origin-pinned http provider) and shared by every per-step build; the
    // per-run material and grants ride in separately at each invoke.
    const credentialProviders = createCredentialProviderRegistry(
      builtinCredentialProviders(),
    );
    // The run's credential wiring combined with the sidecar-static providers:
    // the context both a step's tool capabilities and an action handler's
    // capability are built from.
    const runCredentialContext = (
      wiring: CredentialWiring,
    ): SidecarStepCredentialContext => ({
      materialCell: wiring.materialRef,
      resolveStepGrants: wiring.resolveStepGrants,
      providers: credentialProviders,
    });

    // Spawned-child step build env (INTR-310). Every spawned child's steps --
    // a childWorkflow child's and an onTrigger section body's alike -- run real,
    // TOOL-BEARING agents through the same build the top level uses:
    // the child holds the live re-verified definition, so each step agent
    // carries live `toolFactories` fed from `req.agent.toolFactories`, and the
    // build materializes declared plugins from the shared closure. Tools
    // are available wherever inference runs, so a body agent gets the same
    // build a top-level step agent gets (see the tool-availability invariant in
    // `packages/workflow/README.md`).
    //
    // The build keeps no state between calls, so the top level's
    // `buildStepEnv` also builds every spawned child's steps. A source tool's
    // bare `tool:<name>` grant is already in the credentials snapshot.
    //
    // Each agent gets its own evaluated `req.agent.toolFactories`, so a body
    // step whose id collides with a parent step id still gets its own tools.
    //
    // One mail part reader serves every spawned child's steps. The supervisor
    // resolves a part by its ref and does not consult the run id, so the
    // child uses the deployment's top-level run id, as its transport does.
    const childMailPartReader = createSupervisorBackedMailPartReader({
      callBridge: env.mailboxCallBridge,
      runId: topLevelRunId,
    });
    // Spawned-child step invoker (INTR-310). It runs a real agent through
    // `createWorkflowStepInvoker`, resolving inference against the child's own
    // per-step `stepSources` (staged at deploy, read fresh per spawn) and
    // funnelling live events to the parent run's channel. `buildChildRunEnv`
    // threads in the run's `credentialContext` (the live material cell, the
    // child's capped grants, the sidecar-static providers), so the build
    // attaches each bundle's `credentials` capability and the step's inference
    // resolves its source secret against the run's live material. Absent when no
    // material was threaded, in which case a tool that declares a credential
    // consumer fails closed and loud at its own `resolve("credentials")`, never
    // silently. Wired as `childRunDeps.invokeStep`, so it covers every spawned
    // child's steps: a childWorkflow child, an onTrigger section body, and a
    // body's own childWorkflow grandchildren.
    const childInvokeStep: SidecarChildStepInvoker = (
      req,
      authorize,
      stepSources,
      onEvent,
      credentialContext,
    ) =>
      createWorkflowStepInvoker({
        workflowAuthorize: authorize,
        buildEnv: (buildReq) =>
          buildStepEnv(buildReq, stepSources, credentialContext),
        agentFactory: stepAgentFactory,
        onEvent,
        mailPartReader: childMailPartReader,
      })(req);

    // Adapt the workflow-runtime `StepInvoker` shape onto the host's
    // `ChildStepInvoker` shape. The host's `onEvent` is the child's
    // per-run event-channel sink: the runtime body passes it per step,
    // and the chain from here is `onEvent -> child event-channel sender
    // -> supervisor -> publishWorkflowInferenceEvent -> hub timeline`.
    //
    // The `authorize` argument is the child's credentials-backed
    // authorize closure (`createCredentialsBackedAuthorize`), threaded
    // in from `run-child.ts`'s runtime env. The step agent's runtime
    // gates EVERY tool call through `env.authorize` with
    // `resource = tool:<name>`, `action = "invoke"` (the inference
    // layer's authz before-tool extension); using the credentials-backed
    // authorize here means each tool call resolves against the per-step
    // grant snapshot of the run's grants the supervisor pushed over the
    // control IPC. A tool the
    // agent's grants do not allow is blocked; a granted tool runs. The
    // operator gate at deploy time (the capability walk's `tool:<name>`
    // approval) and this runtime grant check are complementary: the walk
    // bounds the toolset the deploy may carry, the grant snapshot decides
    // which of those the agent may invoke at run time.
    //
    // A fresh `createWorkflowStepInvoker` is built per invocation so the
    // adapter subscribes the step agent's event stream to THIS step's
    // `onEvent`. The per-step env builder and the tool-bearing agent
    // factory are pinned (closed over above); the event sink and the
    // authorize closure vary per step.
    //
    // Every agent step is built for each turn: the adapter builds the agent,
    // runs one turn, and closes it.
    // The step's conversation continues through the store `buildStepEnv`
    // opens, which restores the committed state and commits the turn once it
    // settles.
    const invokeStep: RunWorkflowChildBindings["invokeStep"] = async (
      req,
      onEvent,
      authorize,
      stepSources,
      credentialWiring,
      mailPartReader,
    ) =>
      createWorkflowStepInvoker({
        workflowAuthorize: authorize,
        // Combine the per-run credential wiring (the live material cell and
        // the step-grants resolver, ridden in from the run child) with the
        // sidecar-static provider registry, so `buildStepEnv` attaches a
        // complete credential context and the agentFactory can assemble each
        // bundle's consumer-scoped `credentials` capability.
        buildEnv: (buildReq) =>
          buildStepEnv(
            buildReq,
            stepSources,
            runCredentialContext(credentialWiring),
          ),
        agentFactory: stepAgentFactory,
        onEvent,
        mailPartReader,
      })(req);

    const evaluateGrantsAdapter: GrantEvaluator = createGrantEvaluator();

    // Recover a parked correlation's approval snapshot, for the child's
    // re-registration enumeration and for a resume that relays a body's
    // approval its container never did, and recover a crashed step's park.
    // One set serves every env, since a container reads its bodies' parks
    // through its own.
    const parkHooks = createParkedApprovalHooks({
      dataDir: validated.SIDECAR_DATA_DIR,
      isogit,
      substrate,
      workflowRunRepoId,
      workflowRunRef: validated.WORKFLOW_RUN_REF,
      principal,
      signer: conversationSigner,
      mailboxAddress: env.spawn.mailboxAddress,
      topLevelRunId,
    });

    const cleanupRunStorage = createRunStorageCleanup({
      dataDir: validated.SIDECAR_DATA_DIR,
      workflowRunRepoId,
      topLevelRunId,
      runtime: isogit.normalizedRuntime,
      ...(deps.hostWorkspaces !== null
        ? { removeHostTree: deps.hostWorkspaces.remove }
        : {}),
    });

    const childRunDeps: SidecarRunChildDeps = {
      substrate,
      workflowRunRepoId,
      workflowRunRef: validated.WORKFLOW_RUN_REF,
      principal,
      scheduler,
      invokeStep: childInvokeStep,
      // Plaintext body sources decrypted sidecar-side from the run record; each
      // body path resolves its own table from here by definition id.
      bodySources: parseBodyInferenceSources(validated.WORKFLOW_BODY_SOURCES),
      dataDir: validated.SIDECAR_DATA_DIR,
      isogit,
      evaluateGrants: evaluateGrantsAdapter,
      // Shared with the top level's `buildStepEnv`: a spawned child's build
      // combines it with the run's live material and capped grants.
      credentialProviders,
      // The shared closure the child re-walks to cap its inherited grants at
      // its declared capabilities. Source-ref only, so always present here.
      closure: env.closure,
      collectDeclaredResources,
      collectDeclaredCredentialConsumers,
      filterGrantsToDeclaredResources,
      // A spawned child's steps resolve `director` refs against the same
      // closure-composed registry the parent's steps use.
      directors: stepDirectors,
      mailSigner: env.mailSigner,
      ...parkHooks,
      cleanupRunStorage,
    };
    // Terminal childWorkflow executor. `run-child` builds the in-memory
    // resolver from this plus the lifted-body map it extracts after loading
    // the parent's re-verified definition, so an owned inline child spawns
    // with no on-disk asset read.
    const runChild = createSidecarRunChild(childRunDeps);

    // An onTrigger section runs each event's body as a suspendable child.
    // Source-ref is the only deploy lineage: `run-child` builds the in-memory
    // body resolver from this raw executor plus the lifted-body map it extracts
    // after re-evaluating the parent's closure, so a body resolves in-process
    // with no on-disk read and no separate per-body re-verify (the parent's
    // re-verify already covers every inline body).
    const runSuspendableChild =
      createSidecarSpawnSuspendableChild(childRunDeps);

    const bindings: RunWorkflowChildBindings = {
      substrate,
      workflowRunRepoId,
      workflowRunRef: validated.WORKFLOW_RUN_REF,
      principal,
      topLevelRunId,
      invokeStep,
      actionCredentials: (wiring) =>
        createSidecarActionCredentialsFactory(runCredentialContext(wiring)),
      stepSources: stepInferenceSources,
      runChild,
      runSuspendableChild,
      // A loop iteration runs under the inherited env (not `buildChildRunEnv`),
      // so it is the one body birth path that stages no grants file of its
      // own. Stage it here -- capping the container run's grants to the loop
      // body's declared resources -- so the body's childWorkflow grandchild
      // spawn is authorized. `definition` is the PRE-rewrite loop body.
      stageLoopIterationGrants: async ({
        parentRunId,
        childRunId,
        definition,
      }) => {
        await capAndStageChildGrants({
          deps: childRunDeps,
          childRunId,
          parentRunId,
          capInputs: () => collectChildCapInputs(childRunDeps, definition),
        });
      },
      scheduler,
      earliestQueuedTimer: () => hostScheduler.earliestQueuedTimer(),
      stopScheduler: () => hostScheduler.stop(),
      evaluateGrants: evaluateGrantsAdapter,
      ...parkHooks,
      // The same registry each step agent's transport registers `watch`
      // callbacks into; `runWorkflowChild` routes each `mailbox.notify` to it.
      mailboxWatchRegistry,
      cleanupRunStorage,
    };
    // Started last, so a factory that throws leaves no timer running.
    try {
      await hostScheduler.start();
    } catch (cause) {
      await hostScheduler.stop();
      throw cause;
    }
    return bindings;
  };
}
