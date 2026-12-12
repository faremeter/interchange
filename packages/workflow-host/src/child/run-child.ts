// `runWorkflowChild` -- the workflow-process child's runtime body.
//
// The sidecar binary at `apps/sidecar/bin/workflow-child`
// is a thin wrapper that parses `process.env`, opens stdin/stdout for
// the control channel, accepts the inherited event-channel fd, builds
// the substrate `RepoStore`, and invokes this function. Tests bypass
// the binary and call `runWorkflowChild` directly with mock streams
// and an in-memory substrate.
//
// The signature accepts every I/O and substrate handle as an injected
// dependency. Nothing inside this function reads `process.env` or
// reaches into a singleton; the binary's job is to bridge the
// process-shaped surfaces to this function's typed opts.
//
// Lifecycle:
//   1. Open the control channel and event channel using the IPC
//      primitives. Verify the supervisor's first signed control frame
//      by virtue of the receiver iterator's per-frame signature check.
//   2. Construct the `WorkflowRuntimeEnv` from the production env
//      adapters (RepoStore, BlobSubstrate, StepInvoker, SpawnChild)
//      and the substrate-shaped seams (signal channel; scheduler is a
//      host-process singleton supplied by the binary).
//   3. Read the supervisor's first control frame, `authority.set`, and
//      take the run's grants snapshot and credential material from it.
//   4. Discover any in-flight runs via the workflow-run repo's `runs/`
//      subdirectory and call `runtimeRun` with `resumeFromEvents` for
//      each one whose log lacks a terminal event.
//   5. Emit `ready` on the control channel.
//   6. Loop on control-channel frames:
//        - `trigger.fired` -> first-fire the deployment's top-level run via
//          `runtimeRun` (the supervisor only sends this for an absent log).
//        - `authority.set` -> replace the snapshot and the material.
//        - `grants-updated` -> replace the credentialsSnapshot.
//        - `drain` -> forward to the drain controller (no-op here).
//        - `quiet.request` -> answer whether every run only waits on
//          input from outside, and the earliest queued timer.
//        - `shutdown` -> stop the host scheduler, abort the host stop
//          (parked runs detach, active invocations are aborted),
//          cancel pending substrate writes and exit the loop.
//
// The `WorkflowAuthorize` closure evaluates grants against the active
// `credentialsSnapshot`. Its initial value arrives in the first
// `authority.set` frame, before any resumed run executes, and later
// frames replace it; the closure re-reads the closure-local snapshot on
// every invocation so a live update applies to subsequent steps without
// reconstructing the env.
//
// The DrainController is wired here against the production
// `createWorkflowHostDrainController`: on receipt of the supervisor's
// `drain` control mail the controller flips its signal, the runtime
// body observes the change at its four observation points, and the
// `behaviorFor` resolver derived from the loaded `WorkflowDefinition`
// classifies each in-flight step as cancel-mode or wait-mode. The
// supervisor's recycle policy is OS-driven (drain, SIGTERM, SIGKILL,
// respawn) and does not require a child-side control frame.

import { getLogger } from "@intx/log";
import { generateKeyPair } from "@intx/crypto";

import type {
  Principal,
  RepoId,
  RepoStore as SubstrateRepoStore,
} from "@intx/hub-sessions/substrate";
import type { DirectorRegistry } from "@intx/agent";
import {
  rewriteInlineOnTriggerBodies,
  rewriteInlineChildWorkflowBodies,
  enumerateInlineLoopBodies,
  eagerlyResolveLoopFns,
  walkWorkflowSteps,
  LOOP_BODY_DESCENT,
} from "@intx/workflow";

import type {
  ActionCredentialsFactory,
  ActionHandler,
  LoadParkedApproval,
  RunResult,
  RuntimeWorkflowRun,
  Scheduler,
  PersistRecoveredPark,
  ReadParkedApprovalOps,
  RepoStore,
  StepInvokeRequest,
  StepInvokeResult,
  StepInvoker,
  SpawnChildWorkflow,
  SpawnSuspendableChild,
  LoopFnRegistry,
  WorkflowAuthorizeFn,
  WorkflowDefinition,
  WorkflowPark,
  WorkflowRuntimeEnv,
} from "@intx/workflow";
import {
  createDefaultActionInvoker,
  createInMemoryEffectLedger,
  createLoopIterationHandle,
  emptyState,
  isTerminalRunPhase,
  WorkflowHostStoppedError,
  resumeFromLog,
  runtimeRun,
  unavailableMailSigner,
} from "@intx/workflow";
import {
  isTerminalRunEvent,
  TERMINAL_RUN_EVENT_PHASE,
  type TerminalRunEvent,
} from "@intx/workflow/state-machine";
import type { MailSigner } from "@intx/types/mail-signer";
import {
  activitySnapshot,
  beginDelivery,
  isTearingDown,
  settleActivity,
  whenQuiet,
  whenTornDown,
} from "@intx/workflow/runtime";

import {
  createWorkflowHostDrainController,
  type WorkflowHostDrainController,
} from "../drain-controller";

import type { InferenceSource } from "@intx/types/inference-config";
import type { MailPartReader } from "@intx/types/mail-transport";
import type { CredentialDelivery } from "@intx/types/credential-delivery";

import { createWorkflowRunRepoStore } from "../adapters/repo-store";
import {
  createResumeDeliveryHold,
  parkedSignalNames,
  type ResumeDeliveryHold,
} from "./resume-delivery-hold";
import { createCancellationBarrier } from "./cancellation-barrier";
import { createWorkflowRunBlobSubstrate } from "../adapters/blob-substrate";
import type {
  ChildInheritance,
  HostSpawnSuspendableChild,
  HostSpawnChild,
  RunSuspendableChild,
  RunChildWorkflow,
} from "../adapters/spawn-child";
import {
  createInMemorySpawnSuspendableChild,
  createInMemorySpawnChild,
} from "../adapters/spawn-child";
import {
  createControlChannelSender,
  holdControlChannelSender,
  type ControlChannelSender,
  type HeldControlChannelSender,
  type NdjsonReader,
  type NdjsonWriter,
} from "../ipc/control-sender";
import { receiveControlChannel } from "../ipc/control-receiver";
import type { AuthoritySetData, ControlPayload } from "../ipc/control-payloads";
import {
  createEventChannelSender,
  type FrameWriter,
} from "../ipc/event-sender";
import type { EventPayload } from "../ipc/event-channel";
import { runBodyThenCleanup } from "../run-body-then-cleanup";
import { createWorkflowHostSignalChannel } from "../seams/signal-channel";
import type { CredentialsSnapshot } from "../supervisor/credentials";
import {
  fromCredentialsSnapshotPayload,
  hashGrants,
} from "../supervisor/credentials";

import type { SpawnTimeEnv } from "./env-bootstrap";
import {
  eagerlyResolveDirectors,
  loadWorkflowActionHandlersFromClosure,
  loadWorkflowDirectorRegistryFromClosure,
  loadWorkflowLoopFnsFromClosure,
} from "../workflow-definition-loader";
import { discoverInFlightRuns } from "./self-discovery";
import {
  collectParkedApprovalCorrelations,
  mailCanWait,
} from "./parked-correlations";
import { createParkReleases, type ParkReleases } from "./park-releases";
import type { ChildOutboundMailBridge } from "./outbound-mail-bridge";
import type { ChildMailComposeBridge } from "./mail-compose-bridge";
import type { ChildMailboxCallBridge } from "./mailbox-call-bridge";
import { createSupervisorBackedMailPartReader } from "./supervisor-backed-mail-part-reader";
import type { ChildMailboxMutationBridge } from "./mailbox-mutation-bridge";
import type { MailboxWatchRegistry } from "./mailbox-watch-registry";
import { mergeCredentialDelivery } from "./credential-cell";
import { createSpawnedRunCleanup } from "./spawned-run-cleanup";
import {
  createCredentialsBackedAuthorize,
  createSnapshotGrantsReader,
  createSnapshotGrantsResolver,
  type CredentialsSnapshotRef,
  type GrantEvaluator,
  type StepGrantsResolver,
} from "./credentials-backed-authorize";
import type { WorkflowClosure } from "../workflow-closure";

const logger = getLogger(["workflow-host", "child"]);

/**
 * The deployment's decrypted credential material and per-handle descriptors,
 * held through a mutable reference. A `credentials-updated` frame MERGES into
 * this cell (materials by credentialId, bindings by (consumer, handle); an
 * explicit `revoke` list drops entries) rather than replacing it wholesale,
 * because the cell has several independently-scoped producers. The secret lives
 * ONLY here -- read at tool-invoke time through the gated capability -- and is
 * never copied into a snapshot, event, or state.
 */
export type CredentialMaterialRef = {
  current: CredentialDelivery | null;
};

/**
 * Per-step inference-source table keyed by stepId. Each value is the step's
 * ordered failover chain (element 0 is the active source). The deploy fixes
 * the table for the life of the child; a change of sources is a redeploy.
 */
export type StepSources = Readonly<Record<string, InferenceSource[]>>;

/**
 * The workflow-host child's drain controller is the production
 * implementation defined in `../drain-controller.ts`. The control-loop
 * calls `requestDrain()` on receipt of the supervisor's `drain`
 * control mail; the controller flips its signal and the runtime body
 * observes the change at its four observation points. The `behaviorFor`
 * resolver consults the loaded `WorkflowDefinition`.
 */
export type DrainController = WorkflowHostDrainController;

/**
 * Step-invoker shape the child binds. Widens the workflow-runtime
 * `StepInvoker` with an `onEvent` callback the harness fires for
 * every `InferenceEvent` it emits during the step's run, plus the
 * child's credentials-backed `authorize` closure so the step agent's
 * tool-invocation gate evaluates the per-step grants the supervisor
 * pushed (rather than the host minting its own authorize that cannot
 * see the live credentials snapshot). The child's `buildRuntimeEnv`
 * constructs the per-step `onEvent` closure (wrapping the
 * HMAC-authenticated event-channel sender) and threads both here so
 * every event reaches the supervisor over the wire and every tool
 * call resolves against the agent's grants. The runtime-runtime
 * `StepInvoker` exposed via `WorkflowRuntimeEnv` remains the narrower
 * shape -- the child wraps this binding into a `StepInvoker` inside
 * `buildRuntimeEnv` so the workflow-runtime never sees the
 * host-specific surface.
 */
/**
 * Per-run credential inputs the top-level step and action invokers carry to
 * the substrate: the live material cell the control channel writes each
 * delivery into, and a resolver for a step's grants (which the substrate gates
 * credential use against). The substrate combines these with its own static
 * provider registry to assemble each tool bundle's and each action handler's
 * `credentials` capability.
 *
 * The resolver parses the snapshot's grants as `GrantRule` rows. The cell is
 * read live per use, so a rotation or a revoking re-push reaches an
 * already-shaped handle without a rebuild.
 */
export interface CredentialWiring {
  readonly materialRef: CredentialMaterialRef;
  readonly resolveStepGrants: StepGrantsResolver;
}

export type ChildStepInvoker = (
  req: StepInvokeRequest,
  onEvent: (event: EventPayload) => void,
  authorize: WorkflowAuthorizeFn,
  stepSources: StepSources,
  credentialWiring: CredentialWiring,
  mailPartReader: MailPartReader,
) => Promise<StepInvokeResult>;

/**
 * Bindings the binary owns: per-deployment substrate identity,
 * principal credentials, the runtime-supplied callbacks the
 * adapter-layer cannot construct from `process.env` alone. Tests
 * supply a fully in-memory bindings object so `runWorkflowChild` runs
 * without touching disk.
 */
export interface RunWorkflowChildBindings {
  /** Workflow-run substrate (per-deployment workflow-run repo). */
  substrate: SubstrateRepoStore;
  /** Per-deployment workflow-run repo identity. */
  workflowRunRepoId: RepoId;
  /** Workflow-run repo ref the child reads/writes. */
  workflowRunRef: string;
  /**
   * Substrate-shaped principal the child presents on every workflow-run
   * read/write. Per the IPC threat model the child holds no private
   * key of its own; the principal here is a substrate-level identity
   * the host's substrate accepts for `runs/<runId>/` writes.
   */
  principal: Principal;
  /**
   * The deployment's one addressable top-level run. Every step's durable
   * state is filed under it, so it is the only run the child may discover
   * in flight as a top-level run.
   */
  topLevelRunId: string;
  /**
   * Step-invoker callback the runtime body invokes per step. The
   * shape is the workflow-runtime `StepInvoker` widened with an
   * `onEvent` slot so the harness can emit `InferenceEvent` frames
   * up through the event channel for every step invocation. The
   * production binary wires this against `createWorkflowStepInvoker`
   * with the host's per-step env builder; tests inject a stub.
   */
  invokeStep: ChildStepInvoker;
  /**
   * Builds the action credentials factory for a run from the run's credential
   * wiring. The host combines the wiring with its provider registry, so an
   * action handler resolves its declared handles against the run's live
   * material and the action step's grants.
   */
  actionCredentials: (wiring: CredentialWiring) => ActionCredentialsFactory;
  /**
   * Terminal child-spawn callback the runtime body invokes for a
   * `childWorkflow` primitive when the deployment embeds NO inline child
   * import (the map `run-child` lifts is empty). Optional and, in practice,
   * only a test seam: a production deployment that carries a childWorkflow
   * always has a non-empty lifted-body map and routes through the in-memory
   * resolver built from `runChild` below, and one that carries none never
   * invokes this. A workflow that reaches a childWorkflow with neither this
   * nor `runChild` wired fails loud at spawn.
   */
  spawnChild?: SpawnChildWorkflow;
  /**
   * Raw in-process terminal child executor. `run-child` builds the in-memory
   * childWorkflow resolver from this executor plus the lifted-body map it
   * extracts after loading the definition -- the parent's own re-verified
   * closure -- so an owned inline child resolves with NO on-disk read. Parallel
   * to `runSuspendableChild` for onTrigger bodies. Optional for the same
   * reason: a child that embeds no childWorkflow import omits it.
   */
  runChild?: RunChildWorkflow;
  /**
   * Raw in-process suspendable-child executor. `run-child` builds the in-memory
   * onTrigger-body resolver from this executor plus the bodies map it extracts
   * AFTER re-evaluating the closure -- the substrate factory cannot build that
   * resolver because the bodies map does not exist pre-eval. Optional: a child
   * that runs no onTrigger section omits it.
   */
  runSuspendableChild?: RunSuspendableChild;
  /**
   * Stage a loop iteration run's own `runs/<childRunId>/grants.json`,
   * inheriting the parent (container) run's grants capped to the loop body's
   * declared resources; the file lands in the commit of the iteration's first
   * events. A loop iteration runs through the workflow-host-local loop
   * executor (the inherited env), NOT the sidecar's `buildChildRunEnv`, so it
   * is the one body birth path that does not otherwise stage its own grants
   * file -- and without it the body's `childWorkflow` grandchild spawn is
   * refused as under-authorized. Wired by the sidecar substrate factory, which
   * caps the grants with the `@intx/workflow-deploy/child-grants` helpers;
   * optional so a test or an in-process host that never spawns a
   * grandchild from a loop body can omit it. `definition` MUST be the PRE-rewrite
   * loop body (grandchild still inline) so the cap keeps the grandchild's
   * declared resources.
   */
  stageLoopIterationGrants?: (args: {
    parentRunId: string;
    childRunId: string;
    definition: WorkflowDefinition;
  }) => Promise<void>;
  /** Host-process scheduler singleton. The child consumes the same instance. */
  scheduler: Scheduler;
  /**
   * The earliest timer the host scheduler has queued, which a stopped child
   * must be woken for.
   */
  earliestQueuedTimer: () => Date | undefined;
  /**
   * Cancels the host scheduler's timers, which would keep the process open.
   * Called more than once on some exits; every call resolves once the
   * scheduler has stopped.
   */
  stopScheduler: () => Promise<void>;
  /** Grant evaluator wired against the host's grant-rule grammar. */
  evaluateGrants: GrantEvaluator;
  /**
   * Reclaim the step scratch a spawned run produced once the run has
   * reached its terminal status. The host owns the layout
   * (`<dataDir>/workflow-step-state/<repoId>/runs/<runId>/`), so the
   * teardown lives next to the path construction in the substrate
   * factory (`createRunStorageCleanup`). The top-level loop's iteration
   * handles fire it from their teardown, and the spawned runs that the
   * substrate factory builds fire it from their own teardown. A step's
   * workspace lives for one attempt, and its conversation lives in the
   * workflow-run substrate, which this does not touch. Nothing fires it
   * for the top-level run, whose scratch the host keeps.
   * It must not reject: the cleanup owns its best effort, logs a failure
   * and resolves, and a caller neither awaits nor catches it.
   */
  cleanupRunStorage: (runId: string) => Promise<void>;
  /**
   * Recover the durable approval snapshot for a parked control-plane
   * correlation. The child answers a supervisor
   * `parked-correlations.request` with it (the supervisor's re-registration
   * path after a re-establishment), and a resumed container relays from it a
   * body's approval the container never relayed. The child owns enumeration
   * -- it walks its own reduced run state for `awaiting-signal` steps on
   * control-plane channels -- but the snapshot lives in per-step durable
   * storage whose on-disk layout the host owns, so the read is
   * a host binding next to `cleanupRunStorage`. Optional so tests inject a
   * stub; a production child that enumerates a parked control-plane step with
   * no binding wired throws rather than silently dropping the correlation the
   * hub is waiting to register.
   */
  loadParkedApproval?: LoadParkedApproval;
  /**
   * Enumerate the durable pending approval operations a crashed-mid-invocation
   * step left behind, so the resume classifier can recover a step that crashed
   * across the park boundary (durable `StepStarted`, unflushed `SignalAwaited`)
   * as `awaiting-signal` rather than failing the run. Reads the same per-step
   * durable storage as `loadParkedApproval`, so
   * it is a host binding for the same reason. Optional so tests inject a stub
   * and the recursive child-workflow adapter can omit it; absent, a crashed
   * invocation step settles as a terminal failure, the pre-recovery behavior.
   */
  readParkedApprovalOps?: ReadParkedApprovalOps;
  /**
   * Make durable the step state behind a park the resume classifier
   * recovered through `readParkedApprovalOps`, before the park is committed
   * to the run log. Wired wherever `readParkedApprovalOps` can answer from a
   * local store the crash left ahead of the durable copy.
   */
  persistRecoveredPark?: PersistRecoveredPark;
  /**
   * Mailbox watch registry backing a step agent's `mail_wait` (INBOUND half
   * of mailbox ownership, §3b). The host's substrate factory builds ONE
   * instance at child boot, shares it with the step agent's supervisor-backed
   * transport (whose `watch` registers callbacks into it), and exposes it here
   * so the control loop routes each `mailbox.notify` frame to the same
   * registry's `fire`. Optional: a deploy that wires no mail surface (and the
   * recursive child-workflow adapter) omits it, and an inbound `mailbox.notify`
   * frame is then logged and dropped. A test may instead inject a registry
   * directly through `RunWorkflowChildOpts.mailboxWatchRegistry`, which takes
   * precedence.
   */
  mailboxWatchRegistry?: MailboxWatchRegistry;
  /** Optional clock override; production wires `() => new Date()`. */
  clock?: () => Date;
  /** Optional id generator override; production wires a monotonic one. */
  newId?: (prefix: string) => string;
  /**
   * Per-step inference-source table (keyed by stepId), parsed from the
   * spawn env by the host's substrate factory. The build path reads it for
   * each step, so a step with no pinned source fails loudly at build rather
   * than resolving a default.
   */
  stepSources: StepSources;
  /**
   * Optional override for the child's Ed25519 keypair factory, used only
   * when the caller supplies no `upstreamSender`. The child then mints a
   * keypair, holds the private half in its own address space, and signs
   * every upstream control frame with it. The process entry supplies its
   * own sender and publishes that sender's public half in its `definition`
   * frame; a test that drives `runWorkflowChild` directly injects a
   * deterministic factory so it knows the key that verifies the child's
   * frames. The supervisor's private key is NEVER threaded into the
   * child -- the child holds only its own private half.
   */
  ipcChildKeyPairFactory?: () => Promise<{
    privateKey: Uint8Array;
    publicKey: Uint8Array;
  }>;
}

interface RunWorkflowChildBaseOpts {
  /** Parsed spawn-time env. */
  env: SpawnTimeEnv;
  /**
   * The deployment's live workflow definition, already evaluated from
   * `closure` and verified against `env.definitionHash`
   * (`loadVerifiedWorkflowDefinitionFromClosure`).
   */
  definition: WorkflowDefinition;
  /** The workflow's code closure the definition was evaluated from. */
  closure: WorkflowClosure;
  /** Control-channel reader (supervisor -> child). */
  controlReader: NdjsonReader;
  /**
   * Control-channel writer back to the supervisor. The child does not
   * sign frames here today (the only upstream control frame, the
   * `ready` signal, rides as an unsigned wire shape because the
   * supervisor receives it on its trusted side). Future upstream
   * frames will adopt the same envelope-and-signature contract the
   * downstream side enforces; the writer slot exists today so the
   * control-channel boundary is symmetric in shape.
   */
  controlWriter: NdjsonWriter;
  /**
   * Event-channel writer (child -> supervisor). The child publishes
   * verified `InferenceEvent` frames the harness emits up through
   * here. Tests inject an in-memory writer; production wires the
   * inherited socketpair fd into a FrameWriter.
   */
  eventWriter: FrameWriter;
  /** Bindings the binary or test harness owns. */
  bindings: RunWorkflowChildBindings;
  /**
   * Optional substrate-write bridge whose `handleMergeRequest`,
   * `handleDeltaRequest` and `handleWriteResponse` the child's control
   * loop invokes when the matching downstream frames land. When omitted,
   * inbound `substrate.merge.request` / `substrate.delta.request` /
   * `substrate.write.response` frames are
   * logged at warn-level and dropped -- the wire shapes are
   * well-formed but nobody on the child side asked for them.
   * `bootWorkflowChild` passes the bridge it built so the substrate
   * factory's proxy `RepoStore` can resolve writes against it.
   */
  substrateWriteBridge?: SubstrateWriteResponseSink;
  /**
   * Optional outbound-mail bridge (OUTBOUND half of mailbox ownership,
   * §3a). The step agent's mail tools are backed by a transport whose
   * `send` routes through this bridge: it emits an `outbound.message`
   * upstream control frame and resolves the agent's mail-tool `send`
   * once the supervisor's matching `outbound.result` lands. The
   * control loop routes the downstream `outbound.result` frame to the
   * bridge's `handleResult` and invokes `cancelAll` on any exit path so
   * a pending send does not leak an awaiter after the supervisor tears
   * the IPC down. When omitted, inbound `outbound.result` frames are
   * logged at warn-level and dropped -- the wire shape is well-formed
   * but no agent on the child side asked for an outbound send.
   */
  outboundMailBridge?: ChildOutboundMailBridge;
  /**
   * Optional mail-compose bridge. Run code asks the supervisor for a
   * message signed with the deployment key through it. The control loop
   * routes the downstream `mail.compose.response` frame to the bridge's
   * `handleResult` and invokes `cancelAll` on any exit path. When omitted,
   * inbound `mail.compose.response` frames are logged and dropped.
   */
  mailComposeBridge?: ChildMailComposeBridge;
  /**
   * Optional mailbox-mutation bridge (INBOUND half of mailbox ownership,
   * §3b). The step agent's mail tools mutate the INBOX -- flag writes and
   * `expunge` -- through a transport whose write methods route through
   * this bridge: it emits a `mailbox.mutate.request` upstream control
   * frame and resolves once the supervisor's matching
   * `mailbox.mutate.response` lands. The control loop routes the
   * downstream response frame to the bridge's `handleResult` and invokes
   * `cancelAll` on any exit path so a pending mutation does not leak an
   * awaiter after the supervisor tears the IPC down. When omitted,
   * inbound `mailbox.mutate.response` frames are logged at warn-level and
   * dropped -- the wire shape is well-formed but no agent on the child
   * side asked for a mutation.
   */
  mailboxMutationBridge?: ChildMailboxMutationBridge;
  /**
   * Optional mailbox-call bridge. The step agent's transport forwards every
   * mailbox method that is not `send` and not a flag or expunge mutation
   * through this bridge. The control loop routes `mailbox.call.response`
   * to `handleResult` and `cancelAll`s it on exit. When omitted, a response
   * is logged and dropped.
   */
  mailboxCallBridge?: ChildMailboxCallBridge;
  /**
   * Optional mailbox watch registry (INBOUND half of mailbox ownership,
   * design §3b). The supervisor -- the sole mail owner -- commits an arrived
   * message to the workflow-run substrate mailbox and fires a `mailbox.notify`
   * control frame; the control loop routes that frame to this registry's
   * `fire`, which delivers a typed `exists` `MailboxEvent` to the callbacks the
   * step agent's supervisor-backed transport registered through `watch`
   * (backing `mail_wait`). When omitted, an inbound `mailbox.notify` frame is
   * logged at warn-level and dropped -- the wire shape is well-formed but no
   * watcher on the child side asked for inbound events.
   */
  mailboxWatchRegistry?: MailboxWatchRegistry;
}

/**
 * The upstream control sender and the park releases over it, given together
 * or not at all. A sender given alone would get releases of its own, apart
 * from the ones its builder shared with the substrate factory, and a release
 * the scheduler's store sends would then be missing from a re-registration.
 */
type RunWorkflowChildUpstreamOpts =
  | {
      /**
       * A pre-built upstream control sender the child uses to emit `ready`
       * and (today) `pack.push.request` frames. `bootWorkflowChild`
       * supplies one so the same Ed25519-signed surface is shared with the
       * bridges it constructs for the substrate factory. The sender holds every
       * frame until the child has sent `ready` and `resumed.runs`, so a due
       * timer or a resumed run that writes during startup cannot send ahead
       * of them.
       */
      upstreamSender: HeldControlChannelSender;
      /**
       * The park releases over `upstreamSender`. `bootWorkflowChild`
       * shares them with the substrate factory, so the scheduler's store
       * sends releases through the tracker the re-registration read consults.
       */
      parkReleases: ParkReleases;
    }
  | {
      /** Absent: the child mints a sender against its own Ed25519 keypair. */
      upstreamSender?: undefined;
      /** Absent: the child mints releases over the sender it minted. */
      parkReleases?: undefined;
    };

export type RunWorkflowChildOpts = RunWorkflowChildBaseOpts &
  RunWorkflowChildUpstreamOpts;

/**
 * Narrow interface the child's control loop calls when downstream
 * substrate-write frames arrive, plus the `cancelAll` shutdown
 * surface the loop invokes on any exit path. Decouples the loop from
 * the bridge's `submit` side so a test can drop in a recording sink
 * without standing up the full bridge.
 */
export interface SubstrateWriteResponseSink {
  handleMergeRequest(
    data: Extract<ControlPayload, { type: "substrate.merge.request" }>["data"],
  ): void;
  handleDeltaRequest(
    data: Extract<ControlPayload, { type: "substrate.delta.request" }>["data"],
  ): void;
  handleWriteResponse(
    data: Extract<ControlPayload, { type: "substrate.write.response" }>["data"],
  ): void;
  cancelAll(reason: string): void;
}

/**
 * Public result the test harness inspects. Production binaries discard
 * the return value (the process exits when this function resolves);
 * tests assert on the discovered-run ids and the active credentials
 * snapshot to verify the loop's behaviour without scraping logs.
 */
export interface RunWorkflowChildResult {
  /** RunIds the child resumed at startup. */
  resumedRunIds: readonly string[];
  /** RunIds the child started from `trigger.fired` after `ready`. */
  triggeredRunIds: readonly string[];
  /** Snapshot active at function return. */
  finalCredentialsSnapshot: CredentialsSnapshot | null;
}

// Replace the run's grants snapshot and credential material with an
// `authority.set` frame's. A replace, not a merge: the frame carries the
// supervisor's merged mirror of every credential producer. A frame with no
// snapshot keeps the current one.
function applyAuthority(
  data: AuthoritySetData,
  credentialsRef: CredentialsSnapshotRef,
  credentialMaterialRef: CredentialMaterialRef,
): void {
  if (data.snapshot !== undefined) {
    credentialsRef.current =
      data.snapshot === null
        ? null
        : fromCredentialsSnapshotPayload(data.snapshot);
  }
  credentialMaterialRef.current = data.delivery;
}

let activeChildInRealm = false;
let unsettledChildTasks = 0;
const realmWaiters = new Set<() => void>();

function notifyRealmWaiters(): void {
  if (activeChildInRealm || unsettledChildTasks > 0) return;
  for (const wake of [...realmWaiters]) wake();
}

function trackRealmChildTask(promise: Promise<unknown>): void {
  unsettledChildTasks += 1;
  void promise.finally(() => {
    unsettledChildTasks -= 1;
    notifyRealmWaiters();
  });
}

function abortReasonError(signal: AbortSignal): Error {
  return signal.reason instanceof Error
    ? signal.reason
    : new Error(String(signal.reason));
}

function whenChildTasksSettled(signal?: AbortSignal): Promise<void> {
  if (!activeChildInRealm && unsettledChildTasks === 0) {
    return Promise.resolve();
  }
  if (signal?.aborted === true) {
    return Promise.reject(abortReasonError(signal));
  }
  return new Promise((resolve, reject) => {
    const stop =
      signal === undefined
        ? undefined
        : (): void => {
            realmWaiters.delete(wake);
            reject(abortReasonError(signal));
          };
    const wake = (): void => {
      if (activeChildInRealm || unsettledChildTasks > 0) return;
      realmWaiters.delete(wake);
      if (stop !== undefined) {
        signal?.removeEventListener("abort", stop);
      }
      resolve();
    };
    realmWaiters.add(wake);
    if (stop !== undefined) {
      signal?.addEventListener("abort", stop, { once: true });
    }
  });
}

/**
 * Resolves once no workflow child is running, every run, delivery and
 * cancellation started by prior children has settled, the workflow runtime
 * is quiet, and every settled spawned run's teardown, such as reclaiming its
 * local storage, has finished (or rejects when `signal` aborts first).
 *
 * Parked runs detach when a child stops, so once any actively executing step
 * finishes and teardown completes, a non-process host can wait here and reuse
 * or drop the same JavaScript realm.
 */
export async function whenRealmSettled(signal?: AbortSignal): Promise<void> {
  while (
    activeChildInRealm ||
    unsettledChildTasks > 0 ||
    !activitySnapshot().quiet ||
    isTearingDown()
  ) {
    if (activeChildInRealm || unsettledChildTasks > 0) {
      await whenChildTasksSettled(signal);
    }
    if (!activitySnapshot().quiet) {
      await whenQuiet(signal);
    }
    if (isTearingDown()) {
      await whenTornDown(signal);
    }
  }
}

/**
 * Guard the JavaScript realm so at most one workflow child owns it at a time,
 * including while a prior child's runs or deliveries are still unsettled.
 * Shared by `bootWorkflowChild` and direct `runWorkflowChild` callers.
 */
export async function withRealmChildClaim<T>(
  caller: "bootWorkflowChild" | "runWorkflowChild",
  fn: () => Promise<T>,
): Promise<T> {
  if (activeChildInRealm) {
    throw new Error(
      `${caller}: another workflow child is already running in this JavaScript realm`,
    );
  }
  if (unsettledChildTasks > 0 || !activitySnapshot().quiet) {
    throw new Error(
      `${caller}: a prior workflow child still has unsettled runs or deliveries in this JavaScript realm`,
    );
  }
  activeChildInRealm = true;
  try {
    return await fn();
  } finally {
    activeChildInRealm = false;
    notifyRealmWaiters();
  }
}

/**
 * Run the workflow-process child. Resolves once the control channel
 * emits `shutdown` (or ends without a frame, in which case the loop
 * exits cleanly). A startup that fails, at the first control frame,
 * discovery, a resume or the startup frames, fails the upstream sender and
 * then tears down as the control loop's exit does. Every exit closes the
 * control reader's iteration, as the last step of that teardown.
 */
export async function runWorkflowChild(
  opts: RunWorkflowChildOpts,
): Promise<RunWorkflowChildResult> {
  return withRealmChildClaim("runWorkflowChild", () =>
    runWorkflowChildUnclaimed(opts),
  );
}

/** Internal entry for `bootWorkflowChild`, which already holds the realm claim. */
export async function runWorkflowChildUnclaimed(
  opts: RunWorkflowChildOpts,
): Promise<RunWorkflowChildResult> {
  // Both refs are set from the supervisor's first `authority.set` frame,
  // which the child reads before it resumes any run.
  const credentialsRef: CredentialsSnapshotRef = { current: null };
  const stepSources = opts.bindings.stepSources;
  const credentialMaterialRef: CredentialMaterialRef = { current: null };
  // The run's grants resolver, shared by `authorize` and the credential
  // wiring so both read the same grants.
  const resolveStepGrants = createSnapshotGrantsResolver(
    credentialsRef,
    "workflow-child",
  );
  // The per-run credential wiring the top-level step invoker carries to the
  // substrate: the live material cell and the run's grants resolver. Built
  // once over the two refs; every step build reads them live, so a rotation
  // -- or a revoking re-push that swaps a ref -- is reflected without
  // rebuilding the wiring.
  const credentialWiring: CredentialWiring = {
    materialRef: credentialMaterialRef,
    resolveStepGrants,
  };
  // A child built without a compose bridge has no path to the deployment's
  // key, so its actions' `compose` fails.
  const mailSigner: MailSigner =
    opts.mailComposeBridge ?? unavailableMailSigner;
  const clock = opts.bindings.clock ?? defaultClock;
  const newId = opts.bindings.newId ?? defaultNewId;

  const eventSender = createEventChannelSender({
    hmacKey: opts.env.hmacKey,
    channelId: opts.env.channelId,
    writer: opts.eventWriter,
  });

  // Post-verify structural rewrite: the verified definition still carries the
  // closure's INLINE onTrigger bodies (matching the frozen approval); lift each
  // to a `{ ref }` so the runtime dispatches to the body child, and keep the
  // extracted body definitions in an in-memory map. The suspendable-child
  // resolver runs each body from THIS map -- the already-verified closure --
  // with no disk read and no separate per-body re-verify. The rewrite MUST
  // follow the verify: rewriting first would diverge from the frozen
  // inline-body hash. The same definition serves every fresh trigger AND
  // every resume.
  const { workflow, bodies } = rewriteInlineOnTriggerBodies(opts.definition);
  let definition: WorkflowDefinition = workflow;
  const bodiesMap = new Map<string, WorkflowDefinition>(
    bodies.map((b) => [b.ref, b.definition]),
  );

  // An owned `childWorkflow` import embeds its child inline in the parent's
  // definition (folded into the parent's hash and approval), so the process
  // entry's verify of the parent already covers it. Lift each inline child to
  // an internal `{ ref }` -- the form the runtime dispatches -- and keep the
  // lifted definitions in an in-memory map. The terminal childWorkflow
  // resolver below runs each child from THIS map, with no on-disk asset read
  // and no separate per-child re-verify.
  const childRewrite = rewriteInlineChildWorkflowBodies(definition);
  definition = childRewrite.workflow;
  const childBodiesMap = new Map(
    childRewrite.bodies.map((b) => [b.ref, b.definition]),
  );

  // A loop iteration runs its body as a suspendable child through the same seam
  // an onTrigger body uses, so register each top-level loop body in `bodiesMap`
  // under its `<workflowId>__<stepId>` ref. Unlike an onTrigger or childWorkflow
  // body, a loop keeps its body INLINE on the primitive -- both hash layers
  // project the body inline, so rewriting the primitive would change every
  // existing loop's hash. `enumerateInlineLoopBodies` mints a ref-keyed COPY and
  // leaves the primitive untouched, and a given step is exactly one primitive
  // kind, so a loop ref never collides with an onTrigger or childWorkflow ref.
  //
  // A loop body may itself contain a `childWorkflow` grandchild: rewrite the
  // COPY's inline children to `{ ref }` (the primitive, and thus the hash, is
  // untouched) and fold the extracted grandchildren into `childBodiesMap` HERE
  // -- before the eager loop-fn/handler resolution and the terminal-childWorkflow
  // host selection below, both of which read `childBodiesMap`. Merging later
  // would resolve a grandchild's refs mid-run instead of at establish, and would
  // leave `childBodiesMap` empty for a deployment whose only child is a
  // loop-body grandchild, so its spawn would find no wired terminal host.
  // Keep each loop body's PRE-rewrite form (its childWorkflow grandchild still
  // inline) keyed by ref: the grants cap for a loop iteration re-walks it, and
  // capping the rewritten `{ ref }` form would skip -- and so under-authorize --
  // the grandchild's declared resources.
  const loopBodyPreRewrite = new Map<string, WorkflowDefinition>();
  for (const loopBody of enumerateInlineLoopBodies(definition)) {
    loopBodyPreRewrite.set(loopBody.ref, loopBody.definition);
    const bodyRewrite = rewriteInlineChildWorkflowBodies(loopBody.definition);
    bodiesMap.set(loopBody.ref, bodyRewrite.workflow);
    for (const grandchild of bodyRewrite.bodies) {
      childBodiesMap.set(grandchild.ref, grandchild.definition);
    }
  }

  // Directors resolve from referenced ids against the workflow package and
  // its direct dependencies. Loading directors OUTSIDE the
  // definition-hash re-verify is safe: the approved hash pins each director's
  // id + config (which director runs cannot change post-approval) and the
  // closure's SRI pins its module bytes. Folding directors into the hash would
  // be redundant, so it is deliberately not done -- see
  // `loadWorkflowDirectorRegistryFromClosure`.
  // The PRE-rewrite verified definition: the capability walk approves the
  // director refs inline bodies carry, so the id set must be collected
  // before onTrigger/childWorkflow bodies lift to `{ ref }` placeholders.
  const directors = await loadWorkflowDirectorRegistryFromClosure({
    closure: opts.closure,
    definition: opts.definition,
  });
  eagerlyResolveDirectors(opts.definition, directors);

  // Loop `while`/`carry` functions resolve from the pinned closure's
  // `interchange.loops` module, loaded alongside the directors and OUTSIDE the
  // definition-hash re-verify for the same reason: the approved hash pins each
  // ref string and the closure's SRI pins the module bytes. Resolve every loop
  // ref reachable from the definition (its own loop bodies, and the lifted
  // onTrigger/childWorkflow bodies, which share this same registry at runtime)
  // eagerly here, so a deployment that declares a loop whose fn the closure
  // does not export fails at establish rather than mid-run.
  const loopFns = await loadWorkflowLoopFnsFromClosure({
    closure: opts.closure,
  });
  eagerlyResolveLoopFns(
    [definition, ...bodiesMap.values(), ...childBodiesMap.values()],
    loopFns,
  );

  // Action handlers resolve from the pinned closure's `interchange.actions`
  // module, on the same terms as loop fns. This call walks the rewritten
  // top-level definition plus each lifted onTrigger and childWorkflow body;
  // loop bodies share the top-level env and are walked with it. The walk is
  // `LOOP_BODY_DESCENT`, so a grandchild action still inline inside one of
  // those bodies is not resolved here. That grandchild's own env resolves it
  // when the grandchild is built. A handler this call does walk, and that the
  // closure does not export, fails at establish.
  const actionResolver = await loadWorkflowActionHandlersFromClosure({
    closure: opts.closure,
  });
  eagerlyResolveActionHandlers(
    [definition, ...bodiesMap.values(), ...childBodiesMap.values()],
    actionResolver,
  );

  // Suspendable-child resolver (onTrigger section bodies and loop bodies),
  // selected ONCE per deployment: the bodies map is immutable and the per-run
  // `onEvent` is injected later in `buildRuntimeEnv`. Resolve each body from the
  // parent's in-memory closure (verified at the process entry) via the raw
  // executor binding. A deployment that carries bodies but whose host wired no
  // executor is a misconfiguration -- fail loud at startup rather than silently
  // falling back to a disk read (the exact behaviour this arm exists to avoid).
  // A deployment with no suspendable body leaves the host undefined; its slot
  // is never invoked.
  let suspendableChildHost: HostSpawnSuspendableChild | undefined;
  if (bodiesMap.size > 0) {
    const executor = opts.bindings.runSuspendableChild;
    if (executor === undefined) {
      throw new Error(
        "workflow-child: source-ref deployment carries suspendable bodies " +
          "(onTrigger sections or loop bodies) but the host wired no " +
          "runSuspendableChild executor; cannot resolve bodies in-memory",
      );
    }
    suspendableChildHost = createInMemorySpawnSuspendableChild({
      bodies: bodiesMap,
      runSuspendableChild: executor,
    });
  }

  // Terminal childWorkflow resolver, selected ONCE per deployment. When the
  // definition embeds any inline child (the lifted map is non-empty), resolve
  // each from that in-memory map via the raw terminal executor -- the parent's
  // own re-verified closure -- so an owned child spawns with no disk read. A
  // deployment that embeds a childWorkflow but whose host wired no executor is
  // a misconfiguration and fails loud at startup rather than falling back to a
  // disk read. A definition with no inline child keeps the injected binding (a
  // test seam); its childWorkflow slot is never invoked.
  // `HostSpawnChild` (a call-arg `onEvent`) like the suspendable host: the
  // resolver is deployment-scoped but each run injects its own event sink in
  // `buildRuntimeEnv`. The two fallback arms ignore the sink.
  let spawnChild: HostSpawnChild;
  if (childBodiesMap.size > 0) {
    const executor = opts.bindings.runChild;
    if (executor === undefined) {
      throw new Error(
        "workflow-child: deployment embeds childWorkflow imports but the " +
          "host wired no runChild executor; cannot resolve children in-memory",
      );
    }
    spawnChild = createInMemorySpawnChild({
      bodies: childBodiesMap,
      runChild: executor,
    });
  } else if (opts.bindings.spawnChild !== undefined) {
    const injected = opts.bindings.spawnChild;
    spawnChild = (input, _onEvent) => injected(input);
  } else {
    // No inline child and no injected binding: a workflow that nonetheless
    // reaches a childWorkflow spawn fails loud here rather than silently
    // completing against a child that never ran.
    spawnChild = async ({ definitionRef }, _onEvent) => {
      throw new Error(
        `workflow-child: childWorkflow ${definitionRef} reached the runtime ` +
          `but no child executor is wired`,
      );
    };
  }

  const authorize = createCredentialsBackedAuthorize(
    resolveStepGrants,
    opts.bindings.evaluateGrants,
  );

  const drainController = createWorkflowHostDrainController({ definition });

  // Construct the upstream control-channel sender up-front. The
  // supervisor's `waitForReady` consumes the `ready` frame and the
  // upstream-control pump consumes every subsequent upstream payload
  // (`pack.push.request`, `terminal.event`, `recycle.request`) on the
  // same iterator. Building the sender here lets the resume loop
  // below attach a terminal-event emitter onto every resumed run's
  // `complete` promise without re-deriving the sender lazily.
  const upstreamSender =
    opts.upstreamSender ??
    holdControlChannelSender(
      createControlChannelSender({
        privateKeySeed: (
          await (opts.bindings.ipcChildKeyPairFactory ?? generateKeyPair)()
        ).privateKey,
        channelId: opts.env.channelId,
        writer: opts.controlWriter,
      }),
    );
  const parkReleases = opts.parkReleases ?? createParkReleases(upstreamSender);
  const runtimeRepoStore = parkReleases.wrap(
    createWorkflowRunRepoStore({
      substrate: opts.bindings.substrate,
      repoId: opts.bindings.workflowRunRepoId,
      principal: opts.bindings.principal,
      ref: opts.bindings.workflowRunRef,
    }),
  );

  // Control channel. The receiver iterator yields one verified payload
  // per call; any signature/channelId/seq violation crashes the
  // receiver via `onCrash` and ends the iterator. Its first frame is the
  // supervisor's `authority.set`, read here before any run resumes so a
  // resumed run's first step has the run's grants and credential
  // material. The control loop below keeps reading the same iterator.
  const control = holdReaderOpen(opts.controlReader);
  const iter = receiveControlChannel({
    publicKey: opts.env.hostPublicKey,
    channelId: opts.env.channelId,
    reader: control.reader,
    onCrash: (reason) => {
      logger.error`workflow-child control channel crash: ${reason}`;
    },
  });
  // The reader is the host's, and a host that is not a process keeps running
  // after the child ends, so every exit from here on closes it, through the
  // cleanup below.
  const closeControl = async (): Promise<void> => {
    try {
      await iter.return();
      await control.close();
    } catch (cause) {
      logger.warn`workflow-child: closing the control channel reader failed: ${cause instanceof Error ? cause.message : String(cause)}`;
    }
  };
  const resumedRunIds: string[] = [];
  // One-driver-per-run claim. A runId present here is already being
  // driven by a live `runtimeRun` in this process (a resume below, or an
  // earlier trigger). The trigger.fire path consults it to refuse
  // spawning a second concurrent driver for the same runId: two drivers
  // race to settle the same residual and the loser throws an uncaught
  // TransitionError into its fire-and-forget continuation. Each site
  // removes its entry when the run reaches terminal.
  const runsInFlight = new Map<string, RuntimeWorkflowRun>();
  const hostStopController = new AbortController();
  const quietCheck: { current: AbortController | null } = { current: null };
  const resumeDeliveryHold = createResumeDeliveryHold();
  const heldSignalAcks = new Set<Promise<void>>();
  let senderFailed = false;
  const failSender = (cause: unknown): void => {
    if (senderFailed) return;
    senderFailed = true;
    upstreamSender.fail(cause);
  };
  const cancellationBarrier = createCancellationBarrier(
    runtimeRepoStore,
    upstreamSender,
  );
  const cleanupControlLoop = async (failureCause?: {
    cause: unknown;
  }): Promise<void> => {
    // Started first, so the scheduler takes a commit the steps below cancel
    // for the stop it is. Awaited after them, since a stop can wait on work
    // they end, and before the reader closes, so a host that outlives the
    // child sees it settle with its scheduler stopped.
    const schedulerStopped = stopHostScheduler(opts.bindings);
    try {
      // On an error exit (or a clean exit with no held signal acks waiting to
      // send), fail the sender before cancelling bridges so no late bridge call
      // can slip in after cancellation.
      if (failureCause !== undefined) {
        failSender(failureCause.cause);
      } else if (heldSignalAcks.size === 0) {
        failSender(new Error("workflow-child control loop exited"));
      }
      endControlLoopWork();
      // Let held signals woken by `resumeDeliveryHold.close()` finish sending
      // their `input.taken` (committed: false) replies before locking the
      // upstream sender for post-exit calls.
      if (heldSignalAcks.size > 0) {
        await Promise.allSettled([...heldSignalAcks]);
        failSender(new Error("workflow-child control loop exited"));
        // Cancel any bridge calls submitted during the held-ack wait above now
        // that the sender is failed and no further replies can arrive.
        cancelPendingBridges();
      }
    } finally {
      await schedulerStopped;
      await closeControl();
    }
  };
  const endControlLoopWork = (): void => {
    quietCheck.current?.abort();
    quietCheck.current = null;
    resumeDeliveryHold.close();
    cancellationBarrier.close("workflow-child control loop exited");
    // Detach parked runtime runs before cancelling pending write bridges so
    // parked waits unwind cleanly without logging write failures.
    hostStopController.abort();
    cancelPendingBridges();
  };
  const cancelPendingBridges = (): void => {
    // Any exit path -- clean (iterator end), dirty (thrown error),
    // shutdown (already cancelled, repeat is a no-op on an empty map)
    // -- cancels every still-pending substrate write so the runtime
    // call site that fired the write surfaces a structured rejection
    // rather than awaiting indefinitely on a control channel the
    // supervisor has already torn down.
    if (opts.substrateWriteBridge !== undefined) {
      opts.substrateWriteBridge.cancelAll("workflow-child control loop exited");
    }
    // Same contract for outbound mail: a step agent's mail-tool send
    // that is still awaiting the supervisor's `outbound.result` when
    // the control loop exits must surface a structured rejection rather
    // than hang on a torn-down channel.
    if (opts.outboundMailBridge !== undefined) {
      opts.outboundMailBridge.cancelAll("workflow-child control loop exited");
    }
    if (opts.mailComposeBridge !== undefined) {
      opts.mailComposeBridge.cancelAll("workflow-child control loop exited");
    }
    // Same contract for mailbox mutations: a step agent's flag or
    // `expunge` still awaiting the supervisor's `mailbox.mutate.response`
    // when the control loop exits must surface a structured rejection
    // rather than hang on a torn-down channel.
    if (opts.mailboxMutationBridge !== undefined) {
      opts.mailboxMutationBridge.cancelAll(
        "workflow-child control loop exited",
      );
    }
    if (opts.mailboxCallBridge !== undefined) {
      opts.mailboxCallBridge.cancelAll("workflow-child control loop exited");
    }
  };

  try {
    const first = await iter.next();
    if (first.done === true) {
      throw new Error(
        "workflow-child: the control channel ended before the supervisor's authority.set frame",
      );
    }
    if (first.value.type !== "authority.set") {
      throw new Error(
        `workflow-child: the first control frame must be authority.set, got ${first.value.type}`,
      );
    }
    applyAuthority(first.value.data, credentialsRef, credentialMaterialRef);

    // Self-discovery before announcing `ready`. The runtime body must
    // see every in-flight run before the supervisor starts forwarding
    // `trigger.fired` frames; otherwise a fresh trigger could land
    // ahead of a resume and the runtime would commit a duplicate run
    // entry for the same id.
    const discovered = await discoverInFlightRuns({
      substrate: opts.bindings.substrate,
      repoId: opts.bindings.workflowRunRepoId,
      runtimeRepoStore,
    });
    for (const run of discovered) {
      assertDeploymentTopLevelRun(
        run.runId,
        opts.bindings.topLevelRunId,
        "discovered in-flight",
      );
    }
    for (const run of discovered) {
      const { env, signalChannel } = buildRuntimeEnv({
        runId: run.runId,
        bindings: opts.bindings,
        runtimeRepoStore,
        authorize,
        directors,
        suspendableChildHost,
        bodiesMap,
        loopBodyPreRewrite,
        spawnChild,
        loopFns,
        actionResolver,
        clock,
        newId,
        drainController,
        hostStop: hostStopController.signal,
        stepSources,
        credentialWiring,
        credentialsRef,
        mailSigner,
        ...(opts.mailboxCallBridge !== undefined
          ? { mailboxCallBridge: opts.mailboxCallBridge }
          : {}),
        onEvent: (event) => {
          void eventSender.send(event).catch((cause) => {
            logger.error`event-channel send failed during resume run ${run.runId}: ${String(cause)}`;
          });
        },
        upstreamSender,
        onSignalAwaiter: (park) => {
          resumeDeliveryHold.reparked(park.runId, park.name);
        },
      });
      resumeDeliveryHold.hold(run.runId, parkedSignalNames(run.resumedState));
      const handle = runtimeRun(definition, env, {
        runId: run.runId,
        resumeFromEvents: run.seedEvents,
      });
      runsInFlight.set(run.runId, handle);
      // Fire-and-forget: the runtime body's `complete` settles when the
      // run reaches a terminal phase; the child's control-loop does not
      // block on resumed runs. The supervisor's dispatch loop / drain
      // accumulator subscribes to the resumed run's terminal via the
      // `terminal.event` upstream frame the child emits below.
      const resumedDone = (async () => {
        try {
          const result = await handle.complete;
          runsInFlight.delete(run.runId);
          resumeDeliveryHold.runEnded(run.runId);
          await emitTerminalEvent(upstreamSender, result);
        } catch (cause) {
          runsInFlight.delete(run.runId);
          resumeDeliveryHold.runEnded(run.runId);
          if (cause instanceof WorkflowHostStoppedError) {
            if (cause.cause !== undefined) {
              logger.debug`resumed run ${run.runId} detached during host stop: ${String(cause.cause)}`;
            }
            return;
          }
          logger.error`resumed run ${run.runId} failed: ${String(cause)}`;
        } finally {
          await signalChannel.stop().catch((cause: unknown) => {
            logger.warn`signal channel stop failed for runId=${run.runId}: ${cause instanceof Error ? cause.message : String(cause)}`;
          });
        }
      })();
      trackRealmChildTask(resumedDone);
      resumedRunIds.push(run.runId);
    }

    // `ready` rides over the control channel back to the supervisor.
    // The supervisor's `waitForReady` consumes it on its receive side.
    // The upstream sender is constructed above so the resume loop can
    // attach a terminal-event emitter onto every resumed run's
    // `complete` promise; it is the sender `bootWorkflowChild` built (when
    // the caller supplies one), so the upstream frame sequence is
    // monotonic across the boot's `definition` frame, `ready`, every
    // `terminal.event`, and any later child-originated upstream payload.
    //
    // The supervisor accepts `ready` only right after `definition`, and
    // seeds its cohort tracking from `resumed.runs` before it reads anything
    // else. A due timer or a resumed run can send during startup, so the
    // sender holds their frames until both of these are out.
    await upstreamSender.sendNow({ type: "ready" });

    // Report self-discovered runs so the supervisor seeds its cohort
    // tracking before the dispatch loop starts.
    await upstreamSender.sendNow({
      type: "resumed.runs",
      data: { runIds: resumedRunIds },
    });
  } catch (cause) {
    // Resumed runs may already be live. Cleanup starts stopping the scheduler
    // first so due timer commits see the stop, then fails the sender before
    // awaiting async teardown or closing the reader.
    await cleanupControlLoop({ cause }).catch((cleanupError: unknown) => {
      logger.error`workflow-child: cleanup after a failed startup failed: ${cleanupError instanceof Error ? cleanupError.message : String(cleanupError)}`;
    });
    throw cause;
  }
  upstreamSender.open();

  const triggeredRunIds: string[] = [];

  // Resolve the mailbox watch registry the control loop routes `mailbox.notify`
  // frames to. Production wires it on the bindings (the substrate factory builds
  // one instance and shares it with the step agent's supervisor-backed
  // transport); a test may inject one directly through the opts, which wins.
  // Both absent leaves inbound `mailbox.notify` frames logged and dropped -- a
  // deploy with no wired mail surface.
  const mailboxWatchRegistry =
    opts.mailboxWatchRegistry ?? opts.bindings.mailboxWatchRegistry;

  const runControlLoop = async (): Promise<void> => {
    for (;;) {
      const next = await iter.next();
      if (next.done === true) return;
      if (
        await handleControlPayload(next.value, {
          bindings: opts.bindings,
          credentialsRef,
          runtimeRepoStore,
          parkReleases,
          definition,
          authorize,
          directors,
          suspendableChildHost,
          bodiesMap,
          loopBodyPreRewrite,
          spawnChild,
          loopFns,
          actionResolver,
          mailSigner,
          clock,
          newId,
          eventSender,
          upstreamSender,
          drainController,
          hostStopController,
          triggeredRunIds,
          runsInFlight,
          resumeDeliveryHold,
          heldSignalAcks,
          cancellationBarrier,
          quietCheck,
          stepSources,
          credentialMaterialRef,
          credentialWiring,
          ...(opts.substrateWriteBridge !== undefined
            ? { substrateWriteBridge: opts.substrateWriteBridge }
            : {}),
          ...(opts.outboundMailBridge !== undefined
            ? { outboundMailBridge: opts.outboundMailBridge }
            : {}),
          ...(opts.mailComposeBridge !== undefined
            ? { mailComposeBridge: opts.mailComposeBridge }
            : {}),
          ...(opts.mailboxMutationBridge !== undefined
            ? { mailboxMutationBridge: opts.mailboxMutationBridge }
            : {}),
          ...(opts.mailboxCallBridge !== undefined
            ? { mailboxCallBridge: opts.mailboxCallBridge }
            : {}),
          ...(mailboxWatchRegistry !== undefined
            ? { mailboxWatchRegistry }
            : {}),
        })
      ) {
        // shutdown received; the shutdown case already cancelled any
        // pending substrate writes before returning true.
        return;
      }
    }
  };

  // Run the control loop, then always run the cleanup above. A failing
  // cleanup surfaces on a clean exit, but must not mask a control-loop
  // error already unwinding -- so it is logged, not rethrown, in that case.
  let controlLoopFailure: { cause: unknown } | undefined;
  await runBodyThenCleanup(
    async () => {
      try {
        await runControlLoop();
      } catch (cause) {
        controlLoopFailure = { cause };
        throw cause;
      }
    },
    () => cleanupControlLoop(controlLoopFailure),
    (cause) =>
      logger.error`workflow-child: cleanup failed while unwinding a control-loop error; surfacing the control-loop error, cleanup failure: ${cause instanceof Error ? cause.message : String(cause)}`,
  );

  return {
    resumedRunIds,
    triggeredRunIds,
    finalCredentialsSnapshot: credentialsRef.current,
  };
}

// The host's control reader, closed only by `close`. The receiver closes the
// iterator it reads on its own exits: a read that rejects, a frame it
// refuses. A host's close may wait on work only the child's cleanup ends, so
// here the cleanup closes the host's iterator, as its last step.
function holdReaderOpen(reader: NdjsonReader): {
  reader: NdjsonReader;
  close: () => Promise<void>;
} {
  let lines: AsyncIterableIterator<string> | undefined;
  let ended = false;
  return {
    reader: {
      read() {
        const raw = reader.read();
        lines = raw;
        const held: AsyncIterableIterator<string> = {
          async next() {
            const result = await raw.next();
            if (result.done === true) ended = true;
            return result;
          },
          return: () => Promise.resolve({ done: true, value: undefined }),
          [Symbol.asyncIterator]: () => held,
        };
        return held;
      },
    },
    async close() {
      if (ended) return;
      ended = true;
      await lines?.return?.();
    },
  };
}

/**
 * Stop the host scheduler as one step of a teardown. A stop that fails is
 * logged, not thrown, so the teardown goes on, whether the host's stop
 * rejects or throws before it returns its promise.
 */
export async function stopHostScheduler(
  bindings: RunWorkflowChildBindings,
): Promise<void> {
  try {
    await bindings.stopScheduler();
  } catch (cause) {
    logger.warn`stopping the host scheduler failed: ${cause instanceof Error ? cause.message : String(cause)}`;
  }
}

// Whether every run only waits on input from outside, for a supervisor that
// stops the child once it is. Unless the request is a probe, buffered events
// are made durable and input on its way to a run is delivered first, so the
// answer holds for the log the stopped child would leave. A check that fails
// is reported, not retried: the supervisor refuses the standby attempt with
// it.
async function answerQuiet(
  ctx: {
    bindings: RunWorkflowChildBindings;
    runtimeRepoStore: RepoStore;
    upstreamSender: ControlChannelSender;
    quietCheck: { current: AbortController | null };
  },
  data: Extract<ControlPayload, { type: "quiet.request" }>["data"],
): Promise<void> {
  // The supervisor has one standby attempt or idle check out at a time, so a
  // check still waiting when the next arrives belongs to one it gave up on.
  ctx.quietCheck.current?.abort();
  // A probe is answered from memory alone, so a busy child reads no history
  // to say it works. It cannot tell that the run has ended either; the full
  // check that follows an idle answer reports that.
  if (data.probe === true) {
    ctx.quietCheck.current = null;
    const nextTimer = ctx.bindings.earliestQueuedTimer();
    const snapshot = activitySnapshot();
    await ctx.upstreamSender.send({
      type: "quiet.response",
      data: {
        requestId: data.requestId,
        ...snapshot,
        ...(snapshot.quiet && nextTimer !== undefined
          ? { wakeAt: nextTimer.toISOString() }
          : {}),
      },
    });
    return;
  }
  const superseded = new AbortController();
  ctx.quietCheck.current = superseded;
  let quiet = false;
  let quietForMs = 0;
  let ended = false;
  let deferMail = false;
  let wakeAt: Date | undefined;
  let error: string | undefined;
  try {
    const readRun = async () =>
      resumeFromLog(data.runId, await ctx.runtimeRepoStore.read(data.runId));
    ended = isTerminalRunPhase((await readRun()).phase);
    for (let looks = 1; !ended; looks += 1) {
      if (data.wait) await whenQuiet(superseded.signal);
      const decision = await settleActivity();
      quiet = decision.quiet;
      quietForMs = decision.quietForMs;
      // Read with `quiet`: a timer that leaves the queue after the decision
      // is still reported, and wakes the deployment at once.
      wakeAt = ctx.bindings.earliestQueuedTimer();
      // The run can end while the check waits or makes its events durable.
      const run = await readRun();
      ended = isTerminalRunPhase(run.phase);
      // Work that started meanwhile, such as a step a timer began, may
      // already have written history, so the decision no longer holds.
      if (!decision.stillHolds()) quiet = false;
      if (quiet) {
        deferMail = mailCanWait(run);
        break;
      }
      // A check that does not wait gives up on a working child at once. What
      // started may only have been the delivery of what this check's own
      // flush wrote, which leaves the child quiet with nothing more to
      // flush, so it looks once more before answering.
      if (!data.wait && (!activitySnapshot().quiet || looks > 1)) break;
    }
  } catch (cause) {
    if (superseded.signal.aborted) return;
    error = cause instanceof Error ? cause.message : String(cause);
    logger.warn`workflow-child quiet check failed: ${error}`;
    quiet = false;
  } finally {
    if (ctx.quietCheck.current === superseded) ctx.quietCheck.current = null;
  }
  if (superseded.signal.aborted) return;
  await ctx.upstreamSender.send({
    type: "quiet.response",
    data: ended
      ? { requestId: data.requestId, ended: true }
      : {
          requestId: data.requestId,
          ...(quiet
            ? {
                quiet: true as const,
                quietForMs,
                ...(deferMail ? { deferMail: true as const } : {}),
              }
            : {
                quiet: false as const,
                ...(error !== undefined ? { error } : {}),
              }),
          ...(wakeAt !== undefined ? { wakeAt: wakeAt.toISOString() } : {}),
        },
  });
}

/**
 * Handle a single control-channel payload. Returns `true` when the
 * payload signals shutdown so the caller exits the loop; otherwise
 * `false`.
 */
async function handleControlPayload(
  payload: ControlPayload,
  ctx: {
    bindings: RunWorkflowChildBindings;
    credentialsRef: CredentialsSnapshotRef;
    runtimeRepoStore: RepoStore;
    parkReleases: ParkReleases;
    definition: WorkflowDefinition;
    authorize: WorkflowAuthorizeFn;
    directors: DirectorRegistry;
    suspendableChildHost: HostSpawnSuspendableChild | undefined;
    bodiesMap: ReadonlyMap<string, WorkflowDefinition>;
    loopBodyPreRewrite: ReadonlyMap<string, WorkflowDefinition>;
    spawnChild: HostSpawnChild;
    loopFns: LoopFnRegistry;
    actionResolver: (ref: string) => ActionHandler;
    clock: () => Date;
    newId: (prefix: string) => string;
    eventSender: ReturnType<typeof createEventChannelSender>;
    upstreamSender: ControlChannelSender;
    drainController: DrainController;
    hostStopController: AbortController;
    triggeredRunIds: string[];
    runsInFlight: Map<string, RuntimeWorkflowRun>;
    resumeDeliveryHold: ResumeDeliveryHold;
    heldSignalAcks: Set<Promise<void>>;
    cancellationBarrier: ReturnType<typeof createCancellationBarrier>;
    quietCheck: { current: AbortController | null };
    stepSources: StepSources;
    credentialMaterialRef: CredentialMaterialRef;
    credentialWiring: CredentialWiring;
    substrateWriteBridge?: SubstrateWriteResponseSink;
    outboundMailBridge?: ChildOutboundMailBridge;
    mailComposeBridge?: ChildMailComposeBridge;
    mailSigner: MailSigner;
    mailboxMutationBridge?: ChildMailboxMutationBridge;
    mailboxCallBridge?: ChildMailboxCallBridge;
    mailboxWatchRegistry?: MailboxWatchRegistry;
  },
): Promise<boolean> {
  switch (payload.type) {
    case "trigger.fire": {
      assertDeploymentTopLevelRun(
        payload.data.runId,
        ctx.bindings.topLevelRunId,
        "trigger.fire names",
      );
      // One driver per runId. If this child is already driving this
      // runId -- self-discovery resumed it, or an earlier trigger opened
      // it -- a duplicate/stale trigger frame (which carries the local part
      // of the deployment's mail address as the runId and no resumeFromEvents)
      // must NOT spawn a second `runtimeRun`. A
      // second concurrent driver would race the live one to settle the
      // same residual and the loser throws an uncaught TransitionError,
      // and even a driver that avoided the throw would double-emit the
      // terminal. The live driver's completion continuation owns the
      // single terminal emission; the supervisor's terminal-event-driven
      // `markConsumed` consumes the original message off that one terminal,
      // so no work is dropped by declining here. Record the runId and signal
      // "handled, not shutdown" the same way the normal trigger case
      // returns, without awaiting the live handle's `complete` inline
      // (that would block the control loop).
      if (ctx.runsInFlight.has(payload.data.runId)) {
        ctx.triggeredRunIds.push(payload.data.runId);
        void answerInputTaken(
          ctx.upstreamSender,
          payload.data.requestId,
          payload.data.runId,
          false,
        );
        return false;
      }
      // The supervisor resolved the inbound mail to the run's input (the
      // conversation text plus references to attachment bytes it committed to
      // the workflow-run substrate) and shipped it in the frame. It becomes
      // the run's trigger payload; the one-step workflow's first step defaults
      // its input selector to `trigger.payload` (defineWorkflow's default-input
      // convention), so the step input resolves to the inbound message and
      // `agent.send` receives it once its attachment references are resolved to
      // bytes at send time.
      const triggerPayload = payload.data.payload;
      const { env, signalChannel } = buildRuntimeEnv({
        runId: payload.data.runId,
        bindings: ctx.bindings,
        runtimeRepoStore: ctx.runtimeRepoStore,
        authorize: ctx.authorize,
        directors: ctx.directors,
        suspendableChildHost: ctx.suspendableChildHost,
        bodiesMap: ctx.bodiesMap,
        loopBodyPreRewrite: ctx.loopBodyPreRewrite,
        spawnChild: ctx.spawnChild,
        loopFns: ctx.loopFns,
        actionResolver: ctx.actionResolver,
        clock: ctx.clock,
        newId: ctx.newId,
        drainController: ctx.drainController,
        hostStop: ctx.hostStopController.signal,
        stepSources: ctx.stepSources,
        credentialWiring: ctx.credentialWiring,
        credentialsRef: ctx.credentialsRef,
        mailSigner: ctx.mailSigner,
        ...(ctx.mailboxCallBridge !== undefined
          ? { mailboxCallBridge: ctx.mailboxCallBridge }
          : {}),
        onEvent: (event) => {
          void ctx.eventSender.send(event).catch((cause) => {
            logger.error`event-channel send failed during run ${payload.data.runId}: ${String(cause)}`;
          });
        },
        upstreamSender: ctx.upstreamSender,
      });
      const handle = runtimeRun(ctx.definition, env, {
        runId: payload.data.runId,
        consumedMail: payload.data.mailIdentity,
        triggerPayload,
      });
      ctx.runsInFlight.set(payload.data.runId, handle);
      const startedDone = handle.started.then((committed) =>
        answerInputTaken(
          ctx.upstreamSender,
          payload.data.requestId,
          payload.data.runId,
          committed,
        ),
      );
      trackRealmChildTask(startedDone);
      // Fan the run's terminal status back to the supervisor over the
      // upstream control channel. The supervisor's dispatch loop and
      // any armed drainTimeout accumulator subscribe through the
      // per-cohort broadcaster the supervisor owns; the broadcaster
      // settles when this frame lands. The runtime body commits the
      // terminal event to the workflow-run substrate as part of the
      // same lifecycle moment, so the on-disk audit chain and the
      // peer notification originate from the same code path.
      const triggeredDone = (async () => {
        try {
          const result = await handle.complete;
          ctx.runsInFlight.delete(payload.data.runId);
          await emitTerminalEvent(ctx.upstreamSender, result);
        } catch (cause) {
          ctx.runsInFlight.delete(payload.data.runId);
          if (cause instanceof WorkflowHostStoppedError) {
            if (cause.cause !== undefined) {
              logger.debug`triggered run ${payload.data.runId} detached during host stop: ${String(cause.cause)}`;
            }
            return;
          }
          logger.error`triggered run ${payload.data.runId} failed: ${String(cause)}`;
        } finally {
          await signalChannel.stop().catch((cause: unknown) => {
            logger.warn`signal channel stop failed for runId=${payload.data.runId}: ${cause instanceof Error ? cause.message : String(cause)}`;
          });
        }
      })();
      trackRealmChildTask(triggeredDone);
      ctx.triggeredRunIds.push(payload.data.runId);
      return false;
    }
    case "authority.set": {
      applyAuthority(
        payload.data,
        ctx.credentialsRef,
        ctx.credentialMaterialRef,
      );
      return false;
    }
    case "grants-updated": {
      // The supervisor pushes the fresh snapshot inline. Replace the
      // closure-local snapshot reference so every subsequent
      // `authorize` call against the credentials-backed closure
      // (`createCredentialsBackedAuthorize`) reads the new per-step
      // grants without reconstructing the workflow env. The optional
      // `stepHashes` cross-check is informational: when present, a
      // mismatch against the snapshot's per-step contentHash crashes
      // the child rather than silently honoring a desynchronized
      // push.
      const snapshot = fromCredentialsSnapshotPayload(payload.data.snapshot);
      if (payload.data.stepHashes !== undefined) {
        for (const step of snapshot.steps) {
          const expected = payload.data.stepHashes[step.stepId];
          if (expected !== undefined && expected !== step.contentHash) {
            throw new Error(
              `workflow-child grants-updated: stepHashes pin for ${step.stepId} (${expected}) does not match snapshot contentHash (${step.contentHash})`,
            );
          }
        }
      }
      ctx.credentialsRef.current = snapshot;
      return false;
    }
    case "credentials-updated": {
      // Merge the delivery into the live cell (see `mergeCredentialDelivery`):
      // materials upsert by credentialId, bindings by (consumer, handle), and
      // `revoke` drops named credentialIds plus any binding referencing them.
      // Merge rather than wholesale-replace because the cell has several
      // independently-scoped producers, so a swap would evict another
      // producer's credentials. The result is assigned in one atomic
      // whole-object swap, so a concurrent reader never observes a torn cell.
      // The secret stays on this ref only; nothing here copies it into a
      // snapshot, event, or state.
      ctx.credentialMaterialRef.current = mergeCredentialDelivery(
        ctx.credentialMaterialRef.current,
        payload.data.delivery,
        payload.data.revoke,
      );
      return false;
    }
    case "signal.deliver": {
      // Drop a delivery for a run this child is not driving. The dispatch path
      // only ever targets a live run id, but a stale or mis-routed frame -- a
      // synthetic body-child id, or a run that crashed and has not been
      // re-discovered -- must not commit an orphan `SignalReceived` to a log no
      // awaiter is tailing. `runsInFlight` is the one-driver authority on which
      // runs this child drives.
      const acknowledge = (committed: boolean) =>
        answerInputTaken(
          ctx.upstreamSender,
          payload.data.requestId,
          payload.data.runId,
          committed,
        );
      if (!ctx.runsInFlight.has(payload.data.runId)) {
        logger.warn`signal.deliver for run ${payload.data.runId} which is not in flight; dropping (signalName=${payload.data.signalName})`;
        void acknowledge(false);
        return false;
      }
      const deliver = (): void => {
        // Land the signal as a `SignalReceived` commit on the run's
        // event log. The signal-channel substrate's `subscribeKind`
        // peer (the per-run signal channel installed at run start) is
        // what resolves any pending `awaitNext` awaiter -- the
        // control-loop's job is just to commit. Constructing an
        // ad-hoc signal channel scoped to this runId keeps the
        // control-loop free of per-run signal-channel bookkeeping
        // while still routing through the canonical writer path.
        //
        // The deliver path writes through the proxy substrate, which the
        // sidecar's substrate factory wraps with a pack-push
        // hook. The hook emits a `pack.push.request` on the upstream
        // control channel and awaits the supervisor's matching
        // `pack.push.response` on the same downstream stream this
        // iterator pulls from. Awaiting the deliver inline blocks the
        // iterator from pulling the response that resolves the deliver
        // -- a deadlock observed end-to-end with the workflow-run
        // pack-pushing wrapper. Fire the deliver off the loop so the
        // iterator continues pumping `pack.push.response` (and any other
        // downstream payload) while the deliver settles in the
        // background. A commit failure surfaces via the logger; the
        // runtime body's `signalChannel.awaitNext` peer either resolves
        // (deliver landed) or remains pending until a subsequent
        // delivery.
        const endDelivery = beginDelivery();
        const transientSignalChannel = createWorkflowHostSignalChannel({
          repoStore: ctx.bindings.substrate,
          runtimeStore: ctx.runtimeRepoStore,
          principal: ctx.bindings.principal,
          repoId: ctx.bindings.workflowRunRepoId,
          ref: ctx.bindings.workflowRunRef,
          runId: payload.data.runId,
          readState: () => emptyState(payload.data.runId),
          newId: () => ctx.newId("sig"),
          clock: ctx.clock,
        });
        const deliveryDone = (async () => {
          let committed = false;
          try {
            committed = await transientSignalChannel.land(
              payload.data.signalName,
              payload.data.payload,
              payload.data.signalId,
              ...(payload.data.correlationId !== undefined
                ? [payload.data.correlationId]
                : []),
            );
            if (!committed) {
              logger.warn`signal.deliver for run ${payload.data.runId} whose log already ended; refusing it (signalName=${payload.data.signalName})`;
            }
          } catch (cause) {
            const reason =
              cause instanceof Error ? cause.message : String(cause);
            logger.warn`signal.deliver commit failed runId=${payload.data.runId} signalName=${payload.data.signalName}: ${reason}`;
          } finally {
            await transientSignalChannel.stop();
            await acknowledge(committed);
            endDelivery();
          }
        })();
        trackRealmChildTask(deliveryDone);
      };
      // A held signal is not counted as a delivery: it would keep the process
      // from going quiet, which is what ends a hold no re-park ends. The
      // supervisor still waits for the answer before it stops the child.
      const held = ctx.resumeDeliveryHold.until(
        payload.data.runId,
        payload.data.signalName,
      );
      if (held === undefined) {
        deliver();
        return false;
      }
      const pendingAck = held.then(async (canLand) => {
        if (canLand && ctx.runsInFlight.has(payload.data.runId)) {
          deliver();
        } else {
          logger.warn`signal.deliver held for run ${payload.data.runId} signalName=${payload.data.signalName} can no longer land; refusing it`;
          await acknowledge(false);
        }
      });
      ctx.heldSignalAcks.add(pendingAck);
      void pendingAck.finally(() => {
        ctx.heldSignalAcks.delete(pendingAck);
      });
      return false;
    }
    case "cancel.prepare": {
      // Preparation flushes through the same IPC stream; keep consuming replies.
      const cancelDone = ctx.cancellationBarrier
        .prepare(payload.data)
        .then(() =>
          ctx.runsInFlight
            .get(payload.data.runId)
            ?.applyCommittedCancellation(),
        )
        .catch((error: unknown) => {
          logger.error`Failed to apply cancellation for ${payload.data.runId}: ${error instanceof Error ? error.message : String(error)}`;
        });
      trackRealmChildTask(cancelDone);
      return false;
    }
    case "cancel.committed": {
      ctx.cancellationBarrier.complete(payload.data);
      return false;
    }
    case "cancel.prepared": {
      throw new Error("workflow-child received an upstream cancellation reply");
    }
    case "input.taken": {
      throw new Error("workflow-child received an upstream input reply");
    }
    case "drain": {
      // The supervisor's `drain` control mail flips the controller's
      // signal. The runtime body's four observation points read the
      // signal on their next tick; cancel-mode steps abort their
      // local controllers, wait-mode steps continue. The
      // supervisor's drainTimeout accumulator (host-side) escalates
      // to a signed CancelRequested if cancel-mode work outlasts the
      // deadline.
      logger.info`workflow-child drain requested (deadlineMs=${String(payload.data.deadlineMs)})`;
      ctx.drainController.requestDrain();
      return false;
    }
    case "shutdown": {
      logger.info`workflow-child shutdown requested (${payload.data.reason})`;
      // Before the writes are cancelled, so the scheduler takes a commit this
      // cancels for the stop it is, not a failure, and parked runs detach cleanly.
      void stopHostScheduler(ctx.bindings);
      ctx.hostStopController.abort();
      if (ctx.substrateWriteBridge !== undefined) {
        ctx.substrateWriteBridge.cancelAll("workflow-child shutdown requested");
      }
      return true;
    }
    case "definition":
    case "ready": {
      // `definition` and `ready` are child->supervisor frames; receiving
      // one on the child's downstream side is a protocol violation that
      // the sender should not be able to produce against the typed union.
      throw new Error(
        `workflow-child received a \`${payload.type}\` frame on its inbound control channel; this is a supervisor-only payload`,
      );
    }
    case "recycle.request": {
      // `recycle.request` is the child->supervisor self-initiated
      // recycle path; receiving one on the child's downstream side is
      // the same shape of protocol violation as a downstream `ready`.
      throw new Error(
        "workflow-child received a `recycle.request` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "substrate.write.request": {
      // `substrate.write.request` is the child->supervisor proxied
      // write path; receiving one on the child's downstream side is a
      // protocol violation in the same shape as a downstream `ready`.
      throw new Error(
        "workflow-child received a `substrate.write.request` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "substrate.merge.response": {
      // `substrate.merge.response` is the child->supervisor merge
      // result frame; receiving one on the child's downstream side is
      // a protocol violation in the same shape as a downstream
      // `ready`.
      throw new Error(
        "workflow-child received a `substrate.merge.response` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "substrate.write-delta.request":
    case "substrate.delta.response": {
      // The child->supervisor half of a proxied delta write.
      throw new Error(
        `workflow-child received a \`${payload.type}\` frame on its inbound control channel; this is a child-only upstream payload`,
      );
    }
    case "terminal.event": {
      // `terminal.event` is the child->supervisor terminal-run
      // notification frame; receiving one on the child's downstream
      // side is a protocol violation in the same shape as a downstream
      // `ready` or `recycle.request`.
      throw new Error(
        "workflow-child received a `terminal.event` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "park.notify": {
      // `park.notify` is the child->supervisor suspension-notification
      // frame; receiving one on the child's downstream side is a
      // protocol violation in the same shape as a downstream
      // `terminal.event`.
      throw new Error(
        "workflow-child received a `park.notify` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "park.release": {
      throw new Error(
        "workflow-child received a `park.release` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "outbound.message": {
      // `outbound.message` is the child->supervisor outbound-mail
      // request frame; receiving one on the child's downstream side is a
      // protocol violation in the same shape as a downstream `ready`.
      throw new Error(
        "workflow-child received an `outbound.message` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "outbound.result": {
      // Route the supervisor's signed-send result to the outbound-mail
      // bridge if one is wired. A result that lands without an active
      // bridge means a stale supervisor frame for which no awaiter
      // exists; log and drop rather than throwing so the runtime keeps
      // progressing.
      if (ctx.outboundMailBridge === undefined) {
        logger.warn`workflow-child outbound.result received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.outboundMailBridge.handleResult(payload.data);
      return false;
    }
    case "mail.compose.request": {
      // `mail.compose.request` is the child->supervisor compose request;
      // receiving one on the child's downstream side is a protocol
      // violation in the same shape as a downstream `outbound.message`.
      throw new Error(
        "workflow-child received a `mail.compose.request` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "mail.compose.response": {
      // A response without a bridge is a stale frame no awaiter wants;
      // log and drop (mirrors the `outbound.result` arm).
      if (ctx.mailComposeBridge === undefined) {
        logger.warn`workflow-child mail.compose.response received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.mailComposeBridge.handleResult(payload.data);
      return false;
    }
    case "mailbox.notify": {
      // Route the supervisor's new-mail notification to the child's watch
      // registry so a step agent's `watch`/`mail_wait` observes the arrival.
      // A notify that lands without a registry means no watcher on the child
      // side asked for inbound events; log and drop rather than throwing so
      // the runtime keeps progressing (mirrors the `outbound.result` arm).
      if (ctx.mailboxWatchRegistry === undefined) {
        logger.warn`workflow-child mailbox.notify received without a watch registry wired; mailbox=${payload.data.mailbox} uid=${String(payload.data.uid)} dropped`;
        return false;
      }
      ctx.mailboxWatchRegistry.fire(payload.data.mailbox, {
        type: "exists",
        uid: payload.data.uid,
        headers: payload.data.headers,
      });
      return false;
    }
    case "mailbox.mutate.request": {
      // `mailbox.mutate.request` is the child->supervisor mailbox-mutation
      // request frame; receiving one on the child's downstream side is a
      // protocol violation in the same shape as a downstream
      // `outbound.message`.
      throw new Error(
        "workflow-child received a `mailbox.mutate.request` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "mailbox.mutate.response": {
      // Route the supervisor's applied-mutation result to the
      // mailbox-mutation bridge if one is wired. A response that lands
      // without an active bridge means a stale supervisor frame for which
      // no awaiter exists; log and drop rather than throwing so the
      // runtime keeps progressing (mirrors the `outbound.result` arm).
      if (ctx.mailboxMutationBridge === undefined) {
        logger.warn`workflow-child mailbox.mutate.response received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.mailboxMutationBridge.handleResult(payload.data);
      return false;
    }
    case "mailbox.call.request": {
      // `mailbox.call.request` is the child->supervisor mailbox-call frame;
      // receiving one on the child's downstream side is a protocol violation
      // in the same shape as a downstream `mailbox.mutate.request`.
      throw new Error(
        "workflow-child received a `mailbox.call.request` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "mailbox.call.response": {
      // Route the supervisor's answer to the mailbox-call bridge if one is
      // wired. A response that lands without an active bridge means a stale
      // frame for which no awaiter exists; log and drop rather than throwing
      // so the runtime keeps progressing.
      if (ctx.mailboxCallBridge === undefined) {
        logger.warn`workflow-child mailbox.call.response received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.mailboxCallBridge.handleResult(payload.data);
      return false;
    }
    case "substrate.merge.request": {
      // Route the request to the substrate-write bridge if one is
      // wired. A request that lands without an active bridge means a
      // stale supervisor frame for which no awaiter exists; log and
      // drop rather than throwing so the runtime keeps progressing.
      if (ctx.substrateWriteBridge === undefined) {
        logger.warn`workflow-child substrate.merge.request received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.substrateWriteBridge.handleMergeRequest(payload.data);
      return false;
    }
    case "substrate.delta.request": {
      // Same routing as `substrate.merge.request`, for a delta write.
      if (ctx.substrateWriteBridge === undefined) {
        logger.warn`workflow-child substrate.delta.request received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.substrateWriteBridge.handleDeltaRequest(payload.data);
      return false;
    }
    case "substrate.write.response": {
      // Route the response to the substrate-write bridge if one is
      // wired. A response that lands without an active bridge means a
      // stale supervisor frame for which no awaiter exists; log and
      // drop rather than throwing so the runtime keeps progressing.
      if (ctx.substrateWriteBridge === undefined) {
        logger.warn`workflow-child substrate.write.response received without a bridge wired; requestId=${payload.data.requestId} dropped`;
        return false;
      }
      ctx.substrateWriteBridge.handleWriteResponse(payload.data);
      return false;
    }
    case "quiet.request": {
      // Answered off the loop: a wait for quiet can outlast many frames, and
      // the flush it starts with needs the write responses this loop takes.
      void answerQuiet(ctx, payload.data).catch((cause: unknown) => {
        logger.error`workflow-child quiet.response send failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
      return false;
    }
    case "quiet.response": {
      throw new Error(
        "workflow-child received a `quiet.response` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "parked-correlations.request": {
      // Answer the supervisor's re-registration enumeration from durable
      // state. Awaiting inline is safe -- unlike `signal.deliver`, this
      // reads (self-discovery + the snapshot binding) and sends one upstream
      // reply without awaiting any downstream frame, so it cannot deadlock
      // the iterator against a response it is itself blocking. A store
      // inconsistency (an enumerated park with no durable snapshot, or no
      // binding to recover one) throws out of the loop like the other
      // invariant-violation arms rather than dropping a correlation the hub
      // is waiting to register.
      const read = ctx.parkReleases.beginRead();
      const parked = await collectParkedApprovalCorrelations({
        substrate: ctx.bindings.substrate,
        repoId: ctx.bindings.workflowRunRepoId,
        runtimeRepoStore: ctx.runtimeRepoStore,
        ...(ctx.bindings.loadParkedApproval !== undefined
          ? { loadParkedApproval: ctx.bindings.loadParkedApproval }
          : {}),
        ...(ctx.bindings.readParkedApprovalOps !== undefined
          ? { readParkedApprovalOps: ctx.bindings.readParkedApprovalOps }
          : {}),
      });
      // The read is committed history, which can still show a wait this
      // child released ahead of a write that has not landed. A register for
      // it would go out after its release and nothing would stop its
      // resends. The filter and the send run without yielding, so a release
      // after the filter reaches the supervisor after this answer.
      const current = read.leaveOutReleased(parked);
      await ctx.upstreamSender.send({
        type: "parked-correlations.response",
        data: { requestId: payload.data.requestId, parked: current },
      });
      return false;
    }
    case "resumed.runs": {
      // `resumed.runs` is the child->supervisor self-discovery report;
      // receiving one on the child's downstream side is a protocol
      // violation in the same shape as a downstream `ready`.
      throw new Error(
        "workflow-child received a `resumed.runs` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
    case "parked-correlations.response": {
      // `parked-correlations.response` is the child->supervisor reply frame;
      // receiving one on the child's downstream side is a protocol violation
      // in the same shape as a downstream `substrate.merge.response`.
      throw new Error(
        "workflow-child received a `parked-correlations.response` frame on its inbound control channel; this is a child-only upstream payload",
      );
    }
  }
}

/**
 * Construct a `WorkflowRuntimeEnv` for one run. Each run gets its own
 * `BlobSubstrate` and `SignalChannel` because both are per-run by
 * shape; the substrate handle and per-deployment `RepoStore` adapter
 * are shared across runs.
 */

/**
 * Force-resolve every `action` handler ref these definitions run against the
 * resolver, so a missing action handler surfaces before the run starts rather
 * than when the action is first invoked. The walk is `LOOP_BODY_DESCENT`: a
 * loop body shares this env, and an inline onTrigger or childWorkflow body
 * does not. The establish caller passes those lifted bodies as their own
 * definitions; a spawned body passes only the definition it is about to run,
 * and a grandchild action is resolved when that grandchild builds its own env.
 */
export function eagerlyResolveActionHandlers(
  definitions: readonly WorkflowDefinition[],
  actionResolver: (ref: string) => ActionHandler,
): void {
  for (const definition of definitions) {
    walkWorkflowSteps({
      definition,
      descent: LOOP_BODY_DESCENT,
      context: "eagerlyResolveActionHandlers: ",
      visit: ({ step }) => {
        if (step.kind === "action") {
          // Throws (fail closed) if the handler names no export, or a non-function.
          actionResolver(step.handler);
        }
      },
    });
  }
}

function unwiredMailPartReader(): MailPartReader {
  return {
    read(ref) {
      return Promise.reject(
        new Error(
          `mail part reader: this child has no mailbox call bridge; cannot read ${ref}`,
        ),
      );
    },
  };
}

function buildRuntimeEnv(args: {
  runId: string;
  bindings: RunWorkflowChildBindings;
  runtimeRepoStore: RepoStore;
  authorize: WorkflowAuthorizeFn;
  directors: DirectorRegistry;
  suspendableChildHost: HostSpawnSuspendableChild | undefined;
  bodiesMap: ReadonlyMap<string, WorkflowDefinition>;
  loopBodyPreRewrite: ReadonlyMap<string, WorkflowDefinition>;
  spawnChild: HostSpawnChild;
  loopFns: LoopFnRegistry;
  actionResolver: (ref: string) => ActionHandler;
  clock: () => Date;
  newId: (prefix: string) => string;
  drainController: DrainController;
  hostStop: AbortSignal;
  stepSources: StepSources;
  credentialWiring: CredentialWiring;
  credentialsRef: CredentialsSnapshotRef;
  mailSigner: MailSigner;
  mailboxCallBridge?: ChildMailboxCallBridge;
  onEvent: (event: EventPayload) => void;
  upstreamSender: ControlChannelSender;
  onSignalAwaiter?: (park: { runId: string; name: string }) => void;
}): {
  env: WorkflowRuntimeEnv;
  signalChannel: ReturnType<typeof createWorkflowHostSignalChannel>;
} {
  const signalChannel = createWorkflowHostSignalChannel({
    repoStore: args.bindings.substrate,
    runtimeStore: args.runtimeRepoStore,
    principal: args.bindings.principal,
    repoId: args.bindings.workflowRunRepoId,
    ref: args.bindings.workflowRunRef,
    runId: args.runId,
    readState: () => emptyState(args.runId),
    newId: () => args.newId("sig"),
    clock: args.clock,
  });
  const blobs = createWorkflowRunBlobSubstrate({
    substrate: args.bindings.substrate,
    repoId: args.bindings.workflowRunRepoId,
    principal: args.bindings.principal,
    runId: args.runId,
    ref: args.bindings.workflowRunRef,
  });
  // The supervisor committed each part before the trigger. A step asks it
  // for the bytes. A child with no call bridge cannot read them; inlined
  // text never asks.
  const mailPartReader =
    args.mailboxCallBridge === undefined
      ? unwiredMailPartReader()
      : createSupervisorBackedMailPartReader({
          callBridge: args.mailboxCallBridge,
          runId: args.runId,
        });
  // Wrap the step invoker so every `InferenceEvent` the harness emits
  // funnels through the per-run `onEvent` closure, which forwards
  // the event up the HMAC-authenticated event channel. The wrap is
  // the only translation point between the workflow-runtime's
  // narrow `StepInvoker` shape (no event slot) and the host's
  // `ChildStepInvoker` shape (carries onEvent), so the workflow-
  // runtime never has to know an event firehose exists.
  const invokeStep: StepInvoker = async (req) => {
    return args.bindings.invokeStep(
      req,
      args.onEvent,
      args.authorize,
      args.stepSources,
      args.credentialWiring,
      mailPartReader,
    );
  };
  // Adapt the host binding (which takes the run's `onEvent` sink) down to the
  // runtime's narrow `SpawnSuspendableChild` by injecting THIS run's event
  // funnel -- the same closure `invokeStep` forwards -- so a body's live
  // inference events ride the parent run's event channel to the hub stream
  // (and inherit its loud-on-failure logging), while the runtime env keeps the
  // narrow contract with no event slot. The run's live credential-material cell
  // rides the same seam so the body's inference resolves its source secret
  // against the parent's current delivery, reached live on a rotation.
  const inherited: ChildInheritance = {
    material: args.credentialWiring.materialRef,
    parentGrants: createSnapshotGrantsReader(
      args.credentialsRef,
      "sidecar child: the top-level run",
    ),
    hostStop: args.hostStop,
  };
  const hostSuspendable = args.suspendableChildHost;
  const spawnSuspendableChild: SpawnSuspendableChild | undefined =
    hostSuspendable === undefined
      ? undefined
      : (spawnInput) => hostSuspendable(spawnInput, args.onEvent, inherited);
  // Same adaptation for the terminal childWorkflow seam: inject THIS run's event
  // funnel so a child's live inference events ride the parent run's channel, and
  // the live credential-material cell so the child's inference resolves its
  // source secret against the parent's current delivery, while the runtime env
  // keeps the narrow `SpawnChildWorkflow` (no event slot).
  const spawnChild: SpawnChildWorkflow = (spawnInput) =>
    args.spawnChild(spawnInput, args.onEvent, inherited);
  const env: WorkflowRuntimeEnv = {
    repoStore: args.runtimeRepoStore,
    scheduler: args.bindings.scheduler,
    signalChannel,
    blobs,
    directors: args.directors,
    authorize: args.authorize,
    invokeStep,
    spawnChild,
    // The deployment's addressable run. Its parks are registered with the hub
    // through the notify sink below, and a resolved decision is delivered back
    // onto this run's own channel.
    hasUpstreamSignalResolver: true,
    // Resolve a loop's `while`/`carry` refs against the closure's loop module.
    // Every ref was force-resolved at establish, so a lookup here cannot fail
    // for a definition that passed startup.
    loopFns: args.loopFns,
    // Wire the suspendable-child seam only when the host supplied it; a child
    // that never runs an onTrigger section omits the binding, and the runtime
    // body fails loud if a workflow reaches a section the env did not wire.
    ...(spawnSuspendableChild !== undefined ? { spawnSuspendableChild } : {}),
    clock: args.clock,
    newId: args.newId,
    drain: args.drainController,
    hostStop: args.hostStop,
    // Forward a control-plane suspension up the same upstream control
    // channel `terminal.event` rides, so the supervisor can stamp the
    // deployment identity and register the correlation at the hub. The
    // runtime body fires this once per fresh park on a reserved
    // `signalName(correlationId)` channel.
    onPark: (park) => {
      void emitParkNotify(args.upstreamSender, park);
    },
    ...(args.onSignalAwaiter !== undefined
      ? { onSignalAwaiter: args.onSignalAwaiter }
      : {}),
    // Let the resume classifier recover a step that crashed across the park
    // boundary. Absent (tests, the recursive child-workflow adapter) leaves a
    // crashed invocation a terminal failure.
    ...(args.bindings.readParkedApprovalOps !== undefined
      ? { readParkedApprovalOps: args.bindings.readParkedApprovalOps }
      : {}),
    ...(args.bindings.persistRecoveredPark !== undefined
      ? { persistRecoveredPark: args.bindings.persistRecoveredPark }
      : {}),
    // Let a resume relay a body's approval its container never did.
    ...(args.bindings.loadParkedApproval !== undefined
      ? { loadParkedApproval: args.bindings.loadParkedApproval }
      : {}),
  };
  // The suspendable-loop executor runs each iteration's body under THIS run's
  // inherited env (its real tool-bearing invokeStep, invokeAction, credentials
  // authorize, effect ledger, and durable shared repoStore/blobs), giving the
  // body only its own substrate-backed signal channel -- the inherited-env
  // iteration model plus park capability, distinct from an onTrigger body's
  // fresh capped env. Resolved from the bodies map by ref (loop
  // bodies were registered there at establish) and wrapped with this run's
  // event funnel. Assigned AFTER env construction because it closes over `env`.
  const loopIterationHost = createInMemorySpawnSuspendableChild({
    bodies: args.bodiesMap,
    runSuspendableChild: async (loopInput, _onEvent) => {
      // Stage this iteration's own grants file BEFORE the body runs (i.e.
      // before `createLoopIterationHandle` drives the iteration's first event
      // append, which writes the file), so a `childWorkflow` grandchild spawned
      // from the body reads it as authority (the sidecar's runChild fails
      // closed on a missing parent grants file). This ordering is
      // LOAD-BEARING: grants staged after the iteration's first events fail
      // its appends -- see `capAndStageChildGrants`.
      // The cap must walk the PRE-rewrite loop body (grandchild still inline);
      // the rewritten body in `bodiesMap` would skip the grandchild's resources.
      // Every loop body is registered in `loopBodyPreRewrite` at establish under
      // the same ref the runtime dispatches, so a miss is a defect -- fail loud
      // rather than silently skip, which would re-open the fail-closed
      // grandchild spawn. The BINDING is a separate sidecar-only seam: `runLocal`
      // keeps no per-run grants file (its grandchild spawn never fails closed),
      // so it omits the binding, and an absent binding leaves the iteration
      // with no grants file -- matching the in-process model with no disk
      // authority.
      const preRewriteBody = args.loopBodyPreRewrite.get(
        loopInput.definitionRef,
      );
      if (preRewriteBody === undefined) {
        throw new Error(
          `workflow-child: loop iteration ${loopInput.childRunId} has no ` +
            `pre-rewrite body registered for ref ${loopInput.definitionRef}`,
        );
      }
      await args.bindings.stageLoopIterationGrants?.({
        parentRunId: loopInput.parentRunId,
        childRunId: loopInput.childRunId,
        definition: preRewriteBody,
      });
      const childSignalChannel = createWorkflowHostSignalChannel({
        repoStore: args.bindings.substrate,
        runtimeStore: args.runtimeRepoStore,
        principal: args.bindings.principal,
        repoId: args.bindings.workflowRunRepoId,
        ref: args.bindings.workflowRunRef,
        runId: loopInput.childRunId,
        readState: () => emptyState(loopInput.childRunId),
        newId: () => args.newId("sig"),
        clock: args.clock,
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
        signalChannel: childSignalChannel,
        cleanup: createSpawnedRunCleanup({
          signalChannel: childSignalChannel,
          cleanupRunStorage: args.bindings.cleanupRunStorage,
          childRunId: loopInput.childRunId,
        }),
      });
    },
  });
  env.spawnLoopIteration = (spawnInput) =>
    loopIterationHost(spawnInput, args.onEvent);

  // Action handlers run against a per-run effect ledger. The ledger is
  // IN-MEMORY, and that is correct -- not a shortcut: the runtime never calls
  // a crashed action's handler again, so no resume needs a record written
  // before the crash. The `ActionPrimitive` doc comment states that rule, the
  // store premise it rests on, and its exceptions; a durable ledger would not
  // close any of them. Within a single invocation the ledger still dedups a
  // handler that performs the same effect twice.
  const effects = createInMemoryEffectLedger();
  env.effects = effects;
  env.invokeAction = createDefaultActionInvoker(
    args.authorize,
    effects,
    args.actionResolver,
    args.bindings.actionCredentials(args.credentialWiring),
    args.mailSigner,
  );
  return { env, signalChannel };
}

/**
 * Tell the supervisor whether the input a `trigger.fire` or `signal.deliver`
 * carried is committed, when the frame asked. Best-effort like the other
 * upstream sends: a reply is lost only with the control channel, and until the
 * child is replaced every standby attempt of this deployment waits for it,
 * which `wake` abandons.
 */
async function answerInputTaken(
  upstreamSender: ControlChannelSender,
  requestId: string | undefined,
  runId: string,
  committed: boolean,
): Promise<void> {
  if (requestId === undefined) return;
  await upstreamSender
    .send({ type: "input.taken", data: { requestId, committed } })
    .catch((cause: unknown) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.warn`input.taken reply failed runId=${runId}: ${message}`;
    });
}

/**
 * Forward a control-plane suspension to the supervisor over the upstream
 * control channel. Fired from `env.onPark` each time a workflow agent step
 * parks on a reserved `signalName(correlationId)` channel. The supervisor's
 * `park.notify` arm stamps the deployment identity it owns and sends a
 * `signal.correlation.register` frame to the hub.
 *
 * Best-effort like `emitTerminalEvent`'s send: a transport failure is logged,
 * not rethrown. A lost frame means the correlation is not registered and the
 * parked run cannot be resumed until it is re-registered; the failure surfaces
 * structurally as a run that never resumes rather than a silent lifecycle
 * corruption. The register at the hub is idempotent, so a re-park resume's
 * re-emit is safe.
 */
export function emitParkNotify(
  upstreamSender: ControlChannelSender,
  park: WorkflowPark,
): Promise<void> {
  return upstreamSender
    .send({
      type: "park.notify",
      data: {
        runId: park.runId,
        correlationId: park.correlationId,
        parkKind: park.parkKind,
        ...(park.approvalSnapshot !== undefined
          ? { snapshot: park.approvalSnapshot }
          : {}),
      },
    })
    .catch((cause) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`park.notify upstream send failed for runId=${park.runId} correlationId=${park.correlationId}: ${message}`;
    });
}

/**
 * Mirror a run's terminal status back to the supervisor over the
 * upstream control channel. Fired once per run from the resume and
 * trigger.fire paths' `complete` continuation. The supervisor's
 * per-cohort terminal broadcaster fans the event out to the dispatch
 * loop and any armed drainTimeout accumulator subscribed for the
 * runId.
 *
 * The frame mirrors the run's committed terminal event: every field --
 * `kind`, `seq`, `at`, and (for `RunFailed`) `error.message` -- is
 * sourced from that event, which is why the frame's `seq` matches the
 * on-disk audit-log entry. `terminalStatus` is only the cross-check: the
 * found event's `kind` must agree with it. A missing terminal event, or
 * one whose kind disagrees, is a runtime producer bug (the runtime
 * commits the terminal event last), and emitting a frame anyway would
 * desync the supervisor from the durable log that `discoverInFlightRuns`
 * reads on resume -- the supervisor would settle a run the on-disk log
 * still shows in-flight. So this throws instead: no frame keeps the
 * supervisor and the durable log agreeing that the run is unsettled, and
 * the next recycle/restart resumes it. The throw propagates to the
 * caller's `complete` continuation, which logs it.
 *
 * Errors flowing out of `upstreamSender.send` are a different case --
 * a transport send failure, logged but not rethrown. The supervisor's
 * dispatch loop is the authoritative settler through its cohort abort
 * signal, so a lost frame surfaces structurally as a wedged dispatch
 * rather than a silent lifecycle failure. The invariant throws above run
 * before the send so that catch never swallows them.
 */
export function emitTerminalEvent(
  upstreamSender: ControlChannelSender,
  result: RunResult,
): Promise<void> {
  // Recover the terminal event from the committed event log. The runtime
  // body commits the terminal event last; walking from the end finds it in
  // one step without rebuilding the state machine.
  let terminalEvent: TerminalRunEvent | null = null;
  for (let i = result.events.length - 1; i >= 0; i -= 1) {
    const candidate = result.events[i];
    if (candidate === undefined) continue;
    if (isTerminalRunEvent(candidate)) {
      terminalEvent = candidate;
      break;
    }
  }
  if (terminalEvent === null) {
    throw new Error(
      `emitTerminalEvent: run ${result.runId} terminated as ${result.terminalStatus} but its committed event log carries no terminal event (the runtime commits it last; this is a producer bug)`,
    );
  }
  if (TERMINAL_RUN_EVENT_PHASE[terminalEvent.kind] !== result.terminalStatus) {
    throw new Error(
      `emitTerminalEvent: run ${result.runId} terminated as ${result.terminalStatus} but its committed terminal event is ${terminalEvent.kind}`,
    );
  }
  // The RunFailed-missing-error.message case the supervisor's
  // `synthesizeTerminalEvent` guards is unreachable here: `result.events`
  // is typed `WorkflowEvent[]`, and `RunFailed.error.message` is a
  // non-optional `string`, so a RunFailed reached here always carries one.
  // The supervisor needs that guard because it parses untrusted JSON.
  let payload: Extract<ControlPayload, { type: "terminal.event" }>["data"];
  if (terminalEvent.kind === "RunCompleted") {
    payload = {
      runId: result.runId,
      seq: terminalEvent.seq,
      kind: "RunCompleted",
      at: terminalEvent.at,
    };
  } else if (terminalEvent.kind === "RunCancelled") {
    payload = {
      runId: result.runId,
      seq: terminalEvent.seq,
      kind: "RunCancelled",
      at: terminalEvent.at,
    };
  } else {
    payload = {
      runId: result.runId,
      seq: terminalEvent.seq,
      kind: "RunFailed",
      at: terminalEvent.at,
      error: { message: terminalEvent.error.message },
    };
  }
  return upstreamSender
    .send({
      type: "terminal.event",
      data: payload,
    })
    .catch((cause) => {
      const message = cause instanceof Error ? cause.message : String(cause);
      logger.error`terminal.event upstream send failed for runId=${result.runId}: ${message}`;
    });
}

/**
 * Refuse a top-level run other than the deployment's one top-level run.
 * Every step's durable state is filed under that run at the key of the
 * step's place, so a second top-level run would share the state of every
 * step it runs. `origin` names where the run id came from, for the error.
 */
function assertDeploymentTopLevelRun(
  runId: string,
  topLevelRunId: string,
  origin: string,
): void {
  if (runId === topLevelRunId) return;
  throw new Error(
    `workflow-child: ${origin} top-level run ${runId}, but the deployment's top-level run is ${topLevelRunId}; step state is filed under the one top-level run, so the child cannot run another`,
  );
}

function defaultClock(): Date {
  return new Date();
}

let idCounter = 0;
function defaultNewId(prefix: string): string {
  idCounter += 1;
  return `${prefix}-${String(idCounter)}-${Math.random().toString(36).slice(2, 8)}`;
}

/** Re-export the hash helper so callers can verify the snapshot's pin. */
export { hashGrants };
