// SidecarOrchestrator: constructs and wires every package-side piece
// of the sidecar runtime — stores, SessionManager, HubLink — and
// returns a single start/close handle the host driver uses.
//
// The host supplies policy (the data directory, the low-level crypto
// primitives, the hub credentials, the deploy-router factory); the
// orchestrator does the composition. The multi-step deploy path
// forwards a spawned child's verified InferenceEvents to the hub
// through a sink the orchestrator owns: it points at a no-op closure
// until HubLink is constructed, then is rewired to hubLink.sendEvent,
// so the cross-reference is contained inside this module rather than
// leaking up to the host entry point.

import { getLogger } from "@intx/log";
import type { StorageRuntime } from "@intx/storage-isogit";
import type { HubTransport } from "@intx/mail-memory";
import type { SignalKind } from "@intx/types";
import type {
  DeploymentStoppedFrame,
  DeploymentWokenFrame,
  HostedIncarnation,
  SidecarCapacity,
  WorkflowRunRefTips,
} from "@intx/types/sidecar";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { CryptoProvider, KeyPair } from "@intx/types/key-pair";
import type { InferenceEvent } from "@intx/types/inference-events";

import { createAgentKeyStore, type AgentKeyStore } from "./agent-key-store";
import { createAgentRepoStore, type AgentRepoStore } from "./agent-repo-store";
import { createSessionManager, type SessionManager } from "./session-manager";
import {
  createHubLink,
  type DeployRouter,
  type HubLink,
  type MailInboundRouter,
  type SignalInboundRouter,
  type DrainInboundRouter,
  type GrantsInboundRouter,
  type CredentialsInboundRouter,
  type WorkflowRunPackApplier,
  type WorkflowProbeExecutor,
  type ReconnectScheduler,
} from "./ws/hub-link";
import type { ResolvedInboundMailPolicy } from "./ws/inbound-signature";

const log = getLogger(["interchange", "hub-agent", "orchestrator"]);

export type SidecarCryptoOps = {
  generateKeyPair(): Promise<KeyPair>;
  /** The public key a 32-byte private key seed signs for. */
  derivePublicKey(privateKey: Uint8Array): Promise<Uint8Array>;
};

/**
 * Factory the orchestrator invokes once `sessions` and `keyStore`
 * are constructed. The host returns the `DeployRouter` the link
 * routes every inbound `agent.deploy` through; production wires
 * this against the sidecar's workflow-run deploy router. The host is
 * responsible for closing over any other state the router needs
 * (transport, substrate handle, signing keys) at the call site.
 */
export type CreateDeployRouter = (deps: {
  sessions: SessionManager;
  keyStore: AgentKeyStore;
  /**
   * Per-event sink the multi-step branch routes a spawned child's
   * verified `InferenceEvent`s through, keyed by the deployment's agent
   * address, the generation of the incarnation that produced them, and the
   * deploy's session id. Wired to the hub-link `agent.event` sink, so a step
   * agent's events reach the hub timeline keyed to the right session.
   * The `sessionId` is optional because a deploy frame need not carry
   * one (a headless deployment); the sink drops a sessionless event
   * rather than guessing a session.
   */
  publishWorkflowInferenceEvent: (
    agentAddress: string,
    generation: number,
    event: InferenceEvent,
    sessionId: string | undefined,
  ) => void;
  /**
   * Control-plane suspension sink the multi-step branch routes a
   * supervisor's `park.notify` registration through. Wired to the hub-link's
   * `sendSignalCorrelationRegister` so a parked run's correlation is
   * registered at the hub (routing + approval rows). Mirrors
   * `publishWorkflowInferenceEvent`: a no-op until HubLink is constructed,
   * then swapped to the link's sink.
   */
  publishWorkflowSuspension: (registration: {
    correlationId: string;
    runId: string;
    anchorRunId: string;
    agentAddress: string;
    generation: number;
    kind: SignalKind;
    approvalSnapshot?: ApprovalSnapshot;
  }) => void;
  /**
   * Sink for a run that is about to stop waiting on approvals it registered.
   * Wired to the hub-link's `releaseSignalCorrelationRegisters`, like
   * `publishWorkflowSuspension`.
   */
  publishWorkflowSuspensionRelease: HubLink["releaseSignalCorrelationRegisters"];
  /**
   * Sink for a deployment that stopped though the Hub did not stop it. Wired
   * to the hub-link's `sendDeploymentStopped`, like
   * `publishWorkflowSuspension`.
   */
  publishDeploymentStopped: (
    report: Omit<DeploymentStoppedFrame, "type">,
  ) => void;
  /**
   * Sink for reports that an input woke a deployment in standby. Wired to the
   * hub-link's `sendDeploymentWoken`, like `publishDeploymentStopped`.
   */
  publishDeploymentWoken: (report: Omit<DeploymentWokenFrame, "type">) => void;
}) => DeployRouter;

export type SidecarOrchestratorConfig = {
  hubURL: string;
  sidecarId: string;
  token: string;
  /**
   * Filesystem the sidecar keeps agent keys and directories in. Node hosts
   * pass `createNodeStorageRuntime()` from `@intx/storage-isogit/node`.
   */
  runtime: StorageRuntime;
  /**
   * Made durable by the host before the orchestrator starts, as
   * `makeDurableRoot` does: the agent keys registered with the Hub sync only
   * what they create under it.
   */
  dataDir: string;
  transport: HubTransport;
  cryptoOps: SidecarCryptoOps;
  /**
   * Resolves a sender address to the crypto that verifies its inbound mail.
   * The host builds this over the sidecar's sender-key cache and the
   * orchestrator forwards it unchanged to `createHubLink`, where the inbound
   * signature verify uses it.
   */
  resolveSenderCrypto: (address: string) => CryptoProvider | undefined;
  /**
   * Resolves a recipient deployment address to its total inbound-mail
   * admission policy. The host builds this over the sidecar's per-address
   * policy registry and the orchestrator forwards it unchanged to
   * `createHubLink`, where the `mail.inbound` seam enforces it.
   */
  lookupInboundMailPolicy: (address: string) => ResolvedInboundMailPolicy;
  /**
   * Persists the hub-vouched public key for a sender address. The host builds
   * it over the same sender-key cache as `resolveSenderCrypto` and the
   * orchestrator forwards it unchanged to `createHubLink`, where inbound
   * `sender.key.refresh` and `run.grants` frames drive it.
   */
  cacheSenderKey: (address: string, publicKey: string) => Promise<void>;
  /**
   * Durably removes a sender's cached key. The host builds it over the same
   * sender-key cache as `cacheSenderKey` and the orchestrator forwards it
   * unchanged to `createHubLink`, where an inbound `sender.key.evict` frame
   * drives it.
   */
  evictSenderKey: (address: string) => Promise<void>;
  /**
   * Host-injected `DeployRouter` factory. The orchestrator calls it
   * once after `sessions` and `keyStore` are constructed; the
   * returned router routes every `agent.deploy` frame on the link.
   */
  createDeployRouter: CreateDeployRouter;
  /**
   * Optional mail dispatcher the link consults on every
   * inbound `mail.inbound` frame. Production wires this against the
   * sidecar's multi-step deployment mail handler registry so a
   * deployment-address inbound flows into the supervisor's mail-bus
   * subscription. The orchestrator
   * forwards the binding unchanged to `createHubLink`.
   */
  mailInboundRouter?: MailInboundRouter;
  /**
   * Optional pre-fallback signal dispatcher the link consults on every
   * inbound `signal.deliver` frame. Production wires this against the
   * sidecar's multi-step deployment signal handler registry so a
   * deployment-address signal flows into the supervisor's
   * `deliverSignal`. The orchestrator forwards the binding unchanged
   * to `createHubLink`.
   */
  signalInboundRouter?: SignalInboundRouter;
  /**
   * Optional pre-fallback drain dispatcher the link consults on every
   * inbound `drain.deliver` frame. Production wires this against the
   * sidecar's multi-step deployment drain handler registry so a
   * deployment-address drain flows into the supervisor's `drain`. The
   * orchestrator forwards the binding unchanged to `createHubLink`.
   */
  drainInboundRouter?: DrainInboundRouter;
  /**
   * Optional inbound grants dispatcher the link consults on every inbound
   * `run.grants` frame. Production wires this against the sidecar's
   * multi-step deployment grants handler registry so a deployment-address
   * grants frame flows into the deployment's wiring, which writes the
   * run's grants to its `workflow-run` repo. The orchestrator forwards
   * the binding unchanged to `createHubLink`.
   */
  grantsInboundRouter?: GrantsInboundRouter;
  /** Apply Hub-authoritative workflow-run refs before a first deploy. */
  applyWorkflowRunPack: WorkflowRunPackApplier;
  /**
   * Optional inbound credential-delivery dispatcher the link consults on every
   * inbound `credentials.update` frame. Production wires this against the
   * sidecar's per-deployment credential handler registry so a delivery flows
   * into the supervisor's `deliverCredentials`. The orchestrator forwards the
   * binding unchanged to `createHubLink`.
   */
  credentialsInboundRouter?: CredentialsInboundRouter;
  /**
   * Optional workflow-probe executor. The orchestrator forwards it
   * unchanged to `createHubLink`, where it answers every inbound
   * `workflow.probe.request`. Production wires the sidecar host's
   * airlocked executor here; omitted, the link falls back to its rejecting
   * placeholder so a probe is answered with an error rather than dropped.
   */
  workflowProbeExecutor?: WorkflowProbeExecutor;
  /**
   * Returns every deployment incarnation this sidecar holds. Forwarded to the
   * hub link, which reports them in every `hello` and delivers a Hub frame
   * only to one it holds live. Production wires this to the deploy router's
   * `incarnations`; omitted, the link holds none.
   */
  getIncarnations?: () => HostedIncarnation[];
  capacity: SidecarCapacity;
  /**
   * Returns the rotatable (non-run) sender addresses this sidecar holds cached
   * keys for. Forwarded to the hub link, which reports them on every
   * (re)connect so the hub re-resolves and re-pushes each key. Production wires
   * this to the sender-key cache's rotatable view; omitted, the link reports
   * none.
   */
  getCachedSenderAddresses?: () => string[];
  /**
   * Invoked on `welcome` with the addresses of the held incarnations the Hub
   * routes, and the tips of the history the Hub holds for each held
   * incarnation it keeps. Forwarded to the hub link so the workflow-run pack
   * pusher ships each branch from where the Hub's history stands, including a
   * push a disconnect cancelled, and parked correlations are registered
   * again. Production wires this to the boot-edge pack-pushing store's
   * "address routable" notifier; omitted, the link fires nothing.
   */
  onWorkflowAddressesRoutable?: (
    addresses: string[],
    refTips: ReadonlyMap<string, WorkflowRunRefTips>,
  ) => void;
  /**
   * Invoked when a connection opens and when it closes, with the address of
   * every incarnation the link holds, so the workflow-run pack pusher blocks
   * their pushes until the next `welcome` routes them. Paired with
   * `onWorkflowAddressesRoutable`. Production wires this to the boot-edge
   * pack-pushing store's block notifier; omitted, the link fires nothing.
   */
  onWorkflowAddressesUnroutable?: (addresses: string[]) => void;
  pingIntervalMs?: number;
  reconnectDelayMs?: number;
  scheduleReconnect?: ReconnectScheduler;
};

export type SidecarOrchestrator = {
  /** Open the hub connection and put the runtime into service. */
  start(): void;
  /** Tear the runtime down: close the hub connection. */
  close(): void;
  /** The store handles, for callers that need to inspect them. */
  readonly repoStore: AgentRepoStore;
  readonly keyStore: AgentKeyStore;
  readonly sessions: SessionManager;
  readonly hubLink: HubLink;
};

export function createSidecarOrchestrator(
  config: SidecarOrchestratorConfig,
): SidecarOrchestrator {
  const {
    hubURL,
    sidecarId,
    token,
    dataDir,
    transport,
    cryptoOps,
    resolveSenderCrypto,
    lookupInboundMailPolicy,
    cacheSenderKey,
    evictSenderKey,
    createDeployRouter,
    mailInboundRouter,
    signalInboundRouter,
    drainInboundRouter,
    grantsInboundRouter,
    credentialsInboundRouter,
    applyWorkflowRunPack,
    workflowProbeExecutor,
    getIncarnations,
    capacity,
    getCachedSenderAddresses,
    onWorkflowAddressesRoutable,
    onWorkflowAddressesUnroutable,
    pingIntervalMs,
    reconnectDelayMs,
    scheduleReconnect,
  } = config;

  const repoStore = createAgentRepoStore({ runtime: config.runtime, dataDir });
  const keyStore = createAgentKeyStore({
    runtime: config.runtime,
    dataDir,
    generateKeyPair: cryptoOps.generateKeyPair,
    derivePublicKey: cryptoOps.derivePublicKey,
  });

  // Sink the multi-step deploy path routes a spawned child's verified
  // InferenceEvents through. It points at a no-op until HubLink is
  // constructed below, at which point it is swapped to the link's
  // sendEvent method.
  let dispatchEvent: (
    agentAddress: string,
    generation: number,
    sessionId: string,
    event: InferenceEvent,
  ) => void = () => {
    /* replaced after HubLink construction */
  };

  // Sink the multi-step deploy path routes a supervisor's `park.notify`
  // suspension registration through. Points at a no-op until HubLink is
  // constructed below, at which point it is swapped to the link's
  // sendSignalCorrelationRegister method.
  let dispatchSuspension: (registration: {
    correlationId: string;
    runId: string;
    anchorRunId: string;
    agentAddress: string;
    generation: number;
    kind: SignalKind;
    approvalSnapshot?: ApprovalSnapshot;
  }) => void = () => {
    /* replaced after HubLink construction */
  };

  let dispatchSuspensionRelease: HubLink["releaseSignalCorrelationRegisters"] =
    () => {
      /* replaced after HubLink construction */
    };

  let dispatchDeploymentStopped: (
    report: Omit<DeploymentStoppedFrame, "type">,
  ) => void = () => {
    /* replaced after HubLink construction */
  };

  let dispatchDeploymentWoken: (
    report: Omit<DeploymentWokenFrame, "type">,
  ) => void = () => {
    /* replaced after HubLink construction */
  };

  const sessions = createSessionManager({ repoStore });

  const deployRouter = createDeployRouter({
    sessions,
    keyStore,
    // Route a spawned child's verified InferenceEvents up the same
    // hub-link `agent.event` sink the in-process path uses, so step
    // agent events reach the hub timeline keyed to the deploy's
    // session. `dispatchEvent` is a no-op until HubLink is constructed
    // below; the closure reads it lazily so the post-construction swap
    // is observed. A sessionless event is dropped rather than guessed
    // onto an arbitrary session -- the hub timeline is session-keyed and
    // a forged session id would mis-route the event.
    publishWorkflowInferenceEvent: (
      agentAddress,
      generation,
      event,
      sessionId,
    ) => {
      if (sessionId === undefined) {
        log.warn(
          "Dropping workflow inference event for {agentAddress}: deploy carried no sessionId",
          { agentAddress },
        );
        return;
      }
      dispatchEvent(agentAddress, generation, sessionId, event);
    },
    // Route a supervisor's suspension registration up the hub-link so the
    // hub co-writes the parked run's routing + approval rows.
    // `dispatchSuspension` is a no-op until HubLink is constructed below; the
    // closure reads it lazily so the post-construction swap is observed.
    publishWorkflowSuspension: (registration) => {
      dispatchSuspension(registration);
    },
    publishWorkflowSuspensionRelease: (release) => {
      dispatchSuspensionRelease(release);
    },
    publishDeploymentStopped: (report) => {
      dispatchDeploymentStopped(report);
    },
    publishDeploymentWoken: (report) => {
      dispatchDeploymentWoken(report);
    },
  });

  const hubLink = createHubLink({
    hubURL,
    sidecarId,
    token,
    transport,
    sessions,
    resolveSenderCrypto,
    lookupInboundMailPolicy,
    cacheSenderKey,
    evictSenderKey,
    deployRouter,
    applyWorkflowRunPack,
    ...(mailInboundRouter !== undefined ? { mailInboundRouter } : {}),
    ...(signalInboundRouter !== undefined ? { signalInboundRouter } : {}),
    ...(drainInboundRouter !== undefined ? { drainInboundRouter } : {}),
    ...(grantsInboundRouter !== undefined ? { grantsInboundRouter } : {}),
    ...(credentialsInboundRouter !== undefined
      ? { credentialsInboundRouter }
      : {}),
    ...(workflowProbeExecutor !== undefined ? { workflowProbeExecutor } : {}),
    ...(getIncarnations !== undefined ? { getIncarnations } : {}),
    capacity,
    ...(getCachedSenderAddresses !== undefined
      ? { getCachedSenderAddresses }
      : {}),
    ...(onWorkflowAddressesRoutable !== undefined
      ? { onWorkflowAddressesRoutable }
      : {}),
    ...(onWorkflowAddressesUnroutable !== undefined
      ? { onWorkflowAddressesUnroutable }
      : {}),
    ...(pingIntervalMs !== undefined ? { pingIntervalMs } : {}),
    ...(reconnectDelayMs !== undefined ? { reconnectDelayMs } : {}),
    ...(scheduleReconnect !== undefined ? { scheduleReconnect } : {}),
  });

  dispatchEvent = hubLink.sendEvent;
  dispatchSuspension = hubLink.sendSignalCorrelationRegister;
  dispatchSuspensionRelease = hubLink.releaseSignalCorrelationRegisters;
  dispatchDeploymentStopped = hubLink.sendDeploymentStopped;
  dispatchDeploymentWoken = hubLink.sendDeploymentWoken;

  function start(): void {
    hubLink.connect();
    log.info("Sidecar {sidecarId} connecting to {hubURL}", {
      sidecarId,
      hubURL,
    });
  }

  function close(): void {
    hubLink.close();
  }

  return { start, close, repoStore, keyStore, sessions, hubLink };
}
