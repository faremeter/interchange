// SidecarOrchestrator: constructs and wires every package-side piece
// of the sidecar runtime — stores, SessionManager, HubLink — and
// returns a single start/close handle the host driver uses.
//
// The host supplies policy (the data directory, the low-level crypto
// primitives, the hub credentials, the sender-key cache, the workflow
// runtime factory); the orchestrator does the composition. The
// multi-step deploy path forwards a spawned child's verified
// InferenceEvents to the hub through a sink the orchestrator owns: it
// points at a no-op closure until HubLink is constructed, then is
// rewired to hubLink.sendEvent, so the cross-reference is contained
// inside this module rather than leaking up to the host entry point.

import { getLogger } from "@intx/log";
import type { StorageRuntime } from "@intx/storage-isogit";
import type { HubTransport } from "@intx/mail-memory";
import type { SignalKind } from "@intx/types";
import type {
  DeploymentStoppedFrame,
  DeploymentWokenFrame,
  SidecarCapacity,
} from "@intx/types/sidecar";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { KeyPair } from "@intx/types/key-pair";
import type { InferenceEvent } from "@intx/types/inference-events";

import { createAgentKeyStore, type AgentKeyStore } from "./agent-key-store";
import { createAgentRepoStore, type AgentRepoStore } from "./agent-repo-store";
import { createSessionManager, type SessionManager } from "./session-manager";
import {
  createHubLink,
  type DeployRouter,
  type HubLink,
  type HubLinkConfig,
  type MailInboundRouter,
  type SignalInboundRouter,
  type DrainInboundRouter,
  type GrantsInboundRouter,
  type CredentialsInboundRouter,
  type WorkflowRunPackApplier,
  type WorkflowProbeExecutor,
  type ReconnectScheduler,
} from "./ws/hub-link";
import { hexDecode } from "@intx/types/hex";
import { createSenderCryptoResolver } from "./sender-crypto";
import type { SenderKeyCache } from "./sender-key-cache";
import {
  createInboundMailPolicyLookup,
  createInboundMailPolicyRegistry,
  type InboundMailPolicyRegistry,
} from "./ws/inbound-mail-policy-registry";

const log = getLogger(["interchange", "hub-agent", "orchestrator"]);

export type SidecarCryptoOps = {
  generateKeyPair(): Promise<KeyPair>;
  /** The public key a 32-byte private key seed signs for. */
  derivePublicKey(privateKey: Uint8Array): Promise<Uint8Array>;
};

/**
 * Factory the orchestrator invokes once `sessions` and `keyStore`
 * are constructed. The host returns the workflow side of the link: the
 * `DeployRouter` the link routes every inbound `agent.deploy` through,
 * the inbound routers and pack applier for deployment frames, and the
 * restore pass `start` runs before it connects. The host closes over any
 * other state the runtime needs (transport, substrate handle, signing
 * keys) at the call site.
 */
export type CreateWorkflowRuntime = (deps: {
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
  /**
   * Sink for workflow-run packs. Wired to the hub-link's
   * `pushWorkflowRunPack`; it rejects if called before the link exists.
   */
  pushWorkflowRunPack: HubLink["pushWorkflowRunPack"];
  /**
   * Registry the runtime records each deployment's resolved inbound-mail
   * policy in. The hub link's `mail.inbound` seam reads it back.
   */
  inboundMailPolicyRegistry: InboundMailPolicyRegistry;
}) => HostedWorkflowRuntime;

/** The workflow side of the hub link, as a host's runtime provides it. */
export type HostedWorkflowRuntime = {
  deployRouter: DeployRouter;
  applyWorkflowRunPack: WorkflowRunPackApplier;
  mailInboundRouter: MailInboundRouter;
  signalInboundRouter: SignalInboundRouter;
  drainInboundRouter: DrainInboundRouter;
  grantsInboundRouter: GrantsInboundRouter;
  credentialsInboundRouter: CredentialsInboundRouter;
  getIncarnations: NonNullable<HubLinkConfig["getIncarnations"]>;
  onWorkflowAddressesRoutable: NonNullable<
    HubLinkConfig["onWorkflowAddressesRoutable"]
  >;
  onWorkflowAddressesUnroutable: NonNullable<
    HubLinkConfig["onWorkflowAddressesUnroutable"]
  >;
  /**
   * Restore the deployments a prior process persisted. `start` awaits it
   * before it connects, so each restored deployment is registered before
   * the Hub can route to it.
   */
  restore(): Promise<void>;
};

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
   * The sender-key cache the hub link verifies inbound mail against and
   * stores hub-vouched sender keys in. It loads its keyring when the host
   * creates it, so the host builds it before the orchestrator.
   */
  senderKeyCache: SenderKeyCache;
  /**
   * Host-injected workflow runtime factory. The orchestrator calls it once
   * after `sessions` and `keyStore` are constructed.
   */
  createWorkflowRuntime: CreateWorkflowRuntime;
  /**
   * Optional workflow-probe executor. The orchestrator forwards it
   * unchanged to `createHubLink`, where it answers every inbound
   * `workflow.probe.request`. Production wires the sidecar host's
   * airlocked executor here; omitted, the link falls back to its rejecting
   * placeholder so a probe is answered with an error rather than dropped.
   */
  workflowProbeExecutor?: WorkflowProbeExecutor;
  capacity: SidecarCapacity;
  /** The digest of the adapter manifest this sidecar loaded. */
  adapterManifestDigest?: string;
  pingIntervalMs?: number;
  reconnectDelayMs?: number;
  scheduleReconnect?: ReconnectScheduler;
};

export type SidecarOrchestrator = {
  /**
   * Restore the workflow runtime's deployments, then open the hub
   * connection and put the runtime into service. A `close` while the
   * restore runs leaves the connection closed.
   */
  start(): Promise<void>;
  /** Tear the runtime down: close the hub connection. */
  close(): void;
  /** The store handles, for callers that need to inspect them. */
  readonly repoStore: AgentRepoStore;
  readonly keyStore: AgentKeyStore;
  readonly sessions: SessionManager;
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
    senderKeyCache,
    createWorkflowRuntime,
    workflowProbeExecutor,
    capacity,
    adapterManifestDigest,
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

  // Unlike the sinks above, a pack push has a caller waiting on its
  // result, so a push before the link exists fails rather than vanishing.
  let dispatchWorkflowRunPack: HubLink["pushWorkflowRunPack"] = () =>
    Promise.reject(
      new Error("workflow-run pack push before the hub link was constructed"),
    );

  const inboundMailPolicyRegistry = createInboundMailPolicyRegistry();

  const sessions = createSessionManager({ repoStore });

  const runtime = createWorkflowRuntime({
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
    pushWorkflowRunPack: (opts) => dispatchWorkflowRunPack(opts),
    inboundMailPolicyRegistry,
  });

  const hubLink = createHubLink({
    hubURL,
    sidecarId,
    token,
    transport,
    sessions,
    resolveSenderCrypto: createSenderCryptoResolver(senderKeyCache),
    lookupInboundMailPolicy: createInboundMailPolicyLookup(
      inboundMailPolicyRegistry,
    ),
    // `put` owns the 32-byte length check and `hexDecode` owns hex
    // validity, so both faults surface to the link's handler.
    cacheSenderKey: (address, publicKey) =>
      senderKeyCache.put(address, hexDecode(publicKey)),
    evictSenderKey: (address) => senderKeyCache.evict(address),
    // The cache owns the "only user senders rotate" filter.
    getCachedSenderAddresses: () => senderKeyCache.rotatableAddresses(),
    deployRouter: runtime.deployRouter,
    applyWorkflowRunPack: runtime.applyWorkflowRunPack,
    mailInboundRouter: runtime.mailInboundRouter,
    signalInboundRouter: runtime.signalInboundRouter,
    drainInboundRouter: runtime.drainInboundRouter,
    grantsInboundRouter: runtime.grantsInboundRouter,
    credentialsInboundRouter: runtime.credentialsInboundRouter,
    getIncarnations: runtime.getIncarnations,
    onWorkflowAddressesRoutable: runtime.onWorkflowAddressesRoutable,
    onWorkflowAddressesUnroutable: runtime.onWorkflowAddressesUnroutable,
    ...(workflowProbeExecutor !== undefined ? { workflowProbeExecutor } : {}),
    capacity,
    ...(adapterManifestDigest !== undefined ? { adapterManifestDigest } : {}),
    ...(pingIntervalMs !== undefined ? { pingIntervalMs } : {}),
    ...(reconnectDelayMs !== undefined ? { reconnectDelayMs } : {}),
    ...(scheduleReconnect !== undefined ? { scheduleReconnect } : {}),
  });

  dispatchEvent = hubLink.sendEvent;
  dispatchSuspension = hubLink.sendSignalCorrelationRegister;
  dispatchSuspensionRelease = hubLink.releaseSignalCorrelationRegisters;
  dispatchDeploymentStopped = hubLink.sendDeploymentStopped;
  dispatchDeploymentWoken = hubLink.sendDeploymentWoken;
  dispatchWorkflowRunPack = hubLink.pushWorkflowRunPack;

  // Restore can take long, since it spawns children; a close during it
  // means the runtime is not to be put into service.
  let closed = false;

  async function start(): Promise<void> {
    await runtime.restore();
    if (closed) return;
    hubLink.connect();
    log.info("Sidecar {sidecarId} connecting to {hubURL}", {
      sidecarId,
      hubURL,
    });
  }

  function close(): void {
    closed = true;
    hubLink.close();
  }

  return { start, close, repoStore, keyStore, sessions };
}
