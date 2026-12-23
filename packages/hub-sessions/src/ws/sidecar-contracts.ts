import type { SidecarInventory, WorkflowRunExecutionTarget } from "@intx/db";
import type { GrantWalkSnapshot } from "@intx/types";
import type { ConnectorThreadState } from "@intx/types/context-store";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type {
  AgentDeployFrame,
  DeploymentRetention,
  RunGrantsFrame,
  WorkflowProjectionDefinition,
  WorkflowSourceAssetMount,
} from "@intx/types/sidecar";
import type { ToolPackageManifest } from "@intx/types/tool-packages";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";
import type {
  SidecarCredentialIdentity,
  SidecarCredentials,
  SidecarIdentityUse,
} from "../sidecar-allocation/contracts";
import type { WsHandle } from "./pending-tracker";
import type { SidecarEventEmitter, SidecarLookups } from "./sidecar-events";

/**
 * Payload of a `workflow.probe.request`. `closure` is the frozen dependency
 * closure the Hub resolved; `entry` is the module whose evaluation produces the
 * `WorkflowDefinition`.
 */
export type SendProbeArgs = {
  source: WorkflowDefinitionSource;
  closure: ToolPackageManifest;
  entry: string;
  /** Hub assets a `kind:"asset"` closure entry reads from, delivered inline. */
  assets?: WorkflowSourceAssetMount[];
};

/**
 * Payload of a `workflow.probe.result`. `grants` is flattened from
 * `grantWalkSnapshot`; `wireHash` is the projection's content hash.
 */
export type WorkflowProbeResult = {
  projection: WorkflowProjectionDefinition;
  grants: string[];
  grantWalkSnapshot: GrantWalkSnapshot;
  wireHash: string;
};

/**
 * A run-address sender's deploy outcome, reported once its key write is
 * durable: `recorded` carries the persisted public key, `failed` the reason.
 */
export type SenderDeploySettledOutcome =
  | { recorded: string }
  | { failed: string };

export type AllocatedSenderDeployAttempt = AllocatedSidecarTarget & {
  readonly leaseId: string;
};

export type SidecarRouter = {
  handleOpen(ws: WsHandle): void;
  handleMessage(ws: WsHandle, data: string): void;
  handleClose(ws: WsHandle): void;

  routeMail(
    agentAddress: string,
    rawMessage: string,
    authenticatedSender: string,
    messageId?: string,
    runGrants?: {
      runId: string;
      stepGrants: RunGrantsFrame["stepGrants"];
      senderIdentities?: RunGrantsFrame["senderIdentities"];
    },
  ): Promise<boolean>;
  /**
   * Settle mail the sender parked while its key was unrecorded: `recorded`
   * redelivers it, `failed` drains it to `mail.outbound.undelivered`.
   * Allocated callbacks name their exact attempt; recovery may settle the
   * previous attempt by generation after claiming its reconciliation lease.
   * Stale or repeated settlements are no-ops.
   */
  noteSenderDeploySettled(
    sender: AllocatedSidecarTarget | AllocatedSenderDeployAttempt,
    outcome: SenderDeploySettledOutcome,
  ): void;
  /**
   * Call before an allocated deploy's emit. Mail the sender sends until
   * `noteSenderDeploySettled` parks. Cancellation leaves the marker for
   * recovery, so a lost publication response cannot discard mail.
   */
  noteSenderDeployStarted(
    address: string,
    attempt: AllocatedSenderDeployAttempt,
  ): void;
  /**
   * Cached from `connector.state.changed` frames. `null` when the agent has no
   * connector thread or the sidecar has not reported yet (e.g. mid-reconnect);
   * callers fall back to their default.
   */
  getConnectorState(agentAddress: string): ConnectorThreadState | null;
  sendAgentUndeploy(agentAddress: string, reason: string): Promise<void>;
  /**
   * Material goes only to an identity that is still current. A push to one
   * that is not, such as a revoked sidecar's, detaches it and rejects.
   */
  sendCredentialsUpdate(
    agentAddress: string,
    delivery: CredentialDelivery,
    revoke?: string[],
  ): Promise<void>;
  /**
   * Push the run's committed grants to a live run without waiting for its next
   * signal or trigger. The rows load on another connection, so call only after
   * the changing transaction commits. Resolves false when the address is not
   * routed, the run has no run principal, the load fails, or the route changes
   * during the load; reconnect resync covers an unrouted deployment.
   */
  sendRunGrants(agentAddress: string): Promise<boolean>;
  /**
   * The workflow child commits the `SignalReceived` event itself, as the
   * single writer of the run repo. Throws when no sidecar is registered for
   * `agentAddress`.
   */
  sendSignalDeliver(opts: {
    agentAddress: string;
    runId: string;
    signalName: string;
    signalId: string;
    payload: unknown;
    correlationId?: string;
  }): Promise<void>;
  /**
   * Drain the deployment: cancel-mode steps abort, wait-mode steps continue,
   * and each run still in flight when the supervisor's own drain timeout
   * expires gets a signed `CancelRequested{origin: "supervisor-drain"}`.
   * `deadlineMs` is only logged by the child. Throws when no sidecar is
   * registered for `agentAddress`.
   */
  sendDrain(opts: { agentAddress: string; deadlineMs: number }): void;

  subscribeAgent(
    agentAddress: string,
    callback: (event: unknown) => void,
  ): () => void;
  dispatchAgentEvent(agentAddress: string, event: unknown): void;

  getConnectedSidecars(): string[];
  /**
   * Closes the sidecar's connection to this Hub now, without waiting for the
   * frames queued on it, and ends its work as a lost connection does.
   */
  disconnectSidecar(sidecarId: string): void;
  getRoutableAddresses(): string[];

  /** Event map and emission semantics live in `sidecar-events.ts`. */
  events: SidecarEventEmitter;
};

/**
 * One probe or allocation generation a sidecar hosts. `sidecarId` is the id
 * the handshake authenticated, not the untrusted one claimed on the hello frame.
 */
export type SidecarAuthIdentity = SidecarCredentialIdentity;

export type AllocatedSidecarTarget = {
  readonly allocationId: string;
  readonly generation: number;
};

export type WorkflowControlCommand = {
  runId: string;
  agentAddress: string;
  action: "cancel" | "stop";
  reason: string;
};

export type SidecarAllocationRouter = {
  /** Opaque identity of the currently attached cleanup connection. */
  getCleanupConnection(target: AllocatedSidecarTarget): object | undefined;
  /**
   * Confirm cleanup of a releasing allocation. `expectedConnection` prevents
   * sending on a different socket after async validation. `onSent` lets the
   * owner's timeout tell preparation failures from attempted undeploys.
   */
  undeployAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    signal: AbortSignal,
    expectedConnection: object,
    onSent: () => void,
  ): Promise<void>;
  sendWorkflowControl(
    target: AllocatedSidecarTarget,
    command: WorkflowControlCommand,
    timeoutMs: number,
  ): Promise<void>;
  /**
   * Resolves with the child's earliest pending timer once the sidecar stopped
   * it and the Hub holds the history it reported. Rejects with the sidecar's
   * reason if the request was abandoned, and with
   * `WorkflowControlHistoryPendingError` while that history is still arriving;
   * a repeat answers again. The sidecar answers only once every run waits (or
   * the connection closes); `timeoutMs` bounds only the Hub's handling of that
   * answer. `onAnswered` runs in order with the connection's other frames.
   * In `pause` mode, only a wake, a standby request that ends the pause, or a
   * cancellation runs the child again.
   */
  putAllocationInStandby(
    target: AllocatedSidecarTarget,
    mode: "standby" | "pause",
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<{ readonly wakeAt?: string }>;
  /**
   * Standby only if every run has been quiet for `minQuietMs` with no timer due
   * within it, or the child is already in standby; otherwise rejects with
   * `WorkflowControlNotIdleError`. Unlike `putAllocationInStandby`, `timeoutMs`
   * bounds the whole attempt; a timed-out attempt runs on at the sidecar, and a
   * repeat call shares it or the standby it reached.
   */
  putAllocationInStandbyIfIdle(
    target: AllocatedSidecarTarget,
    minQuietMs: number,
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<{ readonly wakeAt?: string }>;
  /**
   * Dry run of `putAllocationInStandbyIfIdle`: stops nothing, rejects with
   * `WorkflowControlNotIdleError` as it would.
   */
  checkAllocationIdle(
    target: AllocatedSidecarTarget,
    minQuietMs: number,
    timeoutMs: number,
  ): Promise<void>;
  /**
   * Abandon a standby request in progress, or resume a child in standby.
   * `onAnswered` runs as for `putAllocationInStandby`.
   */
  wakeAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<void>;
  /** Allocations with a live, routed connection on this Hub, not stopped. */
  getIdleStandbyCandidates(): readonly (AllocatedSidecarTarget & {
    readonly sidecarId: string;
    readonly runId: string;
  })[];
  /** Concurrent callers share the existing request and its deadline. */
  retainAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
  ): Promise<DeploymentRetention>;
  /**
   * Stop the copy of a deployment that ended, as a terminal control, so it
   * reports its tips and the Hub can close the deployment's history before it
   * releases the copy. Settles once the Hub confirmed the stop.
   */
  stopTerminalAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
  ): Promise<void>;
  getAllocationRetention(
    target: AllocatedSidecarTarget,
  ): DeploymentRetention | undefined;
  /** Copies awaiting retention or history finality; the lifecycle checks run status. */
  getRetentionCandidates(): readonly (AllocatedSidecarTarget & {
    readonly sidecarId: string;
  })[];
  /** Undefined until the current connection's complete inventory is known. */
  getSidecarInventory(sidecarId: string): SidecarInventory | undefined;
  /** Wait outside placement transactions; the caller's signal bounds the wait. */
  waitForSidecarInventory(
    sidecarId: string,
    signal: AbortSignal,
  ): Promise<void>;
  /**
   * Advance the trust boundary after persisting a generation. `cleanup` keeps
   * its control binding while the reconciler owns the acknowledged teardown.
   */
  fenceAllocation(
    allocationId: string,
    generation: number,
    options?: { cleanup?: { sidecarId: string } },
  ): void;
  /**
   * Remove an exact generation's fence after its durable owner becomes
   * terminal. Durable identity validation rejects later stale reconnects.
   */
  retireAllocation(target: AllocatedSidecarTarget): void;
  /**
   * Throws `SidecarIdentityValidationError` when readiness cannot be
   * determined; only confirmed absence surfaces as a connection timeout.
   * `onValidation` observes lookups that may outlive this wait. Cancellation
   * removes the waiter and discards pending validation results.
   */
  waitForAllocatedSidecar(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    onValidation?: (validation: Promise<boolean>) => void,
    signal?: AbortSignal,
  ): Promise<void>;
  /**
   * Non-waiting `waitForAllocatedSidecar`. Throws
   * `SidecarIdentityValidationError` when validation fails; `false` means the
   * worker is confirmed absent or stale.
   */
  isAllocatedSidecarReady(target: AllocatedSidecarTarget): Promise<boolean>;
  /**
   * Does not validate. An adopted probe binding does not count until a sync or
   * registration attaches the allocation over it.
   */
  holdsAllocatedBinding(target: AllocatedSidecarTarget): boolean;
  /**
   * Throws, rather than returning false, when the generation has no current
   * connection or validation fails: a cut-off sidecar may still hold the
   * deployment.
   */
  isAllocatedWorkflowActive(target: AllocatedSidecarTarget): Promise<boolean>;
  /**
   * Why the sidecar reported its deployment stopped when the Hub did not stop
   * it. Outlives the connection that carried the report.
   */
  reportedDeploymentFailure(target: AllocatedSidecarTarget): string | undefined;
  /**
   * For a `reportedDeploymentFailure` stop: `unreceived` names the first ref
   * whose reported tip the Hub lacks (null once it holds all), `reportedAt` is
   * when the stop was first reported.
   */
  stoppedDeploymentHistory(
    target: AllocatedSidecarTarget,
  ): Promise<{ unreceived: string | null; reportedAt: Date } | undefined>;
  /** Probe a workflow on the exact provisioned allocation generation. */
  sendProbeToAllocation(
    target: AllocatedSidecarTarget,
    args: SendProbeArgs,
  ): Promise<WorkflowProbeResult>;
  /**
   * Call before changing the durable owner. Tells the sidecar to undeploy; the
   * socket stays open while it hosts other bindings.
   */
  detachAllocation(target: AllocatedSidecarTarget): void;
  /**
   * Re-read a connected sidecar's bindings after a placement change; a
   * registering or disconnected one picks them up at registration. Can settle
   * before a binding attaches, so wait for its readiness instead. Cancellation
   * stops queued work or a pending read from attaching.
   */
  syncSidecar(sidecarId: string, signal?: AbortSignal): Promise<void>;
  sendAgentDeployToAllocation(
    target: AllocatedSidecarTarget,
    agentAddress: string,
    config: AgentDeployFrame["config"],
    workflow: AgentDeployFrame["workflow"],
    signal?: AbortSignal,
    beforeSend?: () => Promise<void>,
  ): Promise<{ publicKey: string }>;
  /**
   * Restore one Hub-authoritative run ref before the deployment address is
   * routed or its supervisor spawned.
   */
  sendWorkflowRunPackToAllocation(
    target: AllocatedSidecarTarget,
    agentAddress: string,
    pack: Uint8Array,
    ref: string,
    commitSha: string,
    signal?: AbortSignal,
  ): Promise<void>;
  /**
   * Writes grants then mail on the same socket. Resolving proves only that both
   * frames were sent; durable receipt arrives as `mail.inbound.acknowledged`.
   */
  sendWorkflowRunDispatchToAllocation(
    target: AllocatedSidecarTarget,
    agentAddress: string,
    runId: string,
    stepGrants: RunGrantsFrame["stepGrants"],
    rawMessage: string,
    authenticatedSender: string,
    messageId: string,
    signal?: AbortSignal,
  ): Promise<void>;
  /** Deliver an idempotent signal to the exact provisioned generation. */
  sendSignalDeliverToAllocation(
    target: AllocatedSidecarTarget,
    opts: {
      agentAddress: string;
      runId: string;
      signalName: string;
      signalId: string;
      payload: unknown;
      correlationId?: string;
    },
    signal?: AbortSignal,
  ): Promise<void>;
};

/**
 * Returns `null` for unrecognized credentials. The claimed `sidecarId` is an
 * untrusted hint: identity derives from `token`, and the router keys state off
 * the returned `sidecarId`. A sidecar hosting nothing current still resolves
 * and stays connected idle; a `retired` one is undeployed and closed. Hosted
 * bindings come from `resolveSidecarBindings`.
 */
export type SidecarAuthenticator = (claim: {
  sidecarId: string;
  token: string;
}) => Promise<SidecarCredentials | null>;

export type SidecarRouterConfig = {
  requestTimeoutMs?: number;
  /** Required so no connection routes on an unverified frame claim. */
  authenticateSidecar: SidecarAuthenticator;
  /** Revalidate durable identity at registration and routing boundaries. */
  validateSidecarIdentity: (
    identity: SidecarAuthIdentity,
    use: SidecarIdentityUse,
  ) => Promise<boolean>;
  /** Lock current allocation/lifecycle state while the synchronous send runs. */
  withExecutableWorkflowRun: (
    target: WorkflowRunExecutionTarget,
    send: () => boolean,
    signal?: AbortSignal,
  ) => Promise<boolean>;
  /** The bindings a sidecar currently hosts, for `syncSidecar`. */
  resolveSidecarBindings: (
    sidecarId: string,
  ) => Promise<readonly SidecarAuthIdentity[]>;
  /** Separate from `requestTimeoutMs`: a probe materializes and evaluates the
   * dependency closure, so it runs longer than a routine request. */
  probeTimeoutMs?: number;
  /** How long mail awaiting an ack, its sender's key, or its recipient's
   * credentials is held before the Hub gives up on it. */
  mailHoldTTLMs?: number;
  pingTimeoutMs?: number;
  /** Redelivery interval for a `mail.inbound` not yet acked. */
  mailAckRetryIntervalMs?: number;
  /**
   * Arms the mail-redelivery and connection-liveness timers. Defaults to
   * `setTimeout`; injectable so tests can fire timers instead of sleeping.
   *
   * The returned canceller must be safe to call twice: pending mail outlives a
   * disconnect, so disconnect and a later reconnect can both cancel its retry.
   */
  scheduleTimeout?: (handler: () => void, ms: number) => () => void;
  /** Stamps router creation, first stop reports, and lost bindings. Defaults
   * to the wall clock. */
  now?: () => Date;
  /** Caps redelivery so a sidecar that never acks cannot hold a timer per
   * delivery forever. */
  mailAckMaxRetries?: number;
  /** Query handlers the wire layer issues during frame processing. */
  lookups?: SidecarLookups;
};
