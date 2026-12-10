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
 * Everything a `sendProbe` caller supplies to populate the outbound
 * `workflow.probe.request` frame: where the definition's bytes come from, the
 * frozen dependency closure the hub already resolved, and the
 * `interchange.workflow` entry-module path whose evaluation produces the
 * `WorkflowDefinition`. The `requestId` is minted inside `sendProbe`, not
 * supplied here.
 */
export type SendProbeArgs = {
  source: WorkflowDefinitionSource;
  closure: ToolPackageManifest;
  entry: string;
  /** Hub assets a `kind:"asset"` closure entry reads from, delivered inline. */
  assets?: WorkflowSourceAssetMount[];
};

/**
 * The payload a `sendProbe` promise resolves with, lifted off the sidecar's
 * `workflow.probe.result` frame: the inert needs-surface projection of the
 * probed workflow, the inert grant set derived from it, the un-flattened grant
 * walk snapshot the set is derived from, and the projection's content hash.
 */
export type WorkflowProbeResult = {
  projection: WorkflowProjectionDefinition;
  grants: string[];
  grantWalkSnapshot: GrantWalkSnapshot;
  wireHash: string;
};

/**
 * The result of a run-address sender's deploy, reported to the router once the
 * deploy's key write is durable. `recorded` carries the sender's now-persisted
 * public key and wakes the sender's parked pre-ack mail for redelivery;
 * `failed` carries a failure reason and drains that mail to
 * `mail.outbound.undelivered`. Modeled as a discriminated result so a settle is
 * unambiguous about which side of the deploy it reports.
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
   * Report that a run-address sender's deploy has settled, driving any mail the
   * sender parked while its public key was not yet recorded. A `recorded`
   * outcome wakes the parked mail and re-drives its delivery now that the key
   * co-delivers; a `failed` outcome drains it to `mail.outbound.undelivered`.
   * Allocated callbacks name their exact attempt; recovery may settle the
   * previous attempt by generation after claiming its reconciliation lease.
   * Stale or repeated settlements are no-ops.
   */
  noteSenderDeploySettled(
    sender: AllocatedSidecarTarget | AllocatedSenderDeployAttempt,
    outcome: SenderDeploySettledOutcome,
  ): void;
  /**
   * Mark a run-address sender's ALLOCATED deploy as mid-flight, before the deploy
   * emit and its key record. Mail the sender sends while the marker is set parks
   * until the attempt settles. `noteSenderDeploySettled` clears the marker only
   * when the durable outcome is known. Cancellation leaves it
   * pending for recovery, so a lost publication response cannot discard mail.
   */
  noteSenderDeployStarted(
    address: string,
    attempt: AllocatedSenderDeployAttempt,
  ): void;
  /**
   * Returns the current connector-thread state for the named agent, or
   * `null` if the agent has no active connector thread (or if the
   * sidecar has not yet reported any state — e.g. mid-reconnect, before
   * the harness has loaded its context store). The state is cached
   * from `connector.state.changed` frames; callers should treat `null`
   * as "no threading info available" and fall through to whatever
   * default the calling path uses.
   */
  getConnectorState(agentAddress: string): ConnectorThreadState | null;
  sendAgentUndeploy(agentAddress: string, reason: string): Promise<void>;
  sendCredentialsUpdate(
    agentAddress: string,
    delivery: CredentialDelivery,
    revoke?: string[],
  ): Promise<void>;
  /**
   * Send a deployment's run its committed grants now, in a `run.grants`
   * frame on its own, so a change to the run's grant rows reaches a live run
   * without waiting for its next signal or trigger. The rows are loaded on
   * another connection, so a caller sends only after the transaction that
   * changed them commits. A run whose rows are all gone is sent an empty set.
   * Resolves false when the address is not routed, the run has no run
   * principal, the grants load fails, or the route changes during the load;
   * the reconnect resync sends the grants to a deployment that was not
   * routed.
   */
  sendRunGrants(agentAddress: string): Promise<boolean>;
  /**
   * Deliver a workflow-run signal to the sidecar that hosts the named
   * deployment-level mail address. The sidecar's hub-link routes the
   * frame through its `signalInboundRouter` into the deployment's
   * supervisor, which sends a `signal.deliver` control IPC frame to
   * the workflow-process child. The child commits the resulting
   * `SignalReceived` event through its own substrate -- the single
   * writer of the workflow-run repo on the sidecar side -- so the
   * pack-push pipeline that propagates the commit to the hub never
   * sees a concurrent writer at the same ref.
   *
   * Throws when no sidecar is registered for `agentAddress`; the
   * caller is responsible for ensuring the deployment is live.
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
   * Deliver a workflow-host drain control payload to the sidecar that
   * hosts the named deployment-level mail address. The sidecar's
   * hub-link routes the frame through its `drainInboundRouter` into
   * the deployment's supervisor, which sends a `drain` control IPC
   * frame to the workflow-process child and arms one `drainTimeout`
   * accumulator per in-flight run. Cancel-mode steps abort on the
   * child side; wait-mode steps continue. Accumulators commit a
   * signed `CancelRequested{origin: "supervisor-drain"}` against the
   * workflow-run repo when the deadline expires.
   *
   * Throws when no sidecar is registered for `agentAddress`; the
   * caller is responsible for ensuring the deployment is live.
   */
  sendDrain(opts: { agentAddress: string; deadlineMs: number }): void;

  subscribeAgent(
    agentAddress: string,
    callback: (event: unknown) => void,
  ): () => void;
  dispatchAgentEvent(agentAddress: string, event: unknown): void;

  getConnectedSidecars(): string[];
  getRoutableAddresses(): string[];

  /** Typed event emitter for the receiver-dispatch surface. See
   * `sidecar-events.ts` for the event map and emission semantics. */
  events: SidecarEventEmitter;
};

/**
 * One probe or allocation generation a sidecar hosts, as
 * `resolveSidecarBindings` reads it for the sidecar the WebSocket handshake
 * authenticated. The `sidecarId` is that authenticated id, not the untrusted
 * `sidecarId` claimed on the hello frame.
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
   * Confirm cleanup of a releasing allocation. An expected connection token
   * prevents sending on a different socket after asynchronous validation.
   * Notify the owner when sent so its own timeout can distinguish preparation
   * failures from attempted undeploys.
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
   * Put the deployment's workflow child in standby. Resolves with its earliest
   * pending timer once the sidecar has stopped the child and the Hub holds the
   * history the sidecar reported for it. Rejects with the sidecar's reason when
   * the standby request was abandoned, and with
   * `WorkflowControlHistoryPendingError` while that history is still arriving;
   * a repeated standby request answers again. The sidecar answers once every
   * run waits, however long that takes, or the connection closes; `timeoutMs`
   * bounds only the Hub's handling of that answer. `onAnswered` runs when the
   * Hub takes up the answer, in order with the other frames on its connection.
   * With `mode` `pause`, only a wake, a standby request that ends the pause,
   * or a cancellation runs the child again.
   */
  putAllocationInStandby(
    target: AllocatedSidecarTarget,
    mode: "standby" | "pause",
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<{ readonly wakeAt?: string }>;
  /**
   * Put the deployment's workflow child in standby only if every run has been
   * quiet for at least `minQuietMs` milliseconds with no timer due within it
   * (or the child is already in standby). Rejects with
   * `WorkflowControlNotIdleError` carrying `quietForMs` when the child is busy,
   * has not waited long enough yet, or has a timer due too soon. Unlike
   * `putAllocationInStandby`, `timeoutMs` bounds the whole attempt, which a
   * slow one can outlive. That attempt runs on at the sidecar, and a repeat of
   * this call shares it or the standby it reached.
   */
  putAllocationInStandbyIfIdle(
    target: AllocatedSidecarTarget,
    minQuietMs: number,
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<{ readonly wakeAt?: string }>;
  /**
   * Ask whether `putAllocationInStandbyIfIdle` would go on to stop the child,
   * without stopping or holding back anything. Rejects with
   * `WorkflowControlNotIdleError` as that command would.
   */
  checkAllocationIdle(
    target: AllocatedSidecarTarget,
    minQuietMs: number,
    timeoutMs: number,
  ): Promise<void>;
  /**
   * Abandon a standby request in progress, or run a workflow child
   * in standby again. `onAnswered` runs as for `putAllocationInStandby`.
   */
  wakeAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<void>;
  /**
   * Allocations this Hub holds a live, routed connection for and has not
   * stopped.
   */
  getIdleStandbyCandidates(): readonly (AllocatedSidecarTarget & {
    readonly sidecarId: string;
    readonly runId: string;
  })[];
  /** Concurrent callers share the existing request and its deadline. */
  retainAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
  ): Promise<DeploymentRetention>;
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
   * Resolve once the exact authenticated allocation generation is connected.
   * Throws `SidecarIdentityValidationError` when readiness cannot be
   * determined; only confirmed absence surfaces as a connection timeout.
   * `onValidation` observes notification lookups that may outlive this wait.
   * Cancellation removes a parked waiter and discards pending validation
   * results.
   */
  waitForAllocatedSidecar(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    onValidation?: (validation: Promise<boolean>) => void,
    signal?: AbortSignal,
  ): Promise<void>;
  /**
   * Check exact allocated readiness without parking a reconciliation worker.
   * Throws `SidecarIdentityValidationError` when identity validation fails;
   * `false` means the worker is confirmed absent or stale.
   */
  isAllocatedSidecarReady(target: AllocatedSidecarTarget): Promise<boolean>;
  /**
   * Whether a connection already holds the allocation's binding at this
   * generation, without validating it. A probe binding the allocation adopted
   * is not that binding: only a sync or a registration attaches the allocation
   * over it.
   */
  holdsAllocatedBinding(target: AllocatedSidecarTarget): boolean;
  /**
   * Whether the generation's current connection routes its deployment. Throws
   * when the generation has no current connection or identity validation
   * fails: a sidecar that is only cut off may still hold the deployment.
   */
  isAllocatedWorkflowActive(target: AllocatedSidecarTarget): Promise<boolean>;
  /**
   * Why the generation's sidecar reported its deployment stopped though the
   * Hub did not stop it, or undefined when it reported no such stop. The
   * report outlives the connection that carried it.
   */
  reportedDeploymentFailure(target: AllocatedSidecarTarget): string | undefined;
  /**
   * For a stop `reportedDeploymentFailure` reports, how much of the history
   * the stopped copy reported the Hub holds: `unreceived` describes the first
   * ref whose reported tip the Hub does not hold, or is null once it holds
   * them all, and `reportedAt` is when the stop was first reported.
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
   * Remove an exact generation from its sidecar's connection before changing
   * its durable owner. The sidecar is told to undeploy an allocation's
   * deployment, and the socket stays open while the sidecar hosts other
   * bindings.
   */
  detachAllocation(target: AllocatedSidecarTarget): void;
  /**
   * Bring a connected sidecar's bindings up to date with the database after
   * a probe or allocation was placed on it, or left it, while it stayed
   * connected. A sidecar that is registering, or not connected, picks its
   * bindings up when its registration completes. The promise can settle
   * before a binding attaches, so callers wait for its readiness instead.
   * Cancellation prevents queued work or a pending binding read from attaching.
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
   * Restore one Hub-authoritative workflow-run ref onto the exact allocation
   * generation before its deployment address is routed or supervisor spawned.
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
   * Deliver one durable workflow trigger to the exact allocation generation.
   * Grants and mail are written to the same websocket in FIFO order. The
   * returned promise proves only that both frames were sent; the sidecar's
   * durable-inbox acknowledgement is surfaced separately through
   * `mail.inbound.acknowledged`.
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
 * Resolves the credentials a sidecar presents on the handshake to the
 * verified sidecar, or `null` when they are not recognized. A sidecar that
 * hosts nothing current still resolves and stays connected, idle, after its
 * handshake undeploys what it reports. A retired one resolves marked
 * `retired`, and its handshake undeploys what it reports and closes. The
 * claimed `sidecarId` is an unauthenticated hint; the authenticator derives
 * the trusted identity from the `token` and the returned `sidecarId` is what
 * the router keys connection state off of. What the sidecar hosts is read through
 * `resolveSidecarBindings` once the handshake has claimed the sidecar.
 */
export type SidecarAuthenticator = (claim: {
  sidecarId: string;
  token: string;
}) => Promise<SidecarCredentials | null>;

export type SidecarRouterConfig = {
  requestTimeoutMs?: number;
  /** Resolves each hello handshake to a verified sidecar
   * identity. Required: without it a connection could route on an
   * unverified frame claim. Return null to reject the handshake. */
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
  /** Timeout for a `sendProbe` round-trip. A probe materializes a workflow's
   * dependency closure and evaluates it on the sidecar, so it can run longer
   * than a routine `sendRequest`; it gets its own timeout rather than sharing
   * the request timeout. */
  probeTimeoutMs?: number;
  /** How long un-acknowledged mail, and mail awaiting its sender's key or its
   * recipient's credential resolution, is held for a delivery before the Hub
   * gives up on it. */
  mailHoldTTLMs?: number;
  pingTimeoutMs?: number;
  /** Interval between redelivery attempts of a connected-window `mail.inbound`
   * the sidecar has not yet acknowledged with `mail.inbound.ack`. */
  mailAckRetryIntervalMs?: number;
  /**
   * Arms the mail-redelivery retry and the connection-liveness timers, and
   * returns each one's canceller. Defaults to the global timer, which is what
   * production wants.
   *
   * The intervals beside it say how long until something should happen; this
   * says what makes it happen. With only the intervals injectable, a test had
   * to shorten one and then sleep past it, which turns an assertion about
   * WHETHER something happened into a bet on how much the machine got through
   * -- and, for the liveness deadline, on a pause landing inside a window
   * rather than past it.
   *
   * REQUIRED of the returned canceller: calling it more than once must be
   * harmless. A pending-mail entry outlives a disconnect, so the disconnect
   * path cancels its retry and a later reconnect can cancel the same one
   * again. `clearTimeout` on an already-cleared timer is a no-op, which is
   * what makes the default satisfy this; a substitute must arrange the same,
   * typically by flipping a flag.
   */
  scheduleTimeout?: (handler: () => void, ms: number) => () => void;
  /**
   * When the router is created, when a sidecar's stop report is first heard,
   * and when an allocated binding is lost. Defaults to the wall clock.
   */
  now?: () => Date;
  /** Maximum redelivery attempts before the hub stops retrying an un-acked
   * connected-window `mail.inbound`. Bounds the retry so a sidecar that never
   * acks does not accumulate an unbounded timer per delivery. */
  mailAckMaxRetries?: number;
  /** Query handlers the wire layer issues during frame processing. */
  lookups?: SidecarLookups;
};
