// Hub-side websocket handler for sidecar connections.
//
// Accepts websocket upgrades, processes hello frames, maintains a routing
// table of agentAddress → sidecar connection, and dispatches frames between
// sidecars and the hub's internal systems.

import { getLogger } from "@intx/log";
import {
  WorkflowRunNotExecutableError,
  type ResolvedSenderPrincipal,
  type SidecarInventory,
  type WorkflowRunExecutionTarget,
} from "@intx/db";
import { chunkPack, createPackReceiver } from "@intx/pack-transport";
import {
  base64Decode,
  DELIVERY_KEY_PREFIX,
  deriveDeliveryKey,
  deriveMessageId,
  deriveWorkflowRunId,
  isRunAddress,
  parseRunAddress,
} from "@intx/types";
import type { DistributiveOmit, GrantWalkSnapshot } from "@intx/types";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import { type } from "arktype";
import {
  DeploymentRejectedError,
  MAX_MAIL_OUTBOUND_BODY_BYTES,
  SidecarFrame,
  WORKFLOW_CONTROL_INITIALIZING_ERROR,
  type AgentDeployAckFrame,
  type AgentDeployErrorFrame,
  type AgentDeployFrame,
  type AgentUndeployAckFrame,
  type AgentUndeployErrorFrame,
  type DeploymentStoppedFrame,
  type DeploymentWokenFrame,
  type DeploymentRetention,
  type HostedIncarnation,
  type SidecarCapacity,
  type PackAckFrame,
  type HubFrame,
  type MailInboundAckFrame,
  type MailInboundFrame,
  type PackPushFrame,
  type PackDoneFrame,
  type PackRejectFrame,
  type RunGrantsFrame,
  type WorkflowControlFrame,
  type WorkflowControlAckFrame,
  type WorkflowRunRefTips,
  type SignalCorrelationRegisterFrame,
  type WorkflowSourceAssetMount,
  type WorkflowProjectionDefinition,
} from "@intx/types/sidecar";
import { RepoId } from "@intx/types/repo";
import type { CredentialDelivery } from "@intx/types/credential-delivery";
import type { ConnectorThreadState } from "@intx/types/context-store";
import type {
  SidecarCredentialIdentity,
  SidecarCredentials,
  SidecarIdentityUse,
} from "../sidecar-allocation/contracts";
import type { ToolPackageManifest } from "@intx/types/tool-packages";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";
import {
  createSidecarEmitter,
  MAIL_ADMISSION_DENIED_CODE,
  type MailSendAuthorization,
  type SidecarEventEmitter,
  type SidecarLookups,
  type SidecarMailPersistedRow,
} from "./sidecar-events";
import {
  PendingTracker,
  type PendingEntry,
  type WsHandle,
} from "./pending-tracker";

const logger = getLogger(["hub", "ws", "sidecar"]);

/**
 * A deploy-frame send failure, tagged with whether the `agent.deploy` frame
 * reached the wire. `frameSent: false` means the send was refused before
 * `conn.send` (a guard failed, or the send threw synchronously) -- the deploy
 * provably never started, so a caller may safely roll back anything it staged.
 * `frameSent: true` means the frame was sent and the failure came afterward (ack
 * timeout, sidecar disconnect), so the sidecar may hold a live agent.
 */
export interface DeployFrameFailure extends Error {
  readonly frameSent: boolean;
}

function deployFrameFailure(
  message: string,
  frameSent: boolean,
  cause?: unknown,
): DeployFrameFailure {
  return Object.assign(new Error(message, { cause }), { frameSent });
}

export function isDeployFrameFailure(err: unknown): err is DeployFrameFailure {
  return (
    err instanceof Error &&
    "frameSent" in err &&
    typeof err.frameSent === "boolean"
  );
}

/**
 * Identity validation failed or remained pending at the connection deadline.
 * Readiness is unknown: the worker may be healthy behind the lookup, so
 * callers must retry rather than treat this as a missed connection deadline.
 */
export class SidecarIdentityValidationError extends Error {
  constructor(allocationId: string, generation: number, cause?: unknown) {
    super(
      `Cannot validate sidecar identity for allocation ${allocationId} generation ${String(generation)}`,
      { cause },
    );
    this.name = "SidecarIdentityValidationError";
  }
}

/**
 * This Hub holds no connection for the allocation generation. The sidecar has
 * not been connected to this Hub since `notConnectedSince`: the later of the
 * router's creation and the last time this Hub lost that generation's binding.
 */
export class SidecarNotConnectedError extends Error {
  readonly notConnectedSince: Date;

  constructor(message: string, notConnectedSince: Date) {
    super(message);
    this.name = "SidecarNotConnectedError";
    this.notConnectedSince = notConnectedSince;
  }
}

/**
 * This Hub holds no current connection for the allocation generation, or the
 * connection closed before the worker answered. The worker may be healthy
 * behind another connection, so callers retry rather than escalate. A caller
 * that has its own reason to stop waiting, such as an operator cancel, may
 * stop retrying a {@link WorkflowControlNotConnectedError}.
 */
export class WorkflowControlUnreachableError extends Error {
  constructor(message: string, cause?: unknown) {
    super(message, { cause });
    this.name = "WorkflowControlUnreachableError";
  }
}

/**
 * This Hub holds no connection for the allocation generation, and has held
 * none since `notConnectedSince`.
 */
export class WorkflowControlNotConnectedError extends WorkflowControlUnreachableError {
  readonly notConnectedSince: Date;

  constructor(cause: SidecarNotConnectedError) {
    super(cause.message, cause);
    this.name = "WorkflowControlNotConnectedError";
    this.notConnectedSince = cause.notConnectedSince;
  }
}

/** A connected worker is still deploying and cannot process control yet. */
export class WorkflowControlInitializingError extends Error {
  constructor() {
    super("Workflow deployment is still being initialized");
    this.name = "WorkflowControlInitializingError";
  }
}

/**
 * The worker acknowledged the control command, but the Hub could not process
 * the acknowledgement in time. The worker answered, so this never counts as
 * the worker failing to comply.
 */
export class WorkflowControlUnconfirmedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowControlUnconfirmedError";
  }
}

/** A live worker connection did not answer the control command in time. */
export class WorkflowControlTimeoutError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowControlTimeoutError";
  }
}

/** A live worker answered the control command with an error. */
export class WorkflowControlRejectedError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "WorkflowControlRejectedError";
  }
}

/**
 * A conditional standby command or idle check (`minQuietMs`) was refused
 * because the child has not been quiet long enough yet, input still waits for
 * it, the run ended, the attempt was abandoned, or the child ran again before
 * the answer. `quietForMs` is how long the child had been quiet (0 in all
 * cases except a quiet child below `minQuietMs`).
 */
export class WorkflowControlNotIdleError extends WorkflowControlRejectedError {
  readonly quietForMs: number;
  constructor(message: string, quietForMs: number) {
    super(message);
    this.name = "WorkflowControlNotIdleError";
    this.quietForMs = quietForMs;
  }
}

/**
 * The worker stopped, but the Hub does not hold the history it reported. The
 * stop stays unconfirmed and unfenced, so that history can still land.
 */
export class WorkflowControlHistoryPendingError extends Error {
  constructor(message: string, options?: ErrorOptions) {
    super(`Workflow history has not reached the Hub: ${message}`, options);
    this.name = "WorkflowControlHistoryPendingError";
  }
}

export type SidecarConnection = {
  sidecarId: string;
  capacity: SidecarCapacity;
  /**
   * The probe and allocation generations this sidecar currently hosts, keyed
   * by allocation id. A provisioner may place several on one sidecar; each
   * keeps its own generation fence.
   */
  bindings: Map<string, SidecarAuthIdentity>;
  // Allocated deployment routes (including first deploy and reconnect), each
  // mapped to the allocation that owns it, so one allocation's routes can
  // leave a connection that stays open for the others. `handleClose` cleans
  // them out of `addressIndex`.
  workflowAddresses: Map<string, string>;
  // Deploy frames the worker has not answered, by request id to their
  // address, kept past the Hub's own deploy timeout. The worker handles an
  // address's frames in order, so a control frame sent behind one of these
  // for its address cannot start until the worker answers it.
  unansweredDeploys: Map<string, string>;
  /**
   * Undeploys sent on this connection that the sidecar has not answered yet,
   * by address. The copy one removes can still be sending under the address
   * until then, so a deploy of the address waits for the answer.
   */
  undeploying: Map<string, UndeployInFlight>;
  send(frame: HubFrame): void;
};

type UndeployInFlight = {
  /** The latest undeploy of the address sent on the connection. */
  requestId: string;
  answered: Promise<void>;
  settle(): void;
};

/** The allocation that owns a workflow address routed on this connection. */
function owningAllocation(
  conn: SidecarConnection,
  address: string,
): Extract<SidecarAuthIdentity, { kind: "allocated" }> | undefined {
  const allocationId = conn.workflowAddresses.get(address);
  const binding =
    allocationId === undefined ? undefined : conn.bindings.get(allocationId);
  return binding?.kind === "allocated" ? binding : undefined;
}

/**
 * The allocation this connection hosts whose deployment address is
 * `address`, whether or not the address is routed.
 */
function deploymentBinding(
  conn: SidecarConnection,
  address: string,
): Extract<SidecarAuthIdentity, { kind: "allocated" }> | undefined {
  return allocationBindings(conn).find(
    (binding) => binding.workflowRunAddress === address,
  );
}

/**
 * Whether a sidecar frame names the incarnation this connection routes for
 * its address. A sidecar can still be draining a generation the Hub has
 * fenced, so a frame naming any other generation is never credited to the
 * routed one.
 */
function namesRoutedIncarnation(
  conn: SidecarConnection,
  frame: { agentAddress: string; generation: number },
): boolean {
  return (
    owningAllocation(conn, frame.agentAddress)?.generation === frame.generation
  );
}

/**
 * Bind pack writes to the repository implied by the authenticated
 * incarnation: an allocation may only write its own deployment's workflow-run
 * repository, and only as the generation this connection hosts. It authorizes the write even when the
 * address is not routed: a stopped worker is not routed, but its stop is
 * confirmed only once its remaining history reaches the Hub.
 */
function connCanPushRepo(
  conn: SidecarConnection,
  frame: { agentAddress: string; generation: number; repoId: RepoId },
): boolean {
  const binding = deploymentBinding(conn, frame.agentAddress);
  if (binding?.generation !== frame.generation) return false;
  return (
    frame.repoId.kind === "workflow-run" &&
    frame.repoId.id === workflowRunRepoIdForAddress(frame.agentAddress).id
  );
}

function allocationBindings(
  conn: SidecarConnection,
): Extract<SidecarAuthIdentity, { kind: "allocated" }>[] {
  return [...conn.bindings.values()].flatMap((binding) =>
    binding.kind === "allocated" ? [binding] : [],
  );
}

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

type WorkflowControlFramePayload = DistributiveOmit<
  WorkflowControlFrame,
  "type" | "requestId" | "generation"
>;

type WorkflowControlCommand = {
  runId: string;
  agentAddress: string;
  action: "cancel" | "stop";
  reason: string;
};

// What an acknowledged workflow control carries back to its caller.
type WorkflowControlResult = {
  readonly retention?: DeploymentRetention;
  readonly wakeAt?: string;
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

// Re-exported so existing consumers keep importing the handle type from the
// router module; the definition now lives in `pending-tracker.ts`, which also
// operates on it.
export type { WsHandle };

const DEFAULT_REQUEST_TIMEOUT_MS = 30_000;
// A probe fetches a workflow's dependency closure from a registry and
// evaluates it on the sidecar, so it runs longer than a routine request; its
// default timeout is correspondingly wider than DEFAULT_REQUEST_TIMEOUT_MS.
export const DEFAULT_PROBE_TIMEOUT_MS = 60_000;
const DEFAULT_MAIL_HOLD_TTL_MS = 5 * 60 * 1000;
const DEFAULT_PING_TIMEOUT_MS = 60_000;
const DEFAULT_MAIL_ACK_RETRY_INTERVAL_MS = 10_000;
const DEFAULT_MAIL_ACK_MAX_RETRIES = 5;
const INCARNATION_VALIDATION_CONCURRENCY = 8;
// A longer `setTimeout` fires at once, and a disconnect limit can be longer.
const MAX_TIMER_DELAY_MS = 2 ** 31 - 1;

const MalformedControlAck = type({
  type: "'workflow.control.ack'",
  requestId: "string > 0",
});

const MalformedPackDone = type({
  type: "'repo.pack.done'",
  transferId: "string > 0",
  agentAddress: "string > 0",
  repoId: RepoId,
});

// The hub re-resolves and re-pushes a key for each rotatable sender a sidecar
// reports on (re)connect. A legitimate sidecar caches keys for tens, maybe low
// hundreds of distinct user senders, so this cap sits well above ten times that
// ceiling, where a real report should not reach it -- dropping a genuine sender
// would leave its key stale, the exact failure this refresh exists to prevent.
// It bounds a hostile or buggy sidecar, since a compromised authenticated
// sidecar could otherwise report an unbounded set and drive that many sequential
// DB resolves on every reconnect. Over the cap the hub reconciles the first
// entries in the order reported, so the sidecar lists the senders that need a
// repair first. The cap lives in the handler, not on the arktype frame
// schema, on purpose: rejecting an over-cap frame at parse would fail the
// whole reconnect (a hard outage) rather than degrade gracefully to a bounded
// refresh.
export const MAX_RESYNC_SENDER_ADDRESSES = 2048;

export function createSidecarRouter(
  config: SidecarRouterConfig,
): SidecarRouter & SidecarAllocationRouter {
  const {
    requestTimeoutMs = DEFAULT_REQUEST_TIMEOUT_MS,
    probeTimeoutMs = DEFAULT_PROBE_TIMEOUT_MS,
    authenticateSidecar,
    validateSidecarIdentity,
    withExecutableWorkflowRun,
    resolveSidecarBindings,
    mailHoldTTLMs = DEFAULT_MAIL_HOLD_TTL_MS,
    pingTimeoutMs = DEFAULT_PING_TIMEOUT_MS,
    mailAckRetryIntervalMs = DEFAULT_MAIL_ACK_RETRY_INTERVAL_MS,
    scheduleTimeout = (handler: () => void, ms: number) => {
      const handle = setTimeout(handler, ms);
      return () => {
        clearTimeout(handle);
      };
    },
    mailAckMaxRetries = DEFAULT_MAIL_ACK_MAX_RETRIES,
    now = () => new Date(),
    lookups = {},
  } = config;
  // No sidecar is connected to a router that was just created.
  const createdAt = now();

  // Receiver-dispatch surface. Wire-layer callsites emit events here;
  // host code subscribes via `router.events`.
  const events = createSidecarEmitter();

  async function withAllocationWorkAdmission(
    ws: WsHandle,
    binding: Extract<SidecarAuthIdentity, { kind: "allocated" }>,
    send: () => boolean,
    signal?: AbortSignal,
  ): Promise<boolean> {
    return withExecutableWorkflowRun(
      binding,
      () => {
        signal?.throwIfAborted();
        if (
          allocationFences.get(binding.allocationId)?.generation !==
            binding.generation ||
          allocatedConnections.get(binding.allocationId)?.ws !== ws ||
          !connections.has(ws)
        )
          throw new Error(
            `Workflow connection changed for allocation ${binding.allocationId}`,
          );
        return send();
      },
      signal,
    );
  }

  async function withWorkflowWorkAdmission(
    ws: WsHandle,
    conn: SidecarConnection,
    agentAddress: string,
    send: () => boolean,
    signal?: AbortSignal,
  ): Promise<boolean> {
    const binding = owningAllocation(conn, agentAddress);
    const changed = () =>
      new Error(
        `Workflow connection changed before delivery to ${agentAddress}`,
      );
    if (binding === undefined) throw changed();
    return withAllocationWorkAdmission(
      ws,
      binding,
      () => {
        if (
          addressIndex.get(agentAddress) !== ws ||
          conn.workflowAddresses.get(agentAddress) !== binding.allocationId
        )
          throw changed();
        return send();
      },
      signal,
    );
  }

  // ws handle → registered connection
  const connections = new Map<WsHandle, SidecarConnection>();
  // sidecar id → its current socket
  const sidecarSockets = new Map<string, WsHandle>();
  // sidecar id → the socket whose handshake is registering it. The previous
  // socket keeps serving until that registration takes over, but syncs for
  // the sidecar queue behind the registration instead.
  const sidecarClaims = new Map<string, WsHandle>();
  // A handshake still authenticating when its socket closes must not
  // register the socket afterwards.
  const closedSockets = new WeakSet<WsHandle>();
  // Sockets whose sidecar was sent `welcome`, and so is registered.
  const welcomedSockets = new WeakSet<WsHandle>();
  const allocatedConnections = new Map<
    string,
    {
      ws: WsHandle;
      identity: SidecarAuthIdentity;
    }
  >();
  const allocationFences = new Map<
    string,
    { generation: number; cleanup: { sidecarId: string } | undefined }
  >();
  // allocationId -> when this router last lost that generation's allocated
  // binding. The entry stays until the allocation is retired.
  const lostAllocatedBindings = new Map<
    string,
    { generation: number; at: Date }
  >();
  // allocationId -> generation whose worker acknowledged a workflow stop. Its
  // later workflow-run packs are refused, including after a reconnect.
  const stoppedAllocations = new Map<string, number>();
  const connectionRetention = new WeakMap<
    WsHandle,
    Map<string, { generation: number; retention: DeploymentRetention }>
  >();
  const retainingAllocations = new Map<
    string,
    { ws: WsHandle; generation: number; result: Promise<DeploymentRetention> }
  >();
  // allocationId -> the stop a sidecar reported for that generation's
  // deployment though the Hub did not stop it. It outlives the connection that
  // carried it, until the allocation's fence moves past that generation.
  const reportedStops = new Map<
    string,
    {
      generation: number;
      address: string;
      error: string;
      reportedAt: Date;
      refTips?: WorkflowRunRefTips;
    }
  >();
  type AllocationWaiter = {
    generation: number;
    resolve(): void;
    reject(error: Error): void;
    timer: ReturnType<typeof setTimeout>;
    validationFailure?: SidecarIdentityValidationError;
    validations: Set<Promise<boolean>>;
    onValidation?: (validation: Promise<boolean>) => void;
  };
  const allocationWaiters = new Map<string, Set<AllocationWaiter>>();
  const inventoryWaiters = new Map<string, Set<() => void>>();
  // agentAddress → ws handle (routing table)
  const addressIndex = new Map<string, WsHandle>();
  // requestId → pending promise (resolved by session.ack, rejected by
  // session.error), carrying the target address so an allocation leaving a
  // shared connection rejects only its own requests. `PendingTracker` owns the
  // register/timeout/settle/sweep lifecycle shared by all five pending
  // round-trips below; each entry's resolve/reject closures carry the
  // per-round-trip cleanup.
  const pendingRequests = new PendingTracker<string, void, string>();
  // agentAddress → the deploy in flight for it, answered by the
  // agent.deploy.ack or agent.deploy.error carrying its request id and
  // generation. One deploy per address is in flight at a time; a reply that
  // names another request answers a deploy the Hub already gave up on.
  type PendingDeploy = { requestId: string; generation: number };
  const pendingDeploys = new PendingTracker<
    string,
    string,
    PendingDeploy,
    DeploymentRejectedError
  >();
  // Run addresses whose ALLOCATED deploy is mid-flight -- key-record has been
  // started but not yet committed. Mail from such a sender parks until the
  // attempt settles. session-service brackets this marker across its deploy
  // try/catch: set before the deploy emit, cleared by noteSenderDeploySettled
  // on record or failure.
  const allocatedKeyRecordInFlight = new Map<
    string,
    AllocatedSenderDeployAttempt
  >();
  // agentAddress → delivery key → connected-window mail awaiting a
  // `mail.inbound.ack`. A `mail.inbound` delivered over a LIVE connection with
  // a messageId is tracked here and redelivered -- identical bytes, same
  // messageId -- on a timer until the sidecar acknowledges its durable inbox
  // write, so a frame silently dropped in the connected window (a socket that
  // half-died before the sidecar wrote the message) is recovered rather than
  // lost. The entry is keyed by the delivery key of its authenticated sender
  // and messageId, so two senders that reuse one Message-ID are tracked
  // apart. The sidecar inbox de-duplicates a redelivery of a message it
  // already wrote: at-least-once redelivery is effectively-once.
  type PendingMailEntry = {
    agentAddress: string;
    messageId: string;
    deliveryKey: string;
    frame: MailInboundFrame;
    attempts: number;
    /**
     * Disarms this entry's redelivery retry. Safe to call more than once:
     * `scheduleTimeout` requires an idempotent canceller. The second call is
     * reached when a reconnect drops a generation-local entry the disconnect
     * had already cancelled -- the disconnect keeps the entry for replay, so
     * its spent canceller is still on it.
     */
    cancelRetry: () => void;
    /**
     * The retry loop that owns the entry's redelivery, replaced when a
     * redelivery rearms the retry. Cancelling a timer cannot stop a retry
     * already awaiting its replay, so a retry whose loop was replaced neither
     * sends nor rearms.
     */
    retryLoop: symbol;
    // When this mail triggers a workflow run, the run's already-materialized
    // grants ride alongside it. Redelivery sends a `run.grants` frame AHEAD of
    // the mail so the redelivered trigger lands on a sidecar that has the
    // run's grants, rather than failing its onRunStart barrier closed. The
    // frame carries the run's committed grants loaded at redelivery time (a
    // read, never a re-materialization, which carries commit/authority
    // semantics); a redelivery stores them here, and this snapshot is the
    // fallback when the load faults. The
    // co-delivered `senderIdentities` ride the same snapshot, so a sidecar that
    // first learns the grant on the reconnect replay also learns the key.
    runGrants?: {
      runId: string;
      stepGrants: RunGrantsFrame["stepGrants"];
      senderIdentities?: RunGrantsFrame["senderIdentities"];
    };
    /** The incarnation the mail was delivered to, which alone may ack it. */
    allocatedTarget: AllocatedSidecarTarget;
    /**
     * Whether a durable dispatch row stands behind the mail. The row delivers
     * it again to whichever generation replaces the one it went to, so the
     * entry covers only that generation. Mail with no row behind it follows
     * the deployment to the generation routed next instead.
     */
    dispatchBacked: boolean;
  };
  const pendingMail = new Map<string, Map<string, PendingMailEntry>>();
  // agentAddress → retention TTL timer for un-acked pending mail held across a
  // disconnect. On close the per-entry retry timers are cleared (the socket is
  // gone) but the entries are RETAINED so a verified reconnect can redeliver
  // them; this timer bounds that retention so a sidecar that never reconnects
  // does not leak entries. Cleared when the address reconnects (redelivery) or
  // its last pending entry is acked.
  const pendingMailRetention = new Map<string, ReturnType<typeof setTimeout>>();
  // sender address → pre-ack mail parked while the sender's public key is not
  // yet recorded. A run mints its signing keypair locally at the sidecar and can
  // send mail before the hub has recorded its public key; such mail resolves a
  // null sender key, so no key co-delivers and a strict recipient drops it as an
  // unknown sender. Each entry holds what a re-drive of `handleMailOutbound`
  // needs -- the raw message and its recipients -- plus a per-entry TTL timer.
  // This is a SIBLING of `pendingMail`, keyed by SENDER: it means "the SENDER's
  // key is missing," not that the recipient is unreachable. Here the
  // recipient is live; only the sender's key is absent. `noteSenderDeploySettled`
  // drives an entry to delivery once the key lands or to
  // `mail.outbound.undelivered` when the deploy fails; the TTL backstops the case
  // where neither happens.
  type DeferredSenderMailEntry = {
    authenticatedSender: string;
    rawMessage: string;
    recipients: string[];
    timer: ReturnType<typeof setTimeout>;
  };
  const deferredSenderMail = new Map<string, Set<DeferredSenderMailEntry>>();
  // Recipient address → mail held because that deployment has not recorded
  // credential resolution. A sibling of `deferredSenderMail`: keyed by the
  // RECIPIENT. A recorded settle re-drives with the sender key bound when
  // the mail was accepted, not the recipient's key. `rejected` is the
  // wrong outcome here -- it drops the mail.
  type DeferredRecipientResolutionMailEntry = {
    recipient: string;
    authenticatedSender: string;
    rawMessage: string;
    recipients: string[];
    // The sender key bound for this message before the hold. Null means
    // that resolve found no key. A redrive passes this value so a later
    // key cannot replace it; omitting it would resolve again.
    recordedSenderKey: string | null;
    // Armed when the attempt finishes parked with no wake. Null while the
    // attempt is in flight, and after the hold is claimed.
    cancelTimer: (() => void) | null;
    // True until the attempt that parked this entry finishes. A settle during
    // that await records `wake` and does not re-drive yet: the attempt may
    // still route, and a re-drive beside it would deliver the mail twice.
    inflight: boolean;
    wake: SenderDeploySettledOutcome | null;
  };
  const deferredRecipientResolutionMail = new Map<
    string,
    Set<DeferredRecipientResolutionMailEntry>
  >();
  // agentAddress → set of subscriber callbacks for agent events
  const agentSubscribers = new Map<string, Set<(event: unknown) => void>>();
  // agentAddress → cached connector-thread state, populated by
  // connector.state.changed frames. Hub-side mail composition reads this
  // to set threading headers on user-originated mail. Absent entries mean
  // "no state reported yet" (e.g. mid-reconnect); callers must treat that
  // identically to a null entry (no active thread).
  const connectorStates = new Map<string, ConnectorThreadState | null>();
  // ws handle → liveness timer (reset on each ping from the sidecar)
  const livenessTimers = new Map<WsHandle, () => void>();

  // Per-ws serialization chain for QUEUE-class frames (see `frameBypassesQueue`
  // for the split and the invariant behind it). A frame that establishes or
  // reads routing waits for earlier queued frames on the same ws to complete,
  // so it observes their finished effects -- most importantly a hello's
  // routing write, which would otherwise land after a following
  // connector.state.changed / mail / pack frame and silently drop it. It holds
  // a single in-flight promise per ws (replaced each queued frame), cleared on
  // close.
  const messageChains = new Map<WsHandle, Promise<void>>();

  // transferId → pending pack transfer (resolved by repo.pack.ack, rejected
  // by repo.pack.reject). The entry carries the send-site agentAddress and
  // repoId so an ack/reject is honored only when it comes from the
  // connection that owns the transfer for the same repo. Transfer ids are
  // random, so an answer to a transfer from before a Hub restart never
  // matches a new one.
  type PackTransferMeta = { agentAddress: string; repoId: RepoId };
  const pendingPacks = new PendingTracker<string, void, PackTransferMeta>();

  // allocation:generation → the last standby or wake waiting to go out.
  const standbySends = new Map<string, Promise<void>>();
  // agentAddress → the undeploy a caller awaits for it, answered by the
  // agent.undeploy.ack or agent.undeploy.error carrying its request id.
  const pendingUndeploys = new PendingTracker<
    string,
    void,
    { requestId: string; generation: number; target?: AllocatedSidecarTarget }
  >(scheduleTimeout);
  const pendingWorkflowControls = new PendingTracker<
    string,
    WorkflowControlResult,
    AllocatedSidecarTarget &
      Pick<WorkflowControlFrame, "agentAddress" | "action" | "runId"> & {
        terminal: boolean;
        fail(error: Error): void;
        received(): void;
        answered(): void;
      }
  >(scheduleTimeout);

  // requestId → pending workflow probe (resolved by workflow.probe.result,
  // rejected by workflow.probe.error). Result-carrying, unlike the other
  // trackers (which resolve void): a probe returns the sidecar's inert
  // projection + grant set + wire hash. The probe runs in the sidecar's
  // pre-deploy state and enters no address map, so each entry carries its
  // probe id: the ws-keyed sweeps -- the whole connection closing, or that
  // probe leaving a connection other bindings keep open -- are its only
  // disconnect cleanup.
  const pendingProbes = new PendingTracker<
    string,
    WorkflowProbeResult,
    string
  >();

  // Receives workflow-run packs pushed from sidecars.
  const workflowRunPackReceiver = createPackReceiver();

  let requestCounter = 0;

  // Arm a redelivery-retry timer for a tracked pending mail. Wraps the async
  // `retryPendingMail` so a rejection -- a socket write that throws once the
  // sidecar is gone -- is logged rather than floating out of the timer as an
  // unhandled rejection.
  function scheduleMailRetry(
    agentAddress: string,
    messageId: string,
    deliveryKey: string,
    retryLoop: symbol,
  ): () => void {
    return scheduleTimeout(() => {
      void retryPendingMail(agentAddress, deliveryKey, retryLoop).catch(
        (err: unknown) => {
          logger.warn`Redelivery retry for mail ${messageId} (${deliveryKey}) to ${agentAddress} failed: ${err instanceof Error ? err.message : String(err)}`;
        },
      );
    }, mailAckRetryIntervalMs);
  }

  // Track a connected-window `mail.inbound` for redelivery until the sidecar
  // acks its durable inbox write. Replaces any prior entry for the same
  // (agentAddress, deliveryKey) -- clearing its timer first so no timer leaks
  // -- which keeps a re-sent delivery from arming a second concurrent retry
  // loop.
  function trackPendingMail(
    agentAddress: string,
    messageId: string,
    deliveryKey: string,
    frame: MailInboundFrame,
    allocatedTarget: AllocatedSidecarTarget,
    dispatchBacked: boolean,
    runGrants?: {
      runId: string;
      stepGrants: RunGrantsFrame["stepGrants"];
      senderIdentities?: RunGrantsFrame["senderIdentities"];
    },
  ): void {
    let byId = pendingMail.get(agentAddress);
    if (byId === undefined) {
      byId = new Map();
      pendingMail.set(agentAddress, byId);
    }
    const existing = byId.get(deliveryKey);
    if (existing !== undefined) existing.cancelRetry();
    const retryLoop = Symbol("mail-retry");
    byId.set(deliveryKey, {
      agentAddress,
      messageId,
      deliveryKey,
      frame,
      attempts: 0,
      cancelRetry: scheduleMailRetry(
        agentAddress,
        messageId,
        deliveryKey,
        retryLoop,
      ),
      retryLoop,
      allocatedTarget,
      dispatchBacked,
      ...(runGrants !== undefined ? { runGrants } : {}),
    });
  }

  // A pending mail the Hub stops redelivering. Mail a dispatch row stands
  // behind is left to the row: it delivers the mail again once the deployment
  // is next ready, unless the deployment ended, which abandons the row. Any
  // other mail is surfaced as undelivered.
  function abandonPendingMail(entry: PendingMailEntry, reason: string): void {
    if (entry.dispatchBacked) {
      logger.warn`Stopped redelivering mail ${entry.messageId} (${entry.deliveryKey}) to ${entry.agentAddress} and left it to its dispatch row: ${reason}`;
      return;
    }
    events.emit("mail.outbound.undelivered", {
      rawMessage: entry.frame.rawMessage,
      recipients: [entry.agentAddress],
    });
    logger.warn`Dropping un-acked mail ${entry.messageId} (${entry.deliveryKey}) for ${entry.agentAddress}: ${reason}`;
  }

  // A pending mail whose generation no longer holds its address. Mail a
  // dispatch row stands behind is left to the row, which delivers it to the
  // generation routed now. Any other mail follows the deployment there,
  // restamped for that generation, or is surfaced as undelivered when no
  // generation holds the address. Returns whether the entry is still pending.
  function followRoutedGeneration(
    byId: Map<string, PendingMailEntry>,
    entry: PendingMailEntry,
    routed: Extract<SidecarAuthIdentity, { kind: "allocated" }> | undefined,
  ): boolean {
    if (entry.dispatchBacked) {
      entry.cancelRetry();
      deletePendingMail(byId, entry.agentAddress, entry.deliveryKey);
      logger.info`Leaving mail ${entry.messageId} (${entry.deliveryKey}) for ${entry.agentAddress} to its dispatch row: generation ${String(entry.allocatedTarget.generation)} no longer holds the address`;
      return false;
    }
    if (routed === undefined) {
      entry.cancelRetry();
      deletePendingMail(byId, entry.agentAddress, entry.deliveryKey);
      abandonPendingMail(
        entry,
        "no generation of it is routed to redeliver to",
      );
      return false;
    }
    entry.allocatedTarget = {
      allocationId: routed.allocationId,
      generation: routed.generation,
    };
    entry.frame = { ...entry.frame, generation: routed.generation };
    return true;
  }

  // The run's hub credentials for a `run.grants` barrier, or null when the
  // run has none or no loader is wired. The tokens are minted when the first
  // trigger commits the run principal, which every barrier follows.
  //
  // Best-effort and NEVER throws, like `resolveSenderKey`: it runs on the
  // reconnect replay and ahead of a committed trigger, where a throw would
  // drop the pending mail. A fault is logged and degrades to null, so the
  // barrier carries no hub credentials and each consumer that declares the
  // hub handle fails closed when its step is built.
  async function loadRunCredentials(
    runId: string,
  ): Promise<CredentialDelivery | null> {
    if (lookups.loadRunCredentials === undefined) return null;
    try {
      return await lookups.loadRunCredentials(runId);
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      logger.error`Failed to load hub credentials for run ${runId}; sending its grants without them: ${message}`;
      return null;
    }
  }

  // A trigger's grants as of now: the run's committed grants when the lookup
  // loads them, so a decision that committed after the enqueue rides the
  // trigger and a queued or redelivered trigger does not restore older grants.
  // A trigger is always for the deployment's own run, so a load that finds no
  // run principal means the run or its principal is gone: the trigger then
  // carries no grants and fails closed. Only an unwired lookup or a load
  // fault falls back to the grants the trigger already holds.
  async function currentTriggerGrants(
    runId: string,
    held: RunGrantsFrame["stepGrants"],
  ): Promise<RunGrantsFrame["stepGrants"]> {
    const result = await loadRunGrants(runId);
    if (!result.loaded) return held;
    return result.stepGrants === null ? [] : result.stepGrants;
  }

  // Best-effort and NEVER throws, like `loadRunCredentials`: it runs ahead of
  // a committed signal or trigger, where a throw would drop it. An unwired
  // lookup or a fault (logged) reports `loaded: false`; a load reports the
  // run's committed grants, or null when the run has no run principal.
  async function loadRunGrants(
    runId: string,
  ): Promise<
    | { loaded: true; stepGrants: RunGrantsFrame["stepGrants"] | null }
    | { loaded: false }
  > {
    if (lookups.loadRunGrants === undefined) return { loaded: false };
    try {
      return {
        loaded: true,
        stepGrants: await lookups.loadRunGrants(runId),
      };
    } catch (err) {
      const message = err instanceof Error ? err.message : String(err);
      logger.error`Failed to load the grants of run ${runId}; sending without the current grants: ${message}`;
      return { loaded: false };
    }
  }

  // The `run.grants` frame that precedes a `signal.deliver`: the run's
  // committed grants and hub credentials, loaded now. A decision commits its
  // grant change before its signal is sent, so the frame carries it, and a
  // retried signal carries it again. The caller sends the frame and the signal
  // back-to-back with no await between them, so the sidecar applies the
  // grants first on its ordered per-address lane. Two concurrent sends for
  // one run are not ordered by when they loaded, so an older load can still
  // land after a newer one; the sidecar keeps the last frame. Only the
  // deployment's own run gets the frame: a frame for another run id would
  // carry that run's grants to this address. Undefined when no frame is sent.
  async function signalGrantsFrame(
    agentAddress: string,
    generation: number,
    runId: string,
  ): Promise<Extract<HubFrame, { type: "run.grants" }> | undefined> {
    if (runId !== parseRunAddress(agentAddress)?.runId) return undefined;
    const loaded = await loadRunGrants(runId);
    if (!loaded.loaded || loaded.stepGrants === null) return undefined;
    const stepGrants = loaded.stepGrants;
    const credentials = await loadRunCredentials(runId);
    return {
      type: "run.grants",
      agentAddress,
      generation,
      runId,
      stepGrants,
      ...(credentials !== null ? { credentials } : {}),
    };
  }

  // Resolve the frame that must precede a redelivery of a trigger mail on the
  // FIFO socket, re-resolving a keyless run sender's key so it still
  // co-delivers. Returns:
  //   - a `run.grants` frame when the entry carries run grants (the redelivered
  //     run resolves its onRunStart barrier instead of failing closed on
  //     missing grants);
  //   - a bare `sender.key.refresh` frame when the entry carries NO run grants
  //     but its run sender's key was never co-delivered, so the recipient still
  //     caches the key ahead of the mail;
  //   - `undefined` when nothing must precede the mail.
  //
  // The re-resolve is KIND-GATED to run-address senders only. A run's key
  // changes only when its sidecar is replaced, so the re-resolve returns the
  // signing-time key, except for mail the replaced sidecar signed and that is
  // replayed after the replacement: that resolves to no key, or to the
  // replacement's key, which fails the check. The hub never vouches for a
  // retired key, so the mail is refused rather than admitted. A user (non-run)
  // sender's key may have rotated
  // since it signed, so re-resolving would check the fixed signed bytes against
  // a newer key and turn a valid message into a false `invalid`; such a sender
  // lacking a captured key stays keyless (an honest `unknown`). An entry that
  // captured `senderIdentities` at track time replays that snapshot as-is: it
  // holds the signing-time key and is never re-resolved.
  //
  // Awaits any key resolve so the caller sends the returned frame and the mail
  // back-to-back with no await between them, keeping the co-delivered key ahead
  // of the mail on the FIFO socket.
  async function resolveReplayLeadFrame(
    entry: PendingMailEntry,
  ): Promise<HubFrame | undefined> {
    const authenticatedSender = entry.frame.authenticatedSender;
    const senderIsRun = isRunAddress(authenticatedSender);

    if (entry.runGrants === undefined) {
      if (!senderIsRun) return undefined;
      const key = await reresolveRunSenderKey(authenticatedSender);
      if (key === null) return undefined;
      return {
        type: "sender.key.refresh",
        address: authenticatedSender,
        publicKey: key,
      };
    }

    let senderIdentities = entry.runGrants.senderIdentities;
    if (senderIdentities === undefined && senderIsRun) {
      const key = await reresolveRunSenderKey(authenticatedSender);
      senderIdentities = senderIdentitiesFromKey(authenticatedSender, key);
    }
    const credentials = await loadRunCredentials(entry.runGrants.runId);
    const stepGrants = await currentTriggerGrants(
      entry.runGrants.runId,
      entry.runGrants.stepGrants,
    );
    // Keep the newest grants on the entry, so a later redelivery whose load
    // faults falls back to them, not to the grants it was tracked with.
    entry.runGrants = { ...entry.runGrants, stepGrants };
    return {
      type: "run.grants",
      agentAddress: entry.agentAddress,
      generation: entry.frame.generation,
      runId: entry.runGrants.runId,
      stepGrants,
      ...(senderIdentities !== undefined ? { senderIdentities } : {}),
      ...(credentials !== null ? { credentials } : {}),
    };
  }

  // Best-effort re-resolve of a run sender's hub-held key at replay time. Only
  // called for a run-address sender, whose key changes only when its sidecar is
  // replaced; the hub vouches for no retired key, so the current key is the
  // right one to co-deliver. Returns null when no resolver is wired or the
  // sender has no durable key.
  //
  // This relies on `lookups.resolveSenderKey` being the BEST-EFFORT,
  // NEVER-THROWS resolver (the contract at sidecar-events.ts:274-279, wired to
  // resolveFrameSenderKey, which swallows faults to null). That contract is
  // load-bearing here: `redeliverPendingMail` clears the retention TTL up-front
  // and re-arms each entry's per-entry timer only on a successful send, so a
  // resolver that THREW would abort the redeliver loop and strand the
  // not-yet-processed entries with no timer and no TTL until a process restart.
  // A strict/throwing resolver must NOT be wired here. Do not add a try/catch:
  // the boundary owns the never-throws contract; duplicating it here would
  // violate that ownership. The dispatch-time resolveSenderKey call
  // (sendWorkflowRunDispatchToAllocation path) carries the same dependency
  // note.
  async function reresolveRunSenderKey(
    authenticatedSender: string,
  ): Promise<string | null> {
    const resolveSenderKey = lookups.resolveSenderKey;
    if (resolveSenderKey === undefined) return null;
    return resolveSenderKey(authenticatedSender);
  }

  // Replay a pending mail's lead frame (its run grants or a re-resolved sender
  // key) and then the mail itself over `conn`. Awaits the resolve FIRST, then
  // sends the lead frame and the mail back-to-back with NO await between them,
  // so the co-delivered key always precedes the mail on the FIFO socket.
  // Returns whether the mail was sent and arms its retry inside admission,
  // before an acknowledgement can remove the pending entry. A retry passes its
  // loop, and sends nothing once a redelivery has replaced that loop; a
  // redelivery passes none and starts the entry's one retry loop afresh.
  async function replaySendPendingMail(
    conn: SidecarConnection,
    entry: PendingMailEntry,
    retryLoop: symbol | undefined,
  ): Promise<boolean> {
    const lead = await resolveReplayLeadFrame(entry);
    // The resolve above may have awaited real I/O; during that gap a queued
    // `mail.inbound.ack` can advance and delete this entry and clear its
    // timer. `mail.inbound.ack` is a QUEUED frame
    // (frameBypassesQueue returns false for it), so it interleaves only with a
    // replay that runs off the owning ws's message chain: the retry, an
    // independent setTimeout macrotask (retryPendingMail). On the hello's
    // redelivery the ack cannot interleave -- it queues behind the
    // still-running registration on the same ws. Re-confirm it is still the
    // tracked entry before sending, or a post-ack redelivery would arm a retry
    // timer on a detached entry.
    if (pendingMail.get(entry.agentAddress)?.get(entry.deliveryKey) !== entry) {
      return false;
    }
    if (retryLoop !== undefined && entry.retryLoop !== retryLoop) return false;
    // The same gap can span a disconnect or a takeover that moves the address
    // off `conn`. Sending on the stale conn would write to a dead socket and
    // re-arm a retry that later drops a still-retained entry. Skip so the entry
    // survives for the reconnect redelivery.
    const ws = addressIndex.get(entry.agentAddress);
    if (ws === undefined || connections.get(ws) !== conn) return false;
    const stillOwned = (): boolean =>
      pendingMail.get(entry.agentAddress)?.get(entry.deliveryKey) === entry &&
      (retryLoop === undefined || entry.retryLoop === retryLoop);
    // Mail tracked since the address was routed here still has its retry
    // armed, and a retry of it may still be awaiting its replay; one retry
    // loop per entry, so a redelivery replaces the loop.
    const rearm = (attempts: number): void => {
      entry.cancelRetry();
      entry.attempts = attempts;
      if (retryLoop === undefined) entry.retryLoop = Symbol("mail-retry");
      entry.cancelRetry = scheduleMailRetry(
        entry.agentAddress,
        entry.messageId,
        entry.deliveryKey,
        entry.retryLoop,
      );
    };
    try {
      return await withWorkflowWorkAdmission(
        ws,
        conn,
        entry.agentAddress,
        () => {
          if (!stillOwned()) return false;
          if (lead !== undefined) conn.send(lead);
          conn.send(entry.frame);
          // Arm before releasing the database locks: an ack may arrive while
          // the transaction finishes and must be able to cancel this timer.
          rearm(retryLoop === undefined ? 0 : entry.attempts + 1);
          return true;
        },
      );
    } catch (error) {
      if (error instanceof WorkflowRunNotExecutableError) {
        logger.warn`Dropping un-acked mail ${entry.messageId} (${entry.deliveryKey}) for ${entry.agentAddress}: its workflow run can no longer execute`;
        resolvePendingMail(
          entry.agentAddress,
          entry.deliveryKey,
          entry.allocatedTarget.generation,
        );
      } else {
        // A transient database or socket failure must leave replay retryable,
        // including during the registration handler's reconnect replay.
        if (stillOwned() && addressIndex.has(entry.agentAddress)) {
          rearm(entry.attempts + 1);
        }
        logger.warn`Mail replay failed for ${entry.agentAddress}: ${error instanceof Error ? error.message : String(error)}`;
      }
      return false;
    }
  }

  function deletePendingMail(
    byId: Map<string, PendingMailEntry>,
    agentAddress: string,
    deliveryKey: string,
  ): void {
    byId.delete(deliveryKey);
    if (byId.size === 0) {
      pendingMail.delete(agentAddress);
      // The retention TTL guards a non-empty pending set; drop it once the set
      // is empty so it never outlives the entries it was bounding.
      const retention = pendingMailRetention.get(agentAddress);
      if (retention !== undefined) {
        clearTimeout(retention);
        pendingMailRetention.delete(agentAddress);
      }
    }
  }

  async function retryPendingMail(
    agentAddress: string,
    deliveryKey: string,
    retryLoop: symbol,
  ): Promise<void> {
    const byId = pendingMail.get(agentAddress);
    if (byId === undefined) return;
    const entry = byId.get(deliveryKey);
    if (entry?.retryLoop !== retryLoop) return;

    if (entry.attempts >= mailAckMaxRetries) {
      // The sidecar never acked within the retry budget. The ack is withheld
      // precisely because the sidecar's durable inbox write failed, so the
      // mail was NOT delivered. Drop the pending entry so its timer does not
      // leak.
      deletePendingMail(byId, agentAddress, deliveryKey);
      abandonPendingMail(
        entry,
        `no acknowledgement after ${String(entry.attempts)} redelivery attempt(s)`,
      );
      return;
    }

    // Redeliver over the address's CURRENT owner: a verified reconnect may have
    // moved the address to a new connection since the original delivery.
    const ws = addressIndex.get(agentAddress);
    const conn = ws !== undefined ? connections.get(ws) : undefined;
    if (conn === undefined) {
      followRoutedGeneration(byId, entry, undefined);
      return;
    }
    const allocated = allocatedConnections.get(
      entry.allocatedTarget.allocationId,
    );
    const targetStillOwnsAddress =
      allocated !== undefined &&
      allocated.identity.generation === entry.allocatedTarget.generation &&
      allocated.ws === ws;
    if (
      !targetStillOwnsAddress &&
      !followRoutedGeneration(byId, entry, owningAllocation(conn, agentAddress))
    ) {
      return;
    }

    await replaySendPendingMail(conn, entry, retryLoop);
  }

  function resolvePendingMail(
    agentAddress: string,
    deliveryKey: string,
    generation: number,
  ): void {
    const byId = pendingMail.get(agentAddress);
    if (byId === undefined) return;
    const entry = byId.get(deliveryKey);
    if (entry?.allocatedTarget.generation !== generation) return;
    entry.cancelRetry();
    deletePendingMail(byId, agentAddress, deliveryKey);
  }

  // Hold an address's un-acked pending mail across a disconnect. The per-entry
  // retry timers are cleared -- retrying over the dead socket is pointless --
  // but the entries are KEPT so a verified reconnect can redeliver them. A
  // retention TTL bounds the hold so a sidecar that never reconnects does not
  // leak; on expiry the still-un-acked entries are given up, since a withheld
  // ack means the sidecar's durable write never landed.
  function retainPendingMailForAddress(agentAddress: string): void {
    const byId = pendingMail.get(agentAddress);
    if (byId === undefined) return;
    for (const entry of byId.values()) entry.cancelRetry();
    const existing = pendingMailRetention.get(agentAddress);
    if (existing !== undefined) clearTimeout(existing);
    const timer = setTimeout(() => {
      pendingMailRetention.delete(agentAddress);
      const expired = pendingMail.get(agentAddress);
      pendingMail.delete(agentAddress);
      for (const entry of expired?.values() ?? []) {
        abandonPendingMail(
          entry,
          "no reconnect redelivered it within the retention time",
        );
      }
    }, mailHoldTTLMs);
    pendingMailRetention.set(agentAddress, timer);
  }

  // Redeliver an address's retained un-acked pending mail once a `hello`
  // routes the address again.
  // Replays identical bytes (same messageId) over that connection, so the
  // sidecar's inbox dedups a message it already wrote (effectively-once) and
  // processes one it had dropped (no loss). Re-arms the connected-window retry
  // over that connection with a fresh per-generation budget, so a redelivery
  // that is itself dropped before its ack is retried.
  async function redeliverPendingMail(
    agentAddress: string,
    conn: SidecarConnection,
  ): Promise<void> {
    // A handshake that took the sidecar over meanwhile redelivers what it
    // routes, and mail it does not route keeps its retention.
    const routedOn = addressIndex.get(agentAddress);
    if (routedOn === undefined || connections.get(routedOn) !== conn) return;
    const retention = pendingMailRetention.get(agentAddress);
    if (retention !== undefined) {
      clearTimeout(retention);
      pendingMailRetention.delete(agentAddress);
    }
    const byId = pendingMail.get(agentAddress);
    if (byId === undefined) return;
    let redelivered = 0;
    for (const entry of [...byId.values()]) {
      const routed = owningAllocation(conn, agentAddress);
      if (routed === undefined) {
        // The route went while an earlier entry awaited its replay. The rest
        // waits for the generation routed next, as a detach leaves it, unless
        // another connection already routes the address and delivers it there.
        if (!addressIndex.has(agentAddress)) {
          retainPendingMailForAddress(agentAddress);
        }
        return;
      }
      if (
        (routed.allocationId !== entry.allocatedTarget.allocationId ||
          routed.generation !== entry.allocatedTarget.generation) &&
        !followRoutedGeneration(byId, entry, routed)
      ) {
        continue;
      }
      if (!(await replaySendPendingMail(conn, entry, undefined))) continue;
      redelivered += 1;
    }
    if (redelivered > 0) {
      logger.info`Redelivered ${String(redelivered)} un-acked message(s) to ${agentAddress}`;
    }
  }

  function resetLivenessTimer(ws: WsHandle): void {
    const existing = livenessTimers.get(ws);
    if (existing !== undefined) existing();

    const cancel = scheduleTimeout(() => {
      livenessTimers.delete(ws);
      logger.warn`Sidecar ping timeout, closing connection`;
      ws.close();
    }, pingTimeoutMs);
    livenessTimers.set(ws, cancel);
  }

  function handlePing(ws: WsHandle): void {
    resetLivenessTimer(ws);
    // Always respond with pong, even before the hello is answered. The
    // sidecar's ping timer starts on open, which may fire before the async
    // registration handshake finishes.
    ws.send(JSON.stringify({ type: "pong" }));
  }

  function handleOpen(ws: WsHandle): void {
    // Connection is not usable until a hello frame arrives.
    // Start the liveness timer immediately — a sidecar that connects
    // but never sends a ping will be reaped.
    resetLivenessTimer(ws);
  }

  function handleMessage(ws: WsHandle, data: string): void {
    let raw: unknown;
    try {
      raw = JSON.parse(data) as unknown;
    } catch {
      logger.warn`Unparseable frame from sidecar connection`;
      return;
    }
    const validated = SidecarFrame(raw);
    if (validated instanceof type.errors) {
      logger.warn`Invalid sidecar frame: ${validated.summary}`;
      // An invalid hello cannot be answered with `welcome`, so the socket
      // closes rather than leave the sidecar waiting on it.
      if (
        typeof raw === "object" &&
        raw !== null &&
        "type" in raw &&
        raw.type === "hello"
      ) {
        handleClose(ws);
        ws.close();
      }
      // The sidecar answered, and a request with no time limit would otherwise
      // wait for an answer that is not coming.
      const ack = MalformedControlAck(raw);
      if (
        !(ack instanceof type.errors) &&
        pendingWorkflowControls.get(ack.requestId)?.ws === ws
      ) {
        pendingWorkflowControls.reject(
          ack.requestId,
          `invalid answer from the sidecar: ${validated.summary}`,
        );
      }
      const done = MalformedPackDone(raw);
      if (!(done instanceof type.errors)) {
        // Behind the frames the sidecar sent before it, such as the
        // transfer's own chunks, so the rejection cannot overtake them.
        enqueueOnConnection(ws, async () => {
          rejectMalformedPackDone(ws, done);
        }).catch((err: unknown) => {
          logger.warn`Rejecting a malformed repo.pack.done failed: ${err instanceof Error ? err.message : String(err)}`;
        });
      }
      return;
    }
    const frame = validated;

    // Bypass frames (liveness + terminal responses to outbound requests)
    // dispatch immediately: they resolve the very promises a queued handler
    // may be blocked on, so queuing them would deadlock the round-trip.
    // A queued stop acknowledgement may wait behind slow pack ingestion. The
    // worker has answered, so its silence timeout stops here.
    if (frame.type === "workflow.control.ack") {
      const entry = pendingWorkflowControls.get(frame.requestId);
      if (entry?.ws === ws) entry.meta.received();
    }
    if (frameBypassesQueue(frame)) {
      // Guard so a bypass handler's failure -- a synchronous throw or an async
      // ack handler's rejection -- is logged rather than floating out of the
      // immediate dispatch. The async wrapper turns a synchronous throw into a
      // rejection too, matching the queue path's .then/.catch coverage.
      void (async () => dispatchFrame(ws, frame))().catch((err: unknown) => {
        logger.warn`Frame handler failed for ${frame.type}: ${err instanceof Error ? err.message : String(err)}`;
      });
      return;
    }
    // Everything else serializes per ws so a frame that establishes or reads
    // routing observes earlier queued frames' completed effects.
    const prev = messageChains.get(ws) ?? Promise.resolve();
    const next = prev
      .then(() => dispatchFrame(ws, frame))
      .catch((err: unknown) => {
        logger.warn`Frame handler failed for ${frame.type}: ${err instanceof Error ? err.message : String(err)}`;
      });
    messageChains.set(ws, next);
  }

  // Run Hub-initiated connection work on the same per-ws chain as inbound
  // frames, so it observes a completed registration and a registration
  // observes its effects. The caller sees the task's own outcome; the chain
  // only needs it settled.
  function enqueueOnConnection<T>(
    ws: WsHandle,
    task: () => Promise<T>,
  ): Promise<T> {
    const prev = messageChains.get(ws) ?? Promise.resolve();
    const result = prev.then(task);
    messageChains.set(
      ws,
      result.then(
        () => undefined,
        () => undefined,
      ),
    );
    return result;
  }

  function assertNever(x: never): never {
    throw new Error(`Unclassified sidecar frame type: ${JSON.stringify(x)}`);
  }

  // Whether `frame` bypasses the per-ws serialization chain. Invariant: a frame
  // bypasses IFF it is liveness (ping) OR a terminal response to an
  // already-issued outbound request -- correlated purely by
  // requestId/transferId/agentAddress in the pending maps, touching no routing
  // state. Such a frame has no ordering obligation against new inbound frames
  // (a response cannot resolve "too early" for a request that already went
  // out), and it is exactly what in-flight queued handlers block on, so it MUST
  // run out of band. Every other frame establishes or reads routing, or carries
  // an inbound payload whose order matters, so it queues. A workflow stop
  // acknowledgement queues too: it ends the worker's history, so the packs the
  // worker sent before it must land before the stop resolves and later packs
  // are fenced. The exhaustive switch + assertNever makes adding a SidecarFrame
  // variant without classifying it a compile error, not a latent deadlock or a
  // silent bypass hole.
  function frameBypassesQueue(frame: SidecarFrame): boolean {
    switch (frame.type) {
      case "ping":
      case "session.ack":
      case "session.error":
      case "agent.deploy.ack":
      case "agent.deploy.error":
      case "agent.undeploy.ack":
      case "agent.undeploy.error":
      case "repo.pack.ack":
      case "repo.pack.reject":
      case "workflow.probe.result":
      case "workflow.probe.error":
        return true;
      case "hello":
      case "mail.outbound":
      case "agent.event":
      case "connector.state.changed":
      case "mail.inbound.ack":
      case "signal.correlation.register":
      case "workflow.control.ack":
      case "deployment.stopped":
      case "deployment.woken":
      case "repo.pack.push":
      case "repo.pack.done":
        return false;
      default:
        return assertNever(frame);
    }
  }

  // Runs one frame's handler. Returns the handler's promise for async handlers
  // so the per-ws chain can await bounded completion; sync handlers return
  // void. Never awaits a promise that resolves on a later same-ws frame.
  function dispatchFrame(
    ws: WsHandle,
    frame: SidecarFrame,
  ): void | Promise<void> {
    switch (frame.type) {
      case "hello": {
        const { incarnations } = frame;
        const cachedSenderAddresses = frame.cachedSenderAddresses ?? [];
        // A hello is answered with `welcome` or with the socket closing, never
        // left waiting: a registration that fails before its welcome closes
        // the socket, and the sidecar registers again on a new one. One that
        // fails after it is only reported, since registering again would meet
        // the same failure and resend the sidecar's pending mail each time.
        return authenticateHandshake(
          ws,
          frame,
          (sidecarId) =>
            handleRegistration(
              ws,
              sidecarId,
              incarnations,
              cachedSenderAddresses,
              frame.capacity,
            ),
          (sidecarId) => undeployRetired(ws, sidecarId, incarnations),
        ).catch((err: unknown) => {
          const message = err instanceof Error ? err.message : String(err);
          if (welcomedSockets.has(ws)) {
            logger.error`Registration of sidecar ${frame.sidecarId} failed after its welcome: ${message}`;
            return;
          }
          logger.error`Registration of sidecar ${frame.sidecarId} failed; closing its connection: ${message}`;
          handleClose(ws);
          ws.close();
        });
      }
      case "agent.deploy.ack":
        return handleDeployAck(ws, frame);
      case "workflow.control.ack":
        return handleWorkflowControlAck(ws, frame);
      case "agent.deploy.error":
        rejectDeployPendingFromFrame(ws, frame);
        return;
      case "agent.undeploy.ack":
        settleUndeploy(ws, frame);
        resolveUndeployPending(ws, frame);
        return;
      case "agent.undeploy.error":
        settleUndeploy(ws, frame);
        rejectUndeployPending(ws, frame);
        return;
      case "ping":
        handlePing(ws);
        return;
      case "mail.outbound": {
        const conn = connections.get(ws);
        if (conn === undefined) return;
        if (
          !namesRoutedIncarnation(conn, {
            agentAddress: frame.senderAddress,
            generation: frame.generation,
          })
        ) {
          logger.warn`Dropping mail.outbound from ${frame.senderAddress} generation ${String(frame.generation)}: this sidecar does not route that incarnation`;
          return;
        }
        // The DoS backstop and the trust boundary for an untrusted sidecar's
        // mail body: measure the true byte cost (a hostile sidecar can send
        // multi-byte UTF-8, so `.length` would undercount) and drop an over-cap
        // frame here before either delivery path allocates on it. The socket's
        // maxPayloadLength has already closed the connection for a truly huge
        // frame; this catches one between the mail cap and that ceiling.
        const bodyBytes = utf8ByteLength(frame.rawMessage);
        if (bodyBytes > MAX_MAIL_OUTBOUND_BODY_BYTES) {
          logger.warn`Dropping mail.outbound from ${frame.senderAddress}: rawMessage of ${String(bodyBytes)} bytes exceeds the ${String(MAX_MAIL_OUTBOUND_BODY_BYTES)}-byte cap`;
          return;
        }
        if (frame.delivered !== true) {
          // frame.senderAddress is the sender this connection was just gated
          // on above -- a hub-verified value. Thread it so the relayed
          // inbound frame is stamped with it, not the MIME From.
          return handleMailOutbound(
            frame.rawMessage,
            frame.senderAddress,
            frame.recipients,
          );
        }
        if (lookups.persistMail) {
          return handleMailPersist(
            lookups.persistMail,
            frame.rawMessage,
            frame.senderAddress,
            frame.recipients,
          );
        }
        logger.warn`Dropping delivered mail.outbound frame: no persistMail lookup configured`;
        return;
      }
      case "agent.event": {
        const conn = connections.get(ws);
        if (conn === undefined) return;
        if (!namesRoutedIncarnation(conn, frame)) {
          logger.debug`Dropping agent.event for ${frame.agentAddress} generation ${String(frame.generation)}: this sidecar does not route that incarnation`;
          return;
        }
        events.emit("agent.event", {
          agentAddress: frame.agentAddress,
          sessionId: frame.sessionId,
          event: frame.event,
        });
        dispatchToSubscribers(frame.agentAddress, frame.event);
        return;
      }
      case "connector.state.changed":
        // Gate the cache write on the sending sidecar actually owning
        // the named agent. A misbehaving sidecar that knows another
        // agent's address could otherwise poison the cached state.
        if (addressIndex.get(frame.agentAddress) !== ws) {
          logger.warn`Dropping connector.state.changed for ${frame.agentAddress}: not registered to this sidecar`;
          return;
        }
        connectorStates.set(frame.agentAddress, frame.connectorState);
        events.emit("connector.state.changed", {
          agentAddress: frame.agentAddress,
          connectorState: frame.connectorState,
        });
        return;
      case "mail.inbound.ack":
        return handleMailInboundAck(ws, frame);
      case "signal.correlation.register":
        return handleSignalCorrelationRegister(ws, frame);
      case "session.ack":
        if (pendingRequests.get(frame.requestId)?.ws !== ws) return;
        pendingRequests.resolve(frame.requestId);
        return;
      case "session.error":
        if (pendingRequests.get(frame.requestId)?.ws !== ws) return;
        pendingRequests.reject(frame.requestId, frame.error);
        return;
      case "repo.pack.ack":
        resolvePackPending(ws, frame);
        return;
      case "repo.pack.reject":
        rejectPackPending(ws, frame);
        return;
      case "repo.pack.push":
        handlePackPush(ws, frame);
        return;
      case "repo.pack.done":
        return handlePackDone(ws, frame);
      case "workflow.probe.result":
        resolveProbe(ws, frame.requestId, {
          projection: frame.projection,
          grants: frame.grants,
          grantWalkSnapshot: frame.grantWalkSnapshot,
          wireHash: frame.wireHash,
        });
        return;
      case "workflow.probe.error":
        rejectProbe(ws, frame.requestId, frame.error);
        return;
      case "deployment.stopped":
        handleDeploymentStopped(ws, frame);
        return;
      case "deployment.woken":
        handleDeploymentWoken(ws, frame);
        return;
      default:
        return assertNever(frame);
    }
  }

  // Authenticate a hello handshake exactly once, then run the
  // frame's handler with the verified sidecar id. The claimed `sidecarId` on
  // the frame is an unauthenticated hint: it is logged if it disagrees with
  // the verified id but never trusted -- routing keys off the verified id.
  // Fails closed by closing the connection when the authenticator rejects
  // (returns null) or throws (e.g. a database failure), so a handshake never
  // proceeds on unverified credentials.
  async function authenticateHandshake(
    ws: WsHandle,
    frame: { type: string; sidecarId: string; token: string },
    run: (sidecarId: string) => Promise<void>,
    retired: (sidecarId: string) => void,
  ): Promise<void> {
    let credentials: SidecarCredentials | null;
    try {
      credentials = await authenticateSidecar({
        sidecarId: frame.sidecarId,
        token: frame.token,
      });
    } catch (err) {
      logger.error`Rejected ${frame.type} from claimed sidecar ${frame.sidecarId}: authenticator failed: ${err instanceof Error ? err.message : String(err)}`;
      ws.close();
      return;
    }
    if (credentials === null) {
      logger.warn`Rejected ${frame.type} from claimed sidecar ${frame.sidecarId}: invalid token`;
      ws.close();
      return;
    }
    const sidecarId = credentials.sidecarId;
    if (credentials.retired === true) {
      logger.warn`Rejected ${frame.type} from sidecar ${sidecarId}: its identity is retired`;
      retired(sidecarId);
      ws.close();
      return;
    }
    if (sidecarId !== frame.sidecarId) {
      logger.warn`Sidecar ${frame.type} claimed id ${frame.sidecarId} but token verifies as ${sidecarId}; keying off the verified id`;
    }
    await run(sidecarId);
  }

  async function notifyAllocationWaiters(allocationId: string): Promise<void> {
    const waiters = allocationWaiters.get(allocationId);
    const current = allocatedConnections.get(allocationId);
    if (waiters === undefined || current === undefined) return;
    const matchingWaiters = [...waiters].filter(
      (waiter) => waiter.generation === current.identity.generation,
    );
    if (matchingWaiters.length === 0) return;
    const validation = Promise.resolve().then(() =>
      validateSidecarIdentity(current.identity, "readiness"),
    );
    for (const waiter of matchingWaiters) {
      waiter.validations.add(validation);
      waiter.onValidation?.(validation);
    }
    let identityCurrent: boolean;
    try {
      identityCurrent = await validation;
    } catch (cause) {
      // A failed revalidation leaves the waiters parked: a later hello
      // revalidates, and at expiry the wait reports the failure rather than a
      // missed deadline. Registration itself was already gated, so this must
      // not fail the connection that just registered.
      const validationFailure = new SidecarIdentityValidationError(
        allocationId,
        current.identity.generation,
        cause,
      );
      for (const waiter of matchingWaiters) {
        waiter.validationFailure = validationFailure;
      }
      return;
    } finally {
      for (const waiter of matchingWaiters) {
        waiter.validations.delete(validation);
      }
    }
    // A clean validation supersedes earlier failures: expiry must report the
    // current reading, not a stale transient.
    for (const waiter of matchingWaiters) {
      delete waiter.validationFailure;
    }
    if (!identityCurrent || allocatedConnections.get(allocationId) !== current)
      return;

    for (const waiter of matchingWaiters) {
      if (!waiters.delete(waiter)) continue;
      clearTimeout(waiter.timer);
      waiter.resolve();
    }
    if (waiters.size === 0 && allocationWaiters.get(allocationId) === waiters)
      allocationWaiters.delete(allocationId);
  }

  function isFencedAsCurrent(binding: SidecarAuthIdentity): boolean {
    return (
      allocationFences.get(binding.allocationId)?.generation ===
      binding.generation
    );
  }

  function getCleanupFence(
    target: AllocatedSidecarTarget & { sidecarId: string },
  ) {
    const fence = allocationFences.get(target.allocationId);
    if (
      fence === undefined ||
      fence.cleanup?.sidecarId !== target.sidecarId ||
      fence.generation < target.generation
    )
      return undefined;
    return fence;
  }

  // A committed cleanup binding can be observed before its releasing caller
  // publishes the fence. Transfer the binding without issuing an untracked undeploy.
  function fenceCleanupBindings(
    bindings: readonly SidecarAuthIdentity[],
  ): void {
    for (const binding of bindings) {
      if (binding.kind !== "cleanup") continue;
      const fence = allocationFences.get(binding.allocationId);
      if (
        fence !== undefined &&
        (fence.generation < binding.generation ||
          (fence.generation === binding.generation &&
            fence.cleanup?.sidecarId !== binding.sidecarId))
      )
        fenceAllocation(binding.allocationId, binding.generation, {
          cleanup: { sidecarId: binding.sidecarId },
        });
    }
  }

  // Make `bindings` the connection's current set. A binding the in-memory
  // fence no longer accepts is skipped; one this socket held that is absent
  // or superseded is detached; one still attached to another sidecar's socket
  // moves here. Returns the attached bindings and, of those, the ones this
  // socket did not already hold at the same generation and kind. A binding it
  // already holds that way keeps its entry: readiness and routing checks read
  // the entry, await its validation, and treat a replaced entry as a changed
  // connection, so a sync that changes nothing must not replace it. A newer
  // generation attaches at once even while the sidecar is still tearing an
  // older one of the same deployment down: every frame names its generation,
  // so nothing the older one still sends is credited to the newer one.
  function attachBindings(
    ws: WsHandle,
    conn: SidecarConnection,
    bindings: readonly SidecarAuthIdentity[],
    beforeRead?: ReadonlyMap<string, SidecarAuthIdentity>,
  ): { attached: SidecarAuthIdentity[]; added: SidecarAuthIdentity[] } {
    const beforeTransfer = new Map(conn.bindings);
    const unchangedDuringRead = (id: string) =>
      beforeRead === undefined || beforeRead.get(id) === conn.bindings.get(id);
    const observed = bindings.filter((binding) =>
      unchangedDuringRead(binding.allocationId),
    );
    fenceCleanupBindings(observed);
    const current = observed.filter(isFencedAsCurrent);
    for (const binding of observed) {
      if (!current.includes(binding)) {
        logger.warn`Sidecar ${conn.sidecarId} skipped ${binding.kind} ${binding.allocationId} generation ${String(binding.generation)}: it is not fenced as current`;
      }
    }
    for (const [allocationId, held] of [...conn.bindings]) {
      if (!unchangedDuringRead(allocationId)) continue;
      const observed = bindings.find(
        (binding) => binding.allocationId === allocationId,
      );
      if (observed !== undefined && observed.generation < held.generation)
        continue;
      const next = current.find(
        (binding) => binding.allocationId === allocationId,
      );
      if (next === undefined || next.generation !== held.generation) {
        detachBinding(ws, allocationId, "Its binding is no longer current", {
          undeploy: next?.kind !== "cleanup",
        });
      }
    }
    const added: SidecarAuthIdentity[] = [];
    for (const binding of current) {
      const elsewhere = allocatedConnections.get(binding.allocationId);
      if (elsewhere !== undefined && elsewhere.ws !== ws) {
        detachBinding(
          elsewhere.ws,
          binding.allocationId,
          `It moved to sidecar ${conn.sidecarId}`,
          { undeploy: true },
        );
      }
      const held = conn.bindings.get(binding.allocationId);
      const unchanged =
        held?.generation === binding.generation && held.kind === binding.kind;
      const previous = beforeTransfer.get(binding.allocationId);
      if (
        previous?.generation !== binding.generation ||
        previous.kind !== binding.kind
      )
        added.push(binding);
      if (
        unchanged &&
        allocatedConnections.get(binding.allocationId)?.ws === ws
      )
        continue;
      conn.bindings.set(binding.allocationId, binding);
      allocatedConnections.set(binding.allocationId, { ws, identity: binding });
    }
    return { attached: [...conn.bindings.values()], added };
  }

  // Remove one binding from its connection: drop its routes and in-flight
  // work and report the lost routes. Unless cleanup owns removal, also tell the
  // sidecar to undeploy it. The socket stays open when nothing is left: whether
  // an idle sidecar keeps running is its provisioner's decision.
  function detachBinding(
    ws: WsHandle,
    allocationId: string,
    reason: string,
    { undeploy }: { undeploy: boolean },
  ): void {
    const conn = connections.get(ws);
    const binding = conn?.bindings.get(allocationId);
    if (conn === undefined || binding === undefined) return;
    conn.bindings.delete(allocationId);
    const allocated: { allocationId: string; generation: number }[] = [];
    if (allocatedConnections.get(allocationId)?.ws === ws) {
      allocatedConnections.delete(allocationId);
      if (binding.kind === "allocated") {
        allocated.push({ allocationId, generation: binding.generation });
      }
    }
    const addresses = [...conn.workflowAddresses].flatMap(([address, owner]) =>
      owner === allocationId ? [address] : [],
    );
    for (const address of addresses) {
      conn.workflowAddresses.delete(address);
      if (addressIndex.get(address) === ws) {
        addressIndex.delete(address);
        connectorStates.delete(address);
        retainPendingMailForAddress(address);
      }
      workflowRunPackReceiver.cancelByAgent(address);
    }
    const deploymentAddress =
      binding.kind !== "probe" ? binding.workflowRunAddress : undefined;
    // A transfer to a cleanup binding keeps the physical generation's proof
    // until retirement; other detachments discard the obsolete entry.
    if (undeploy && deploymentAddress !== undefined) {
      const retained = connectionRetention.get(ws);
      const proof = retained?.get(deploymentAddress);
      if (proof !== undefined && proof.generation <= binding.generation)
        retained?.delete(deploymentAddress);
    }
    // An own-repository transfer needs no route, so the loop above can miss
    // it.
    if (deploymentAddress !== undefined)
      workflowRunPackReceiver.cancelByAgent(deploymentAddress);
    const error = `${binding.kind === "probe" ? "Probe" : "Allocation"} ${allocationId} left sidecar ${conn.sidecarId}: ${reason}`;
    const released = new Set(addresses);
    if (deploymentAddress !== undefined) released.add(deploymentAddress);
    pendingRequests.rejectForWs(ws, (entry) => released.has(entry.meta), error);
    pendingDeploys.rejectForWs(ws, (entry) => released.has(entry.key), error);
    pendingPacks.rejectForWs(
      ws,
      (entry) => released.has(entry.meta.agentAddress),
      error,
    );
    pendingUndeploys.rejectForWs(ws, (entry) => released.has(entry.key), error);
    pendingProbes.rejectForWs(
      ws,
      (entry) => entry.meta === allocationId,
      error,
    );
    pendingWorkflowControls.rejectForWs(
      ws,
      (entry) => entry.meta.allocationId === allocationId,
      error,
    );
    // The Hub cannot tell whether the sidecar still holds the deployment: a
    // deploy that timed out or failed has already dropped its route and
    // pending entry, yet the sidecar may have installed it. The undeploy
    // names this generation, so it never removes a newer one, and a sidecar
    // that does not hold it acknowledges it anyway.
    if (
      undeploy &&
      deploymentAddress !== undefined &&
      binding.kind === "allocated"
    ) {
      sendUndeploy(
        conn,
        { address: deploymentAddress, generation: binding.generation },
        reason,
        { waitable: true },
      );
    }
    recordLostAllocatedBindings(allocated);
    if (addresses.length > 0 || allocated.length > 0) {
      events.emit("sidecar.disconnect", {
        ownedAddresses: addresses,
        allocated,
      });
    }
  }

  function recordLostAllocatedBindings(
    allocated: readonly { allocationId: string; generation: number }[],
  ): void {
    if (allocated.length === 0) return;
    const at = now();
    for (const { allocationId, generation } of allocated)
      lostAllocatedBindings.set(allocationId, { generation, at });
  }

  function notConnectedSince(target: AllocatedSidecarTarget): Date {
    const lost = lostAllocatedBindings.get(target.allocationId);
    if (lost?.generation !== target.generation || lost.at <= createdAt)
      return createdAt;
    return lost.at;
  }

  // Nothing a retired sidecar reports is the Hub's any more, yet it may still
  // run some of it, and none of its handshakes gets further than this.
  function undeployRetired(
    ws: WsHandle,
    sidecarId: string,
    incarnations: readonly HostedIncarnation[],
  ): void {
    const retired = {
      sidecarId,
      undeploying: new Map<string, UndeployInFlight>(),
      send(frame: HubFrame) {
        ws.send(JSON.stringify(frame));
      },
    };
    for (const incarnation of incarnations)
      sendUndeploy(retired, incarnation, "The sidecar's identity is retired", {
        waitable: false,
      });
  }

  // Only a later deploy of the address on this connection waits on the
  // answer, bounded by the request timeout. What the sidecar still sends for
  // the incarnation names its generation and is dropped, and an incarnation
  // still held after an undeploy lost with its connection is in the sidecar's
  // next `hello`. Orphans are undeployed again; cleanup bindings leave removal
  // to the reconciler's retry policy. An undeploy no deploy can wait on,
  // such as one of an address the sidecar reports but no binding of it
  // deploys, is not kept, so a sidecar cannot make the Hub keep any number of
  // them.
  function sendUndeploy(
    conn: Pick<SidecarConnection, "sidecarId" | "send" | "undeploying">,
    incarnation: { address: string; generation: number },
    reason: string,
    { waitable }: { waitable: boolean },
  ): void {
    const requestId = nextRequestId();
    try {
      conn.send({
        type: "agent.undeploy",
        requestId,
        agentAddress: incarnation.address,
        generation: incarnation.generation,
        reason,
      });
    } catch (err) {
      logger.warn`Failed to ask sidecar ${conn.sidecarId} to undeploy ${incarnation.address} generation ${String(incarnation.generation)}: ${err instanceof Error ? err.message : String(err)}`;
      return;
    }
    if (waitable) noteUndeploying(conn, incarnation.address, requestId);
  }

  function noteUndeploying(
    conn: Pick<SidecarConnection, "undeploying">,
    agentAddress: string,
    requestId: string,
  ): void {
    const inFlight = conn.undeploying.get(agentAddress);
    if (inFlight !== undefined) {
      // The sidecar answers an address's undeploys in the order it got them,
      // so whoever waits on the earlier one waits for this later one.
      inFlight.requestId = requestId;
      return;
    }
    let settle = (): void => undefined;
    const answered = new Promise<void>((resolve) => {
      settle = resolve;
    });
    conn.undeploying.set(agentAddress, { requestId, answered, settle });
  }

  // Settled behind the frames the sidecar sent before its answer, so all the
  // removed copy still sent is handled, and dropped, before a deploy waiting
  // on the answer routes the address again.
  function settleUndeploy(
    ws: WsHandle,
    frame: { agentAddress: string; requestId: string },
  ): void {
    void enqueueOnConnection(ws, async () => {
      const conn = connections.get(ws);
      const inFlight = conn?.undeploying.get(frame.agentAddress);
      if (conn === undefined || inFlight?.requestId !== frame.requestId) {
        return;
      }
      conn.undeploying.delete(frame.agentAddress);
      inFlight.settle();
    });
  }

  // Resolves once no undeploy of `agentAddress` is unanswered on `conn`. Fails
  // when the answer takes longer than a request may, or the caller aborts.
  async function undeployAnswered(
    conn: SidecarConnection,
    agentAddress: string,
    signal?: AbortSignal,
  ): Promise<void> {
    const inFlight = conn.undeploying.get(agentAddress);
    if (inFlight === undefined) return;
    let timer: ReturnType<typeof setTimeout> | undefined;
    let onAbort = (): void => undefined;
    try {
      await Promise.race([
        inFlight.answered,
        new Promise<never>((_, reject) => {
          timer = setTimeout(() => {
            reject(
              new Error(
                `${agentAddress} is still being undeployed on sidecar ${conn.sidecarId} after ${String(requestTimeoutMs)}ms`,
              ),
            );
          }, requestTimeoutMs);
          onAbort = () => {
            reject(
              signal?.reason instanceof Error
                ? signal.reason
                : new Error("The deploy was aborted"),
            );
          };
          signal?.addEventListener("abort", onAbort, { once: true });
        }),
      ]);
    } finally {
      clearTimeout(timer);
      signal?.removeEventListener("abort", onAbort);
    }
  }

  async function announceAttached(
    ws: WsHandle,
    bindings: readonly SidecarAuthIdentity[],
  ): Promise<void> {
    for (const binding of bindings) {
      await notifyAllocationWaiters(binding.allocationId);
      // The socket can close or the binding move on while the waiters are
      // notified, and a connected event after its disconnect would wake the
      // allocation as if its sidecar were back.
      const attached = allocatedConnections.get(binding.allocationId);
      if (
        attached?.ws !== ws ||
        attached.identity.generation !== binding.generation
      )
        continue;
      if (binding.kind !== "probe") {
        events.emit("sidecar.allocated.connected", {
          allocationId: binding.allocationId,
          generation: binding.generation,
        });
      }
    }
  }

  // What a registering sidecar hosts: the bindings current for it, the
  // reported incarnations that take their route back, stopped copies kept
  // for inspection, live copies kept under retention, and reported copies
  // the Hub does not keep. Null once registration has been rejected and its
  // socket closed.
  async function readHostedWork(
    ws: WsHandle,
    sidecarId: string,
    existing: SidecarConnection | undefined,
    incarnations: readonly HostedIncarnation[],
  ): Promise<{
    bindings: SidecarAuthIdentity[];
    reclaimed: Map<string, Extract<SidecarAuthIdentity, { kind: "allocated" }>>;
    retained: Map<string, Extract<SidecarAuthIdentity, { kind: "allocated" }>>;
    unkept: HostedIncarnation[];
    stopOnly: Set<string>;
    failed: {
      binding: Extract<SidecarAuthIdentity, { kind: "allocated" }>;
      error: string;
    }[];
    refTips: Map<string, WorkflowRunRefTips>;
  } | null> {
    let bindings: SidecarAuthIdentity[];
    try {
      const resolved = await resolveSidecarBindings(sidecarId);
      const current = await Promise.all(
        resolved.map((binding) =>
          validateSidecarIdentity(binding, "registration"),
        ),
      );
      bindings = resolved.filter((_, index) => current[index]);
      fenceCleanupBindings(bindings);
    } catch (err) {
      logger.error`Rejected registration from sidecar ${sidecarId}: cannot resolve what it hosts: ${err instanceof Error ? err.message : String(err)}`;
      handleClose(ws);
      ws.close();
      return null;
    }
    // A reported incarnation takes its route back only when it is live, it is
    // the generation of a binding current for this sidecar, that deployment's
    // first deploy has completed, and its run has not ended. A stopped one of
    // a current binding, and a live one whose run ended, stay
    // unrouted, their local state kept for inspection until the Hub releases
    // the deployment; one that stopped on its own is noted, and the reconciler
    // fails its deployment. A cleanup binding leaves removal to allocation
    // reconciliation. Every other one is undeployed: an earlier
    // generation, a live one of a still-live run whose sidecar already reported
    // it stopped, a deployment
    // that left this sidecar while it was disconnected, one still deploying or
    // tearing down, or one whose deploy is still uncertain. The reconciler
    // fails a deployment whose current generation the sidecar no longer
    // reports.
    const reclaimed = new Map<
      string,
      Extract<SidecarAuthIdentity, { kind: "allocated" }>
    >();
    const retained = new Map<
      string,
      Extract<SidecarAuthIdentity, { kind: "allocated" }>
    >();
    const stopOnly = new Set<string>();
    const unkept: HostedIncarnation[] = [];
    const failed: {
      binding: Extract<SidecarAuthIdentity, { kind: "allocated" }>;
      error: string;
    }[] = [];
    const refTips = new Map<string, WorkflowRunRefTips>();
    // `welcome` tells the sidecar where the history of each incarnation the
    // Hub keeps stands, so the sidecar sends each branch from there. Durable
    // reads are unnecessary here because a crash that loses an unsynced tip
    // also drops this connection, and one whose tips cannot be read gets none.
    async function readKeptTips(address: string): Promise<WorkflowRunRefTips> {
      if (lookups.readWorkflowRunRefTips === undefined) return {};
      try {
        return await lookups.readWorkflowRunRefTips(address, {
          durable: false,
        });
      } catch (cause) {
        logger.warn`Cannot read the history tips of ${address} for sidecar ${sidecarId}, so it sends that history whole: ${cause instanceof Error ? cause.message : String(cause)}`;
        return {};
      }
    }
    async function readIncarnation(incarnation: HostedIncarnation) {
      const address = incarnation.address;
      const binding = bindings.find(
        (candidate) =>
          candidate.kind === "allocated" &&
          candidate.workflowRunAddress === address &&
          candidate.generation === incarnation.generation,
      );
      if (
        binding?.kind !== "allocated" ||
        (incarnation.state !== "live" && incarnation.state !== "stopped")
      ) {
        return { incarnation, kind: "unkept" } as const;
      }
      if (incarnation.state === "stopped") {
        return {
          incarnation,
          binding,
          kind: "stopped",
          tips: await readKeptTips(address),
        } as const;
      }
      const reportedStopped =
        reportedStops.get(binding.allocationId)?.generation ===
        binding.generation;
      const alreadyRouted =
        existing?.workflowAddresses.get(address) === binding.allocationId &&
        existing.bindings.get(binding.allocationId)?.generation ===
          binding.generation &&
        addressIndex.get(address) === ws;
      try {
        if (
          !reportedStopped &&
          (alreadyRouted || (await validateSidecarIdentity(binding, "reclaim")))
        )
          return {
            incarnation,
            binding,
            kind: "reclaimed",
            tips: await readKeptTips(address),
          } as const;
        if (await validateSidecarIdentity(binding, "retention-transition")) {
          const retain = await validateSidecarIdentity(binding, "retention");
          return {
            incarnation,
            binding,
            kind: retain ? "retained" : "stop-only",
            tips: await readKeptTips(address),
          } as const;
        }
        return { incarnation, kind: "unkept" } as const;
      } catch (err) {
        logger.error`Rejected registration from sidecar ${sidecarId}: cannot validate reported ${address} generation ${String(incarnation.generation)}: ${err instanceof Error ? err.message : String(err)}`;
        throw err;
      }
    }
    // Each validation reads the database. Bound the fan-out while avoiding a
    // serial round trip for every deployment before the welcome deadline.
    // Apply results in inventory order; no routes are published until every
    // batch succeeds and handleRegistration rechecks the connection/fences.
    try {
      for (
        let offset = 0;
        offset < incarnations.length;
        offset += INCARNATION_VALIDATION_CONCURRENCY
      ) {
        const results = await Promise.all(
          incarnations
            .slice(offset, offset + INCARNATION_VALIDATION_CONCURRENCY)
            .map(readIncarnation),
        );
        for (const result of results) {
          const { incarnation } = result;
          if (result.kind !== "unkept")
            refTips.set(incarnation.address, result.tips);
          switch (result.kind) {
            case "reclaimed":
              reclaimed.set(incarnation.address, result.binding);
              break;
            case "retained":
            case "stop-only":
              retained.set(incarnation.address, result.binding);
              if (result.kind === "stop-only")
                stopOnly.add(incarnation.address);
              break;
            case "stopped":
              retained.set(incarnation.address, result.binding);
              if (incarnation.error !== undefined)
                failed.push({
                  binding: result.binding,
                  error: incarnation.error,
                });
              break;
            case "unkept":
              unkept.push(incarnation);
              break;
          }
        }
      }
    } catch {
      handleClose(ws);
      ws.close();
      return null;
    }
    return {
      bindings,
      reclaimed,
      retained,
      unkept,
      failed,
      stopOnly,
      refTips,
    };
  }

  async function handleRegistration(
    ws: WsHandle,
    sidecarId: string,
    incarnations: readonly HostedIncarnation[],
    cachedSenderAddresses: string[],
    capacity: SidecarCapacity,
  ): Promise<void> {
    const existing = connections.get(ws);
    if (existing !== undefined && existing.sidecarId !== sidecarId) {
      logger.warn`Rejected sidecar ${sidecarId}: socket is registered as sidecar ${existing.sidecarId}`;
      handleClose(ws);
      ws.close();
      return;
    }

    if (closedSockets.has(ws)) return;

    // Claim the sidecar before reading what it hosts. A sync for it queues
    // behind this registration from here on, and a sync that ran earlier
    // followed a placement this read sees, so work placed on the sidecar
    // while it connects is attached either way. The claim ends with the read:
    // the takeover below runs without yielding, or the registration stops.
    sidecarClaims.set(sidecarId, ws);
    let hosted: Awaited<ReturnType<typeof readHostedWork>>;
    let claimHeld: boolean;
    try {
      hosted = await readHostedWork(ws, sidecarId, existing, incarnations);
    } finally {
      claimHeld = sidecarClaims.get(sidecarId) === ws;
      if (claimHeld) sidecarClaims.delete(sidecarId);
    }
    if (hosted === null) return;
    if (!claimHeld) {
      logger.info`Dropping a registration of sidecar ${sidecarId}: its socket closed, or a newer handshake took the sidecar over`;
      // A socket already serving the sidecar keeps serving until that
      // handshake takes its bindings over.
      if (existing === undefined) {
        handleClose(ws);
        ws.close();
      }
      return;
    }
    const { reclaimed, retained, unkept, failed, stopOnly, refTips } = hosted;
    // A release can commit while the hello reads other deployments. Carry its
    // cleanup binding into welcome so later stop reports still have an owner.
    const bindings = hosted.bindings.map((binding) => {
      if (binding.kind === "probe") return binding;
      const fence = getCleanupFence(binding);
      if (fence !== undefined) {
        return {
          ...binding,
          kind: "cleanup" as const,
          generation: fence.generation,
        };
      }
      return binding;
    });

    // A sidecar reconnecting on a new socket takes its bindings along. Move
    // them off the previous socket first so its close reports only the
    // bindings that did not follow.
    const previous = sidecarSockets.get(sidecarId);
    if (previous !== undefined && previous !== ws) {
      for (const binding of bindings.filter(isFencedAsCurrent)) {
        if (allocatedConnections.get(binding.allocationId)?.ws === previous)
          allocatedConnections.delete(binding.allocationId);
      }
      handleClose(previous);
      previous.close();
    }

    const conn: SidecarConnection = existing ?? {
      sidecarId,
      capacity,
      bindings: new Map(),
      workflowAddresses: new Map(),
      unansweredDeploys: new Map(),
      undeploying: new Map(),
      send(frame: HubFrame) {
        ws.send(JSON.stringify(frame));
      },
    };
    conn.capacity = capacity;
    connections.set(ws, conn);
    sidecarSockets.set(sidecarId, ws);

    const deployable = new Set(
      bindings.flatMap((binding) =>
        binding.kind === "allocated" ? [binding.workflowRunAddress] : [],
      ),
    );
    for (const incarnation of unkept) {
      // The reconciler owns the acknowledged teardown for this release fence.
      if (
        bindings.some(
          (binding) =>
            binding.kind !== "probe" &&
            binding.workflowRunAddress === incarnation.address &&
            getCleanupFence({
              allocationId: binding.allocationId,
              generation: incarnation.generation,
              sidecarId,
            }) !== undefined,
        )
      )
        continue;
      logger.warn`Sidecar ${sidecarId} reported ${incarnation.address} generation ${String(incarnation.generation)} ${incarnation.state}, which the Hub does not keep there; asking it to undeploy`;
      sendUndeploy(
        conn,
        incarnation,
        "The Hub does not keep this incarnation on this sidecar",
        { waitable: deployable.has(incarnation.address) },
      );
    }
    const { attached, added } = attachBindings(ws, conn, bindings);
    const retention = new Map<
      string,
      { generation: number; retention: DeploymentRetention }
    >();
    for (const incarnation of incarnations) {
      if (incarnation.retention === undefined) continue;
      const binding = attached.find(
        (candidate) =>
          candidate.kind !== "probe" &&
          candidate.workflowRunAddress === incarnation.address &&
          (candidate.kind === "cleanup"
            ? candidate.generation >= incarnation.generation
            : candidate.generation === incarnation.generation),
      );
      if (binding !== undefined)
        retention.set(incarnation.address, {
          generation: incarnation.generation,
          retention: incarnation.retention,
        });
    }
    connectionRetention.set(ws, retention);
    for (const { binding, error } of failed) {
      if (
        conn.bindings.get(binding.allocationId)?.generation ===
        binding.generation
      )
        noteReportedStop(binding, error);
    }
    const newlyRoutedAddresses = new Set<string>();
    const routed: { address: string; generation: number }[] = [];
    const keptTips = new Map<string, WorkflowRunRefTips>();
    const keepTips = (address: string) => {
      const tips = refTips.get(address);
      if (tips !== undefined) keptTips.set(address, tips);
    };
    // A copy the current cleanup fence owns gets no tips, so it pushes
    // nothing: the Hub takes no pack and no stop report from a cleanup
    // binding. Neither does a copy of a stale generation, which is undeployed.
    for (const [address, binding] of reclaimed) {
      if (getCleanupFence(binding) !== undefined) continue;
      if (
        conn.bindings.get(binding.allocationId)?.generation !==
        binding.generation
      ) {
        sendUndeploy(
          conn,
          { address, generation: binding.generation },
          "The deployment is not current on this sidecar",
          { waitable: true },
        );
        continue;
      }
      if (addressIndex.get(address) !== ws) newlyRoutedAddresses.add(address);
      conn.workflowAddresses.set(address, binding.allocationId);
      addressIndex.set(address, ws);
      routed.push({ address, generation: binding.generation });
      keepTips(address);
    }
    // Remove stale retained copies unless the current cleanup fence owns them.
    for (const [address, binding] of retained) {
      if (getCleanupFence(binding) !== undefined) continue;
      if (
        conn.bindings.get(binding.allocationId)?.generation !==
        binding.generation
      ) {
        sendUndeploy(
          conn,
          { address, generation: binding.generation },
          "The deployment is not current on this sidecar",
          { waitable: true },
        );
        continue;
      }
      keepTips(address);
    }
    // Routing is settled, so the sidecar can stop holding back what must be
    // delivered and re-drive what it owes each routed incarnation, from where
    // the Hub's history of each stands.
    conn.send({
      type: "welcome",
      routed,
      refTips: Object.fromEntries(keptTips),
    });
    welcomedSockets.add(ws);
    notifySidecarInventory(sidecarId);
    // Only incarnations this connection routes report standby, not one being
    // cleaned up or of a stale generation.
    const routedAddresses = new Set(routed.map(({ address }) => address));
    for (const incarnation of incarnations) {
      const binding = reclaimed.get(incarnation.address);
      if (binding === undefined || !routedAddresses.has(incarnation.address))
        continue;
      events.emit("deployment.standby", {
        allocationId: binding.allocationId,
        generation: binding.generation,
        inStandby: incarnation.inStandby === true,
      });
    }
    // Live retained copies were validated in readHostedWork's bounded batches.
    // Stop them without repeating those queries or awaiting acknowledgements
    // inside the hello handler that must finish before processing the replies.
    for (const incarnation of incarnations) {
      if (incarnation.state !== "live") continue;
      const validated = retained.get(incarnation.address);
      if (validated === undefined) continue;
      const binding = conn.bindings.get(validated.allocationId);
      if (
        binding?.kind !== "allocated" ||
        binding.generation !== validated.generation ||
        !isFencedAsCurrent(binding) ||
        connections.get(ws) !== conn
      )
        continue;
      const target = {
        allocationId: binding.allocationId,
        generation: binding.generation,
      };
      const stopping = stopOnly.has(incarnation.address);
      const request = stopping
        ? sendWorkflowControlOnConnection(
            { ws, conn, binding },
            target,
            {
              runId: binding.anchorRunId,
              agentAddress: binding.workflowRunAddress,
              action: "stop",
              reason: "The deployment's retention period ended",
            },
            requestTimeoutMs,
            { terminal: true },
          )
        : retainOnConnection({ ws, conn, binding }, target, requestTimeoutMs);
      void request.catch((cause: unknown) => {
        logger.warn`${stopping ? "Stop" : "Retention"} remains unconfirmed after reconnect for ${binding.allocationId}: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    }
    if (attached.length === 0)
      logger.info`Provisioned sidecar ${sidecarId} registered hosting nothing`;
    else
      logger.info`Provisioned sidecar ${sidecarId} registered for ${attached.map((binding) => `${binding.kind} ${binding.allocationId} generation ${String(binding.generation)}`).join(", ")}`;
    // Replay can wait on database admission without delaying connection readiness.
    // Newly attached cleanup bindings can wake pending attempts. Repeated
    // hellos on this socket must not bypass the normal retry backoff.
    await announceAttached(
      ws,
      attached.filter(
        (binding) => binding.kind !== "cleanup" || added.includes(binding),
      ),
    );
    if (connections.get(ws) !== conn) return;
    for (const address of newlyRoutedAddresses) {
      await redeliverPendingMail(address, conn);
    }
    // Reconcile a reconnecting deployment's credentials, closing the offline
    // window: a credential revoked, deleted, or rotated while the sidecar was
    // disconnected is applied to the child now. Fire-and-forget so
    // registration is not blocked; the lookup no-ops for a run that persisted
    // no credential refs.
    const resyncCredentials = lookups.resyncCredentials;
    if (resyncCredentials !== undefined) {
      for (const address of newlyRoutedAddresses) {
        if (!isRunAddress(address)) continue;
        resyncCredentials(address);
      }
    }
    // Send each reconnecting deployment its committed grants, closing the same
    // window for grant rows: a grant change made while the sidecar was
    // disconnected reaches the running child now, not at its next signal or
    // trigger. Fire-and-forget so registration is not blocked.
    for (const address of newlyRoutedAddresses) {
      if (!isRunAddress(address)) continue;
      void sendRunGrants(address).catch((cause: unknown) => {
        logger.warn`Reconnect grants send to ${address} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
      });
    }
    // Reconcile the sidecar's cached sender keys, closing the offline window: a
    // user-principal key that rotated while the sidecar was disconnected is
    // re-resolved and re-pushed, and a sender whose principal was DELETED while
    // the sidecar was disconnected is evicted, so the recipient stops verifying
    // either against a key the hub no longer vouches for. Only allocated
    // sidecars host a sender cache worth reconciling. Resolve and push
    // SEQUENTIALLY in one detached task: registration is never blocked, and a
    // large cache cannot fan out into one concurrent DB query per reported
    // sender on every reconnect.
    const resolveSenderKeyStrict = lookups.resolveSenderKeyStrict;
    if (
      allocationBindings(conn).length > 0 &&
      resolveSenderKeyStrict !== undefined
    ) {
      const rotatableSenders = new Set(cachedSenderAddresses);
      // Resolve-don't-trust applied to input SIZE: bound the reported set before
      // acting on it. Run addresses count toward the cap by design -- the
      // isRunAddress skip below is inside the loop, so the iteration, and thus
      // the DB resolves, can never exceed the cap regardless of the run/non-run
      // mix. Over the cap, reconcile the first MAX_RESYNC_SENDER_ADDRESSES and
      // log the overflow so a misbehaving sidecar is detectable.
      let sendersToResync = [...rotatableSenders];
      if (sendersToResync.length > MAX_RESYNC_SENDER_ADDRESSES) {
        logger.warn`Sidecar ${conn.sidecarId} reported ${String(sendersToResync.length)} cached sender addresses, over the ${String(MAX_RESYNC_SENDER_ADDRESSES)} resync cap; reconciling the first ${String(MAX_RESYNC_SENDER_ADDRESSES)} and ignoring the rest`;
        sendersToResync = sendersToResync.slice(0, MAX_RESYNC_SENDER_ADDRESSES);
      }
      void (async () => {
        for (const address of sendersToResync) {
          // The sidecar already reports only non-run senders, but do not trust
          // the report: a run sender's key reaches a receiver with that run's
          // next mail, on its grants barrier, and is never refreshed or
          // evicted here, so skip it here too rather than couple correctness
          // to the sidecar's filter.
          if (isRunAddress(address)) continue;
          // Tri-state, deleted-vs-fault distinguished by the STRICT resolver:
          //   - resolves to a key -> refresh the sidecar's cached key;
          //   - CONFIRMED null (no matching principal = a deleted sender) ->
          //     evict it;
          //   - THROWS (fault: ambiguous address, keyless-principal invariant
          //     break, DB error) -> keep the stale key, evict nothing.
          // Never evicting on a fault is the load-bearing property: dropping a
          // live key on a transient DB fault would be worse than doing nothing.
          // Only the resolve is guarded here; conn.send stays outside so a
          // socket-gone throw propagates to the outer catch and stops the loop.
          let publicKey: string | null;
          try {
            publicKey = await resolveSenderKeyStrict(address);
          } catch (cause) {
            const message =
              cause instanceof Error ? cause.message : String(cause);
            logger.error`Keeping the stale cached key for ${address}: resolving it faulted (a fault, not a deleted sender): ${message}`;
            continue;
          }
          if (publicKey !== null) {
            conn.send({ type: "sender.key.refresh", address, publicKey });
          } else {
            conn.send({ type: "sender.key.evict", address });
          }
        }
      })().catch((cause) => {
        // The per-address resolve is guarded above, so the only throw reaching
        // here is conn.send (JSON.stringify + the socket write) once the sidecar
        // is gone. That means the connection left, so stop -- the remaining
        // sends would fail the same way.
        const message = cause instanceof Error ? cause.message : String(cause);
        logger.warn`Sender-key resync for sidecar ${conn.sidecarId} stopped: ${message}`;
      });
    }
  }

  // The socket a sync for the sidecar runs on: the one registering it while
  // a handshake holds its claim, otherwise the one it is connected on.
  function syncTarget(sidecarId: string): WsHandle | undefined {
    return sidecarClaims.get(sidecarId) ?? sidecarSockets.get(sidecarId);
  }

  async function syncSidecar(
    sidecarId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    const ws = syncTarget(sidecarId);
    if (ws === undefined) return;
    await enqueueOnConnection(ws, async () => {
      signal?.throwIfAborted();
      // The registration this queued behind may have been rejected, leaving
      // the sidecar on its previous socket, or superseded.
      if (syncTarget(sidecarId) !== ws) {
        redirectSync(sidecarId, signal);
        return;
      }
      const conn = connections.get(ws);
      if (conn === undefined) return;
      const before = new Map(conn.bindings);
      const bindings = await resolveSidecarBindings(sidecarId);
      signal?.throwIfAborted();
      if (syncTarget(sidecarId) !== ws) {
        redirectSync(sidecarId, signal);
        return;
      }
      if (connections.get(ws) !== conn) return;
      // A snapshot must not undo a fence or retirement published during its read.
      const { added } = attachBindings(ws, conn, bindings, before);
      await announceAttached(ws, added);
    });
  }

  // Not awaited: the socket the sync moves to may have work queued behind the
  // one that redirects it.
  function redirectSync(sidecarId: string, signal?: AbortSignal): void {
    syncSidecar(sidecarId, signal).catch((err: unknown) => {
      if (signal?.aborted) return;
      logger.warn`Failed to sync the bindings of sidecar ${sidecarId}: ${err instanceof Error ? err.message : String(err)}`;
    });
  }

  // Park a pre-ack sender's mail synchronously and return its entry. Registering
  // the entry BEFORE the caller awaits `resolveSenderKey` is the interlock that
  // guarantees a settle landing during the resolve has an entry to find: the
  // event loop is single-threaded, so no settle can interleave between this
  // synchronous registration and the caller's first await.
  function parkDeferredSenderMail(
    authenticatedSender: string,
    rawMessage: string,
    recipients: string[],
  ): DeferredSenderMailEntry {
    let parked = deferredSenderMail.get(authenticatedSender);
    if (parked === undefined) {
      parked = new Set();
      deferredSenderMail.set(authenticatedSender, parked);
    }
    const entry: DeferredSenderMailEntry = {
      authenticatedSender,
      rawMessage,
      recipients,
      timer: setTimeout(() => {
        // TTL backstop for the case where a settle never arrives (the sender's
        // deploy never acked and never failed loudly). Claim the entry and
        // surface it as undelivered so the mail is not held forever.
        if (!claimDeferredSenderEntry(entry)) return;
        events.emit("mail.outbound.undelivered", {
          rawMessage: entry.rawMessage,
          recipients: entry.recipients,
        });
        logger.warn`Dropping mail from ${entry.authenticatedSender}: its sender key was not recorded before the deferred-mail TTL expired`;
      }, mailHoldTTLMs),
    };
    parked.add(entry);
    return entry;
  }

  // Remove one parked entry by identity, clearing its TTL timer. Returns whether
  // THIS call removed it. The inline-deliver path, a settle, and the TTL all
  // race to claim the same entry; only the claimer acts on it, so a claim that
  // finds nothing (already claimed) is a no-op. This is the idempotent
  // remove-by-key that keeps a settle and the inline non-null branch from both
  // delivering the same message.
  function claimDeferredSenderEntry(entry: DeferredSenderMailEntry): boolean {
    const parked = deferredSenderMail.get(entry.authenticatedSender);
    if (parked === undefined) return false;
    const claimed = parked.delete(entry);
    if (!claimed) return false;
    clearTimeout(entry.timer);
    if (parked.size === 0) deferredSenderMail.delete(entry.authenticatedSender);
    return true;
  }

  // Claim every entry parked for a sender, clearing their TTL timers. A later
  // settle or TTL for the same sender then finds nothing.
  function claimAllDeferredSenderMail(
    authenticatedSender: string,
  ): DeferredSenderMailEntry[] {
    const parked = deferredSenderMail.get(authenticatedSender);
    if (parked === undefined) return [];
    deferredSenderMail.delete(authenticatedSender);
    const entries = [...parked];
    for (const entry of entries) clearTimeout(entry.timer);
    return entries;
  }

  function drainDeferredSenderMail(
    authenticatedSender: string,
    reason: string,
  ): void {
    const entries = claimAllDeferredSenderMail(authenticatedSender);
    if (entries.length === 0) return;
    for (const entry of entries) {
      events.emit("mail.outbound.undelivered", {
        rawMessage: entry.rawMessage,
        recipients: entry.recipients,
      });
    }
    logger.warn`Dropping ${String(entries.length)} deferred message(s) from ${authenticatedSender}: ${reason}`;
  }

  function noteSenderDeployStarted(
    address: string,
    attempt: AllocatedSenderDeployAttempt,
  ): void {
    if (allocatedKeyRecordInFlight.has(address)) {
      throw new Error(`Sender deployment ${address} has an unresolved attempt`);
    }
    allocatedKeyRecordInFlight.set(address, attempt);
  }

  function noteSenderDeploySettled(
    sender: AllocatedSidecarTarget | AllocatedSenderDeployAttempt,
    outcome: SenderDeploySettledOutcome,
  ): void {
    for (const [address, attempt] of [...allocatedKeyRecordInFlight]) {
      if (
        attempt.allocationId !== sender.allocationId ||
        attempt.generation !== sender.generation ||
        ("leaseId" in sender && attempt.leaseId !== sender.leaseId)
      ) {
        continue;
      }
      allocatedKeyRecordInFlight.delete(address);
      settleSenderMail(address, outcome);
    }
  }

  function parkDeferredRecipientResolutionMail(
    recipient: string,
    rawMessage: string,
    authenticatedSender: string,
    recordedSenderKey: string | null,
  ): DeferredRecipientResolutionMailEntry {
    let parked = deferredRecipientResolutionMail.get(recipient);
    if (parked === undefined) {
      parked = new Set();
      deferredRecipientResolutionMail.set(recipient, parked);
    }
    // The hold owns this recipient alone. Its settle, TTL, and drain report
    // `recipients`, and a recorded settle re-drives only that list.
    const entry: DeferredRecipientResolutionMailEntry = {
      recipient,
      authenticatedSender,
      rawMessage,
      recipients: [recipient],
      recordedSenderKey,
      inflight: true,
      wake: null,
      cancelTimer: null,
    };
    parked.add(entry);
    return entry;
  }

  function claimDeferredRecipientResolutionEntry(
    entry: DeferredRecipientResolutionMailEntry,
  ): boolean {
    const parked = deferredRecipientResolutionMail.get(entry.recipient);
    if (parked === undefined) return false;
    const claimed = parked.delete(entry);
    if (!claimed) return false;
    if (entry.cancelTimer !== null) {
      entry.cancelTimer();
      entry.cancelTimer = null;
    }
    if (parked.size === 0)
      deferredRecipientResolutionMail.delete(entry.recipient);
    return true;
  }

  function redriveRecipientResolutionMail(
    entry: DeferredRecipientResolutionMailEntry,
  ): void {
    // Re-drive with the sender key bound when this mail was accepted. The
    // recipient's recorded key authenticates the deployment, not the
    // sender, so it is not the fourth argument.
    void Promise.resolve()
      .then(() =>
        handleMailOutbound(
          entry.rawMessage,
          entry.authenticatedSender,
          entry.recipients,
          entry.recordedSenderKey,
        ),
      )
      .catch((err: unknown) => {
        logger.error`Re-driving deferred mail to ${entry.recipient} failed: ${err instanceof Error ? err.message : String(err)}`;
      });
  }

  function undeliverRecipientResolutionEntry(
    entry: DeferredRecipientResolutionMailEntry,
    reason: string,
  ): void {
    events.emit("mail.outbound.undelivered", {
      rawMessage: entry.rawMessage,
      recipients: entry.recipients,
    });
    logger.warn`Dropping mail to ${entry.recipient}: ${reason}`;
  }

  // The in-flight attempt is about to route. Drop the hold, including a
  // settle that arrived during the await, so that settle does not route too.
  function takeInFlightRecipientDelivery(
    entry: DeferredRecipientResolutionMailEntry,
  ): boolean {
    entry.inflight = false;
    entry.wake = null;
    return claimDeferredRecipientResolutionEntry(entry);
  }

  // The TTL starts once the attempt has finished parked. Arming it at
  // park time can claim the hold while materialize is still in flight,
  // which drops a recorded wake and supersedes a return that is ready
  // to route. A drain during that await detaches the entry; arming then
  // would leak a timer whose callback no-ops.
  function armRecipientResolutionTtl(
    entry: DeferredRecipientResolutionMailEntry,
  ): void {
    if (entry.cancelTimer !== null) return;
    const parked = deferredRecipientResolutionMail.get(entry.recipient);
    if (parked === undefined || !parked.has(entry)) return;
    entry.cancelTimer = scheduleTimeout(() => {
      if (!claimDeferredRecipientResolutionEntry(entry)) return;
      events.emit("mail.outbound.undelivered", {
        rawMessage: entry.rawMessage,
        recipients: entry.recipients,
      });
      logger.warn`Dropping mail to ${entry.recipient}: credential resolution was not recorded before the deferred-mail TTL expired`;
    }, mailHoldTTLMs);
  }

  // The in-flight attempt did not route. A settle that arrived during the
  // await owns the next step; otherwise the entry stays parked for a later
  // settle or the TTL.
  function finishParkedRecipientResolution(
    entry: DeferredRecipientResolutionMailEntry,
  ): void {
    entry.inflight = false;
    const wake = entry.wake;
    if (wake === null) {
      armRecipientResolutionTtl(entry);
      return;
    }
    if (!claimDeferredRecipientResolutionEntry(entry)) return;
    if ("failed" in wake) {
      undeliverRecipientResolutionEntry(
        entry,
        `recipient deploy failed: ${wake.failed}`,
      );
      return;
    }
    redriveRecipientResolutionMail(entry);
  }

  // A thrown attempt fails closed. Claim the hold so the TTL does not later
  // report the original recipient list as undelivered.
  function abandonInFlightRecipientResolution(
    entry: DeferredRecipientResolutionMailEntry,
  ): void {
    entry.inflight = false;
    entry.wake = null;
    claimDeferredRecipientResolutionEntry(entry);
  }

  function settleRecipientResolutionMail(
    address: string,
    outcome: SenderDeploySettledOutcome,
  ): void {
    // A failed attempt has not recorded resolution and does not prove a
    // later attempt will not. Claiming the hold drops mail the next
    // recorded settle can still deliver. The TTL undelivers if none does.
    if ("failed" in outcome) return;
    const parked = deferredRecipientResolutionMail.get(address);
    if (parked === undefined) return;
    const idle: DeferredRecipientResolutionMailEntry[] = [];
    for (const entry of parked) {
      if (entry.inflight) {
        entry.wake = outcome;
      } else {
        idle.push(entry);
      }
    }
    for (const entry of idle) {
      if (!claimDeferredRecipientResolutionEntry(entry)) continue;
      redriveRecipientResolutionMail(entry);
    }
  }

  function settleSenderMail(
    address: string,
    outcome: SenderDeploySettledOutcome,
  ): void {
    settleRecipientResolutionMail(address, outcome);
    if ("failed" in outcome) {
      drainDeferredSenderMail(
        address,
        `sender deploy failed: ${outcome.failed}`,
      );
      return;
    }
    for (const entry of claimAllDeferredSenderMail(address)) {
      // Re-drive delivery as its OWN task, off the settle's stack, so delivery
      // work never runs on the deploy-ack handler's stack. Carry the confirmed
      // key: another attempt may start before this task runs, and must not
      // capture this mail or change the key that authenticates it.
      void Promise.resolve()
        .then(() =>
          handleMailOutbound(
            entry.rawMessage,
            entry.authenticatedSender,
            entry.recipients,
            outcome.recorded,
          ),
        )
        .catch((err: unknown) => {
          logger.error`Re-driving deferred mail from ${entry.authenticatedSender} failed: ${err instanceof Error ? err.message : String(err)}`;
        });
    }
  }

  function senderIdentitiesFromKey(
    address: string,
    publicKey: string | null,
  ): RunGrantsFrame["senderIdentities"] {
    return publicKey !== null ? [{ address, publicKey }] : undefined;
  }

  // Resolve the co-delivered sender identities for a message, applying the
  // register-before-read interlock for a pre-ack run sender. Returns either
  // `deliver: true` with the resolved identities (undefined when there is no
  // resolvable key), or `deliver: false` when the message is parked and will be
  // driven later by a settle (`noteSenderDeploySettled`) or the TTL.
  async function resolveSenderIdentitiesOrPark(
    rawMessage: string,
    authenticatedSender: string,
    recipients: string[],
  ): Promise<
    | { deliver: true; senderIdentities: RunGrantsFrame["senderIdentities"] }
    | { deliver: false }
  > {
    const resolveSenderKey = lookups.resolveSenderKey;
    if (resolveSenderKey === undefined)
      return { deliver: true, senderIdentities: undefined };

    // The co-delivered key is consumed only by a run recipient caching it from the
    // run.grants frame. Purely external/federated mail never uses it and is never
    // locally verified, so resolve nothing and never park it.
    if (!recipients.some(isRunAddress))
      return { deliver: true, senderIdentities: undefined };

    // A stable-key (non-run) sender has no pre-ack window; resolve inline.
    if (!isRunAddress(authenticatedSender)) {
      const key = await resolveSenderKey(authenticatedSender);
      return {
        deliver: true,
        senderIdentities: senderIdentitiesFromKey(authenticatedSender, key),
      };
    }

    // Park a run sender ONLY while a key-record settle is guaranteed to arrive --
    // its allocated deploy attempt is open, and that attempt's completion or
    // failure settles it. Without one, a null resolve is a transient fault or a
    // genuine absence on an already-settled run: no settle is coming, so parking
    // would strand the mail to the TTL. Deliver on the normal path instead.
    if (!allocatedKeyRecordInFlight.has(authenticatedSender)) {
      const key = await resolveSenderKey(authenticatedSender);
      return {
        deliver: true,
        senderIdentities: senderIdentitiesFromKey(authenticatedSender, key),
      };
    }

    // Register-before-read: park a waiter entry synchronously (NO await) so a
    // settle that lands while we resolve below has an entry to find, THEN
    // resolve. The single-threaded event loop cannot interleave a settle between
    // this registration and the await.
    const entry = parkDeferredSenderMail(
      authenticatedSender,
      rawMessage,
      recipients,
    );
    const key = await resolveSenderKey(authenticatedSender);
    if (key === null) {
      // Not recorded yet. Leave the entry parked; a settle or the TTL drives it.
      return { deliver: false };
    }
    // The key was already recorded before we parked. Claim our entry and deliver
    // inline -- unless a concurrent settle already claimed it and is re-driving
    // this message, in which case claiming fails and we must NOT deliver again.
    if (!claimDeferredSenderEntry(entry)) {
      return { deliver: false };
    }
    return {
      deliver: true,
      senderIdentities: senderIdentitiesFromKey(authenticatedSender, key),
    };
  }

  async function handleMailOutbound(
    rawMessage: string,
    authenticatedSender: string,
    recipients: string[],
    // undefined resolves now. null is a finished resolve that found no
    // key, and a string is the key already bound for this message. null
    // and undefined are different: treating null as missing resolves again
    // and can co-deliver a key this message was not accepted under.
    recordedSenderKey?: string | null,
  ): Promise<void> {
    // A mail addressed to more than one workflow deployment would birth a
    // run per recipient from a single inbound mail. The stable runId
    // removed the Message-ID collision that originally forced this guard --
    // each recipient now derives its own per-deployment runId (its mail
    // address), so it is no longer a runId-collision guard. It stays a
    // deliberate one-workflow-recipient-per-mail restriction because the
    // fan-out is not verified end-to-end: per-recipient grants
    // materialization, consumed-tracking, and reply-addressing all assume a
    // single workflow recipient today. Lifting it means proving those three
    // hold per recipient, not just relaxing this check -- so fail loudly
    // rather than materialize a partial set. The guard only applies when a
    // materializer is wired -- absent one, no run is born from the mail, so
    // there is nothing to restrict.
    if (lookups.materializeMailTriggeredRunGrants !== undefined) {
      // A workflow recipient is one this hub owns: its address parses as a run
      // address. An external/federated address does not, and is not ours to
      // materialize a run for.
      const workflowRecipients = recipients.filter(isRunAddress);
      if (workflowRecipients.length > 1) {
        throw new Error(
          `mail addressed to multiple workflow-derived recipients (${workflowRecipients.join(", ")}); materializing a run for more than one workflow deployment from a single mail is unsupported`,
        );
      }
    }

    const messageId = await relayedMessageId(rawMessage, authenticatedSender);
    if (messageId === null) return;

    // The send check runs before anything holds or relays the mail: a parked
    // message whose sender never initializes is reported undelivered with its
    // recipients, and the host can relay that report. Both re-drives of a
    // parked message enter here again, so a grant revoked while the message
    // waited still refuses it.
    const permitted = await permittedRecipients(
      authenticatedSender,
      recipients,
    );
    if (permitted.length === 0) return;
    await routePermittedMail(
      rawMessage,
      messageId,
      authenticatedSender,
      permitted,
      recordedSenderKey,
    );
  }

  // The Message-ID of a relayed mail, or null when the hub refuses the mail
  // for it. A record written before the delivery key, or for a legacy
  // claim-check entry, holds a bare Message-ID where a sender-scoped record
  // holds a key, and dispatch settlement reads an id with the delivery-key
  // prefix in such a record as a key. A relayed Message-ID with the prefix
  // could then pass for another sender's key, so the hub refuses it.
  async function relayedMessageId(
    rawMessage: string,
    authenticatedSender: string,
  ): Promise<string | null> {
    const messageId = await deriveMessageId(base64Decode(rawMessage));
    if (!messageId.startsWith(DELIVERY_KEY_PREFIX)) return messageId;
    logger.warn`Refused mail from ${authenticatedSender}: its Message-ID ${messageId} starts with the reserved delivery-key prefix`;
    return null;
  }

  // The recipients of a relayed mail that its sender may send to. A refused
  // recipient is logged and dropped. With no authorizer wired, an unresolved
  // sender, or an authorizer fault, every recipient is refused.
  async function permittedRecipients(
    authenticatedSender: string,
    recipients: string[],
  ): Promise<string[]> {
    const authorize = lookups.authorizeMailSend;
    if (authorize === undefined) {
      logger.error`No mail send authorizer is wired; refused mail from ${authenticatedSender} to ${recipients.join(", ")}`;
      return [];
    }
    let authorization: MailSendAuthorization;
    try {
      authorization = await authorize({
        sender: { kind: "address", address: authenticatedSender },
        recipients,
      });
    } catch (err) {
      logger.error`Authorizing mail from ${authenticatedSender} failed; refused it to ${recipients.join(", ")}: ${err instanceof Error ? err.message : String(err)}`;
      return [];
    }
    if (!authorization.ok) {
      logger.error`Refused mail from ${authenticatedSender}: it names no deployment with a run principal`;
      return [];
    }
    const permitted: string[] = [];
    for (const decision of authorization.decisions) {
      if (decision.allowed) {
        permitted.push(decision.recipient);
        continue;
      }
      const decidedBy =
        decision.outcome === "unresolved"
          ? "its coordinates could not be resolved"
          : decision.grant === null
            ? "no send grant allows it"
            : `grant ${decision.grant.id} (${decision.grant.effect}) decides it`;
      logger.info`Refused mail from ${authenticatedSender} to ${decision.recipient}: ${decidedBy}`;
    }
    return permitted;
  }

  // Route a relayed mail to the recipients its sender may send to.
  async function routePermittedMail(
    rawMessage: string,
    messageId: string,
    authenticatedSender: string,
    recipients: string[],
    recordedSenderKey: string | null | undefined,
  ): Promise<void> {
    // Resolve the sender's hub-held key ONCE for the whole message, ahead of the
    // recipient fan-out and any grant materialization, so every recipient in
    // this fan-out binds the same key snapshot. A run-address sender may be
    // pre-ack -- it minted its keypair locally and can send before the hub
    // records its public key. The register-before-read interlock holds such mail
    // until the key lands rather than delivering it keyless, which a strict
    // recipient drops as an unknown sender. A parked message returns here and is
    // re-driven later by a settle or the TTL.
    const resolution =
      recordedSenderKey === undefined
        ? await resolveSenderIdentitiesOrPark(
            rawMessage,
            authenticatedSender,
            recipients,
          )
        : {
            deliver: true as const,
            senderIdentities: senderIdentitiesFromKey(
              authenticatedSender,
              recordedSenderKey,
            ),
          };
    if (!resolution.deliver) return;
    const senderIdentities = resolution.senderIdentities;
    const boundIdentity = senderIdentities?.[0];
    const boundSenderKey =
      boundIdentity === undefined ? null : boundIdentity.publicKey;

    // Resolve the authenticated sender's durable identity ONCE for the whole
    // fan-out (the sender is the same for every recipient), scoped to the
    // run-address deliver path -- only a run recipient gates mail on it. This is
    // the STRICT, coordinate-carrying resolution, kept separate from the
    // best-effort key co-delivery above: an unresolvable or ambiguous sender
    // yields no coordinates, so the gate never admits it. The strict resolver
    // throws on a fault; catch it and keep the sender unadmitted rather than
    // abort the fan-out, so co-delivery to co-recipients (and the
    // unknown-sender park path) is unaffected.
    let senderPrincipal: ResolvedSenderPrincipal | null = null;
    if (
      lookups.materializeMailTriggeredRunGrants !== undefined &&
      lookups.resolveSenderPrincipal !== undefined &&
      recipients.some(isRunAddress)
    ) {
      try {
        senderPrincipal =
          await lookups.resolveSenderPrincipal(authenticatedSender);
      } catch (err) {
        logger.error`Resolving the sender principal for ${authenticatedSender} failed; the mail-triggered run does not admit it: ${err instanceof Error ? err.message : String(err)}`;
        senderPrincipal = null;
      }
    }

    // Record the recipients as correspondents of the sending run so their
    // replies are admitted (the dynamic `correspondent` relation). Minted on
    // the send ACT, independent of the routing outcome below, once for the whole
    // fan-out and only when the sender is one of our runs. The minter no-ops
    // unless the sending definition authored `correspondent` and the run is
    // executable (live and not stopping), and never throws, so it cannot break
    // delivery.
    //
    // The delivery outcome does not limit the grant: a recipient whose
    // delivery fails closed keeps it. The run chose to mail that party, a
    // parked or relayed mail can still arrive, and a grant minted after
    // routing would let a fast reply arrive before it. The run's lifetime
    // limits the grant instead, because a stopping or terminal run admits no
    // mail.
    if (
      lookups.mintCorrespondentGrant !== undefined &&
      isRunAddress(authenticatedSender)
    ) {
      await lookups.mintCorrespondentGrant({
        senderAddress: authenticatedSender,
        recipientAddresses: recipients,
      });
    }

    // Route each recipient over the connection that routes its address.
    const unrouted: string[] = [];
    for (const recipient of recipients) {
      // Each recipient is isolated: a materialization failure or a
      // fail-closed rejection for one must not drop the mail for its
      // co-recipients. The catch fails THIS recipient closed (its run never
      // starts under-authorized) and continues to the rest.
      // Register the hold before awaiting materialization. A settle that
      // lands during that await finds the entry and records a wake; it does
      // not re-drive until this attempt finishes, so a ready attempt routes
      // once and a not-ready attempt hands the mail to that wake.
      let parked: DeferredRecipientResolutionMailEntry | undefined;
      try {
        parked =
          lookups.materializeMailTriggeredRunGrants !== undefined &&
          isRunAddress(recipient)
            ? parkDeferredRecipientResolutionMail(
                recipient,
                rawMessage,
                authenticatedSender,
                boundSenderKey,
              )
            : undefined;
        const outcome = await deliverMailToRecipient(
          recipient,
          rawMessage,
          messageId,
          authenticatedSender,
          senderIdentities,
          senderPrincipal,
          parked,
        );
        if (
          parked !== undefined &&
          (outcome === "parked" || outcome === "superseded")
        ) {
          // This hold is only this recipient. Its settle, TTL, and drain
          // report that recipient, so the rest of this attempt still runs.
          if (outcome === "parked") finishParkedRecipientResolution(parked);
          continue;
        }
        if (outcome === "unrouted") unrouted.push(recipient);
      } catch (err) {
        if (parked !== undefined) abandonInFlightRecipientResolution(parked);
        logger.error`Failed to deliver mail to ${recipient}: ${err instanceof Error ? err.message : String(err)}`;
      }
    }

    // Anything not routed locally is emitted as a notification. The
    // host decides whether to relay onto an external transport, log,
    // or drop. The wire layer takes no stance.
    if (unrouted.length > 0) {
      events.emit("mail.outbound.undelivered", {
        rawMessage,
        recipients: unrouted,
      });
    }
  }

  // Deliver an inbound mail to one recipient, materializing a
  // mail-triggered run's grants first when the recipient is a workflow
  // deployment. Returns:
  //   - `routed`: the mail reached the connection that routes the recipient,
  //     or pending redelivery after a transient admission failure.
  //   - `unrouted`: the mail was locally undeliverable and should be
  //     relayed externally by the host.
  //   - `failed-closed`: the run's grants could not be materialized safely,
  //     so the mail is deliberately DROPPED for this recipient (not relayed)
  //     to keep its run from starting under-authorized.
  //   - `parked`: credential resolution is not recorded yet. The caller holds
  //     the mail and retries after initialization; it is not relayed.
  //   - `superseded`: something else claimed the hold during this attempt.
  //     The caller must not also route.
  //
  // A workflow deployment is the only recipient whose inbound mail can first
  // fire its stable run. Its grants are reserved, and the `run.grants` frame is
  // sent BEFORE the mail. Same-address FIFO guarantees it lands ahead of the
  // mail that dispatches the run, so the run's `onRunStart` barrier resolves its
  // grants rather than failing closed. Reservation happens before routing so
  // concurrent first deliveries cannot send different snapshots; a routing
  // failure leaves a grants-only, still-unfired run.
  async function deliverMailToRecipient(
    recipient: string,
    rawMessage: string,
    messageId: string,
    authenticatedSender: string,
    senderIdentities: RunGrantsFrame["senderIdentities"],
    senderPrincipal: ResolvedSenderPrincipal | null,
    hold?: DeferredRecipientResolutionMailEntry,
  ): Promise<
    "routed" | "unrouted" | "failed-closed" | "parked" | "superseded"
  > {
    if (
      lookups.materializeMailTriggeredRunGrants !== undefined &&
      isRunAddress(recipient)
    ) {
      const runId = deriveWorkflowRunId(recipient);
      // This does NOT let mail mutate a run's authorization. First delivery
      // reserves and commits the run's grants (the mail IS the trigger);
      // every later delivery only RE-READS the current committed grants
      // (`loadCommittedRunGrants`) and re-asserts them ahead of the dispatch.
      // The committed rows already carry any standing-approval change (an
      // approve/reject-with-`always` resolution mutates them through its own
      // path), so this re-send is idempotent -- it re-establishes the run's
      // current floor on the sidecar, self-healing a `grants.json` a sidecar
      // may have lost, and never overwrites it with anything staler.
      // Thread the once-resolved sender into the materializer, which gates
      // the mail on it. A `null` senderPrincipal (unresolvable/ambiguous
      // sender, or no strict resolver wired) names no principal coordinate.
      // The run's invoker is the deployment's deployer, not this sender.
      const result = await lookups.materializeMailTriggeredRunGrants({
        agentAddress: recipient,
        runId,
        // The resolved sender rendered as admission coordinates. The
        // materializer gates the mail-transport start and deliver-to-existing
        // paths on them; a null (unresolvable/ambiguous sender) is never
        // admitted.
        senderCoordinates: senderPrincipal?.coordinates ?? null,
      });
      if (result.outcome === "notReady") return "parked";
      // Claim before any send. A settle that arrived during the await must
      // not route beside this attempt.
      if (hold !== undefined && !takeInFlightRecipientDelivery(hold)) {
        return "superseded";
      }
      if (result.outcome === "rejected") {
        // The sender gate refused the sender, the run's grants could not be
        // materialized with sufficient authority, or the run is already
        // terminal. Fail the mail closed for this recipient: routing or
        // external relay would bypass that decision. A refused sender is an
        // expected policy outcome that any sender can cause, so it logs at
        // info; the other codes are faults and log at error.
        if (result.code === MAIL_ADMISSION_DENIED_CODE) {
          logger.info`Refusing mail to run ${runId} at ${recipient} from sender ${authenticatedSender} (principal ${senderPrincipal?.principalId ?? "unresolved"}): sender not admitted: ${result.message}`;
        } else {
          logger.error`Refusing mail-triggered run ${runId} for ${recipient} from sender ${authenticatedSender} (principal ${senderPrincipal?.principalId ?? "unresolved"}): grant materialization rejected (${result.code}): ${result.message}`;
        }
        return "failed-closed";
      }
      if (result.outcome === "materialized") {
        // The sender's hub-held key was resolved ONCE in handleMailOutbound,
        // ahead of this fan-out, and threaded in as `senderIdentities`. Co-
        // deliver it on the run's grants barrier so a recipient that caches from
        // the `run.grants` frame binds the sender address to the key and can
        // verify the sender's mail locally. A null key is never carried (the
        // list is undefined then), so the "authorized-with-a-key implies key
        // cached" invariant holds; a recipient with no cached key resolves such
        // mail as `unknown`, which its admission policy rejects by default (a
        // workflow may relax `unknown` to admit). The sender gate has already
        // admitted this sender, so it resolved to a principal; a sender the hub
        // cannot resolve never reaches this point.
        // Route through the messageId handshake `routeMail` -- NOT a
        // fire-and-forget send. This branch COMMITS a run, so a mail dropped in
        // the connected window (a socket that half-dies before the sidecar's
        // durable-write ack) would otherwise leave the run row "running"
        // forever with no body and no error. `routeMail` tracks the delivery
        // and redelivers identical bytes on reconnect, bringing the mail-relay
        // run-trigger to parity with the HTTP-trigger path. The messageId is the
        // mail's own id (derived over the same bytes the sidecar derives), so a
        // redelivery replays identically and the downstream RunStarted /
        // stable-runId dedup makes it effectively-once.
        const outcome: "routed" | "unrouted" = (await routeMail(
          recipient,
          rawMessage,
          authenticatedSender,
          messageId,
          {
            runId,
            stepGrants: result.stepGrants,
            ...(senderIdentities !== undefined ? { senderIdentities } : {}),
          },
        ))
          ? "routed"
          : "unrouted";
        return outcome;
      }
      // `skip`: the address named no deployed workflow deployment. Forward
      // the mail without grants -- the run, if any, is not ours to
      // authorize. No run is committed here, so no ack handshake is needed.
    }

    return (await routeMail(recipient, rawMessage, authenticatedSender))
      ? "routed"
      : "unrouted";
  }

  async function handleMailPersist(
    persist: NonNullable<SidecarLookups["persistMail"]>,
    rawMessage: string,
    senderAddress: string,
    recipients: string[],
  ): Promise<void> {
    // The audit copy stores the mail as delivered in each recipient's session
    // and pushes it to that recipient's subscribers, so it is a delivery too
    // and gets the same send check and Message-ID refusal. The sender's own
    // record stays when they refuse every recipient.
    const permitted =
      (await relayedMessageId(rawMessage, senderAddress)) === null
        ? []
        : await permittedRecipients(senderAddress, recipients);
    let results: SidecarMailPersistedRow[];
    let raw: Uint8Array;
    try {
      raw = Uint8Array.from(atob(rawMessage), (c) => c.charCodeAt(0));
      results = await persist({
        senderAddress,
        recipients: permitted,
        raw,
      });
    } catch (err) {
      logger.error`Failed to persist mail from ${senderAddress}: ${err instanceof Error ? err.message : String(err)}`;
      return;
    }

    for (const result of results) {
      events.emit("mail.persisted", {
        id: result.id,
        raw,
        createdAt: result.createdAt,
        direction: result.direction,
        runId: result.runId,
        address: result.address,
      });
    }
  }

  // Terminal receipt for a connected-window `mail.inbound`: the sidecar has
  // durably written the message to the inbox of the incarnation the ack names.
  // Only the incarnation this connection routes may settle it: an ack from a
  // generation the Hub fenced is for an inbox that may be gone, and crediting
  // it would settle mail the routed generation never received.
  async function handleMailInboundAck(
    ws: WsHandle,
    frame: MailInboundAckFrame,
  ): Promise<void> {
    // Derive the key before any routing check, so the checks and the resolve
    // below run with no await between them, as one step.
    const deliveryKey = await deriveDeliveryKey(
      frame.authenticatedSender,
      frame.messageId,
    );
    const conn = connections.get(ws);
    if (conn === undefined) return;
    if (!namesRoutedIncarnation(conn, frame)) {
      logger.warn`Dropping mail.inbound.ack for ${frame.agentAddress} generation ${String(frame.generation)}: this sidecar does not route that incarnation`;
      return;
    }
    resolvePendingMail(frame.agentAddress, deliveryKey, frame.generation);
    const acknowledging = owningAllocation(conn, frame.agentAddress);
    events.emit("mail.inbound.acknowledged", {
      agentAddress: frame.agentAddress,
      messageId: frame.messageId,
      deliveryKey,
      ...(acknowledging !== undefined
        ? {
            allocated: {
              allocationId: acknowledging.allocationId,
              anchorRunId: acknowledging.anchorRunId,
              generation: acknowledging.generation,
            },
          }
        : {}),
    });
  }

  async function handleSignalCorrelationRegister(
    ws: WsHandle,
    frame: SignalCorrelationRegisterFrame,
  ): Promise<void> {
    // Only the incarnation this connection routes may register a correlation
    // for its address; otherwise a misbehaving sidecar that knows another
    // deployment's address could register a spurious one against it.
    const conn = connections.get(ws);
    if (conn === undefined) return;
    if (!namesRoutedIncarnation(conn, frame)) {
      logger.warn`Dropping signal.correlation.register for ${frame.agentAddress} generation ${String(frame.generation)}: this sidecar does not route that incarnation`;
      return;
    }

    const register = lookups.registerSignalCorrelation;
    if (register === undefined) {
      logger.warn`Dropping signal.correlation.register for ${frame.agentAddress}: no registerSignalCorrelation lookup configured`;
      return;
    }

    try {
      await register({
        correlationId: frame.correlationId,
        runId: frame.runId,
        anchorRunId: frame.anchorRunId,
        agentAddress: frame.agentAddress,
        kind: frame.kind,
        approvalSnapshot: frame.snapshot,
        connectionOpen: () => !closedSockets.has(ws),
      });
      // A closed connection has no one to acknowledge, and the co-write may
      // have written nothing for it. The sidecar registers its parked
      // approvals again on its next connection.
      if (closedSockets.has(ws)) return;
      // On an open connection the co-write resolves when a row exists --
      // freshly inserted or already present (both stores are idempotent on the
      // correlationId) -- or when the run has already ended and nothing was
      // written for it. Either way the sidecar has nothing more to send, so
      // ack: its link stops retrying a register whose frame may have been
      // lost on an open socket. A thrown co-write (undeployed deployment, id
      // mismatch) means no row, so no ack: the sidecar keeps retrying and the
      // reconnect re-emit remains the ultimate backstop.
      conn.send({
        type: "signal.correlation.register.ack",
        agentAddress: frame.agentAddress,
        correlationId: frame.correlationId,
      });
    } catch (err) {
      logger.error`Failed to register signal correlation ${frame.correlationId} for ${frame.agentAddress}: ${err instanceof Error ? err.message : String(err)}`;
    }
  }

  function handleClose(ws: WsHandle): void {
    closedSockets.add(ws);
    for (const [sidecarId, claimant] of sidecarClaims) {
      if (claimant === ws) {
        sidecarClaims.delete(sidecarId);
        // A failed takeover can leave the previous connection usable.
        notifySidecarInventory(sidecarId);
      }
    }

    // Cancel the liveness timer for this connection.
    const cancelLiveness = livenessTimers.get(ws);
    if (cancelLiveness !== undefined) {
      cancelLiveness();
      livenessTimers.delete(ws);
    }

    // Drop the per-ws serialization chain; no more frames will queue on it.
    messageChains.delete(ws);

    const conn = connections.get(ws);
    if (conn === undefined) return;
    const allocated: { allocationId: string; generation: number }[] = [];
    // A deploy waiting on an answer this socket will not carry goes on and
    // finds the connection gone.
    for (const inFlight of conn.undeploying.values()) inFlight.settle();
    conn.undeploying.clear();

    // Remove this connection's workflow-substrate routes. The sidecar reports
    // what it still holds in its next `hello`, and its in-flight run state is
    // reconstructed sidecar-locally, not from a hub-side queue. Only routes
    // this connection still owns are removed, so a takeover by a newer ws is
    // not clobbered by the prior owner's close.
    for (const addr of conn.workflowAddresses.keys()) {
      if (addressIndex.get(addr) === ws) {
        addressIndex.delete(addr);
        connectorStates.delete(addr);
        // Retain un-acked trigger mail across the disconnect: its in-flight
        // retry timers target a dead socket (cleared), but the entries are
        // held so the next registration that routes the same incarnation
        // redelivers them. Bounded by a retention TTL.
        retainPendingMailForAddress(addr);
      }
    }
    for (const [allocationId, binding] of conn.bindings) {
      if (allocatedConnections.get(allocationId)?.ws !== ws) continue;
      allocatedConnections.delete(allocationId);
      if (binding.kind === "allocated") {
        allocated.push({ allocationId, generation: binding.generation });
      }
    }
    recordLostAllocatedBindings(allocated);
    if (sidecarSockets.get(conn.sidecarId) === ws) {
      sidecarSockets.delete(conn.sidecarId);
    }
    connections.delete(ws);

    // Reject any in-flight requests that were sent to this sidecar. Each
    // entry's reject closure runs its own per-site cleanup (the deploy and
    // undeploy closures roll routing back), exactly as a frame-error
    // rejection would.
    pendingRequests.rejectAllForWs(
      ws,
      `Sidecar ${conn.sidecarId} disconnected`,
    );
    // Reject every deploy issued on this socket.
    pendingDeploys.rejectAllForWs(ws, `Sidecar ${conn.sidecarId} disconnected`);
    // Reject any in-flight pack transfers for this sidecar.
    pendingPacks.rejectAllForWs(ws, `Sidecar ${conn.sidecarId} disconnected`);
    // Reject any in-flight undeploys for this sidecar.
    pendingUndeploys.rejectAllForWs(
      ws,
      `Sidecar ${conn.sidecarId} disconnected`,
    );
    // Reject any in-flight probes sent to this sidecar. A probe never enters
    // the address maps, so this ws-keyed sweep is its ONLY disconnect cleanup:
    // without it a probe whose sidecar drops mid-flight would hang until its
    // own timeout instead of failing fast on the disconnect.
    pendingProbes.rejectAllForWs(ws, `Sidecar ${conn.sidecarId} disconnected`);
    pendingWorkflowControls.rejectAllForWs(
      ws,
      `Sidecar ${conn.sidecarId} disconnected`,
    );

    // Cancel any in-flight inbound pack transfers from this sidecar.
    const owned = new Set(conn.workflowAddresses.keys());
    for (const addr of owned) {
      workflowRunPackReceiver.cancelByAgent(addr);
    }
    // An own-repository transfer needs no route, so the owned addresses above
    // can miss it. A successor for these allocations closes this connection
    // while registering, before handling any frame of its own, so this cannot
    // cancel the successor's transfers.
    for (const binding of allocationBindings(conn))
      workflowRunPackReceiver.cancelByAgent(binding.workflowRunAddress);

    events.emit("sidecar.disconnect", {
      ownedAddresses: [...owned],
      allocated,
    });

    logger.info`Sidecar ${conn.sidecarId} disconnected`;
  }

  function nextRequestId(): string {
    return `req-${++requestCounter}`;
  }

  // The connection and incarnation the Hub routes `agentAddress` to, or
  // undefined when it routes none. Frames sent through it name the generation
  // of this incarnation.
  function routedIncarnation(agentAddress: string):
    | {
        ws: WsHandle;
        conn: SidecarConnection;
        binding: Extract<SidecarAuthIdentity, { kind: "allocated" }>;
      }
    | undefined {
    const ws = addressIndex.get(agentAddress);
    const conn = ws === undefined ? undefined : connections.get(ws);
    const binding =
      conn === undefined ? undefined : owningAllocation(conn, agentAddress);
    if (ws === undefined || conn === undefined || binding === undefined)
      return undefined;
    return { ws, conn, binding };
  }

  function sendRequest(
    agentAddress: string,
    buildFrame: (requestId: string, generation: number) => HubFrame,
  ): Promise<void> {
    const routed = routedIncarnation(agentAddress);
    if (routed === undefined) {
      return Promise.reject(
        new Error(`No sidecar connected for agent "${agentAddress}"`),
      );
    }
    const { ws, conn, binding } = routed;

    const requestId = nextRequestId();
    const frame = buildFrame(requestId, binding.generation);

    return new Promise<void>((resolve, reject) => {
      pendingRequests.register(
        requestId,
        ws,
        {
          timeoutMs: requestTimeoutMs,
          timeoutMessage: `Request ${requestId} timed out after ${requestTimeoutMs}ms`,
          resolve,
          reject(error: string) {
            reject(new Error(error));
          },
        },
        agentAddress,
      );

      conn.send(frame);
    });
  }

  function packResponseMatches(
    entry: PendingEntry<string, void, PackTransferMeta>,
    ws: WsHandle,
    frame: PackAckFrame | PackRejectFrame,
  ): boolean {
    return (
      entry.ws === ws &&
      entry.meta.agentAddress === frame.agentAddress &&
      entry.meta.repoId.kind === frame.repoId.kind &&
      entry.meta.repoId.id === frame.repoId.id
    );
  }

  function resolvePackPending(ws: WsHandle, frame: PackAckFrame): void {
    const entry = pendingPacks.get(frame.transferId);
    if (entry === undefined) return;
    if (!packResponseMatches(entry, ws, frame)) {
      logger.warn`Ignoring repo.pack.ack for transfer ${frame.transferId} from a connection that does not own the pending transfer`;
      return;
    }
    pendingPacks.resolve(frame.transferId);
  }

  function rejectPackPending(ws: WsHandle, frame: PackRejectFrame): void {
    const entry = pendingPacks.get(frame.transferId);
    if (entry === undefined) return;
    if (!packResponseMatches(entry, ws, frame)) {
      logger.warn`Ignoring repo.pack.reject for transfer ${frame.transferId} from a connection that does not own the pending transfer`;
      return;
    }
    // Surface the receiver's specific cause when it carried one, so the awaiting
    // push sees "corrupt: <detail>" rather than only the coarse reason. The
    // "Pack rejected:" prefix is applied here rather than in the entry's
    // reject closure because a TIMEOUT rejection must not carry it.
    pendingPacks.reject(
      frame.transferId,
      `Pack rejected: ${
        frame.detail !== undefined
          ? `${frame.reason}: ${frame.detail}`
          : frame.reason
      }`,
    );
  }

  function resolveUndeployPending(
    ws: WsHandle,
    frame: AgentUndeployAckFrame,
  ): void {
    const req = pendingUndeploys.get(frame.agentAddress);
    if (
      req?.ws !== ws ||
      req.meta.requestId !== frame.requestId ||
      req.meta.generation !== frame.generation
    ) {
      logger.debug`agent.undeploy.ack for ${frame.agentAddress} generation ${String(frame.generation)} answers an undeploy no request waits on`;
      return;
    }
    const target = req.meta.target;
    if (target !== undefined) {
      const current = allocatedConnections.get(target.allocationId);
      if (
        allocationFences.get(target.allocationId)?.generation !==
          target.generation ||
        current?.ws !== ws ||
        current.identity.kind !== "cleanup" ||
        current.identity.generation !== target.generation
      ) {
        pendingUndeploys.reject(frame.agentAddress, "Cleanup identity changed");
        return;
      }
    }
    pendingUndeploys.resolve(frame.agentAddress);
  }

  function rejectUndeployPending(
    ws: WsHandle,
    frame: AgentUndeployErrorFrame,
  ): void {
    const req = pendingUndeploys.get(frame.agentAddress);
    if (
      req?.ws === ws &&
      req.meta.requestId === frame.requestId &&
      req.meta.generation === frame.generation
    ) {
      pendingUndeploys.reject(frame.agentAddress, frame.error);
      return;
    }
    // No caller waits on this undeploy, so the failure surfaces only here.
    logger.error`Sidecar failed to undeploy ${frame.agentAddress} generation ${String(frame.generation)}: ${frame.error}`;
  }

  function resolveProbe(
    ws: WsHandle,
    requestId: string,
    result: WorkflowProbeResult,
  ): void {
    const req = pendingProbes.get(requestId);
    if (req === undefined || req.ws !== ws) return;
    pendingProbes.resolve(requestId, result);
  }

  function rejectProbe(ws: WsHandle, requestId: string, error: string): void {
    const req = pendingProbes.get(requestId);
    if (req === undefined || req.ws !== ws) return;
    pendingProbes.reject(requestId, error);
  }

  // The generation whose workflow stop the Hub confirmed, when the pack is
  // for its workflow-run repository. That history is final.
  function stoppedPackSender(
    conn: SidecarConnection,
    frame: PackPushFrame | PackDoneFrame,
  ): SidecarAuthIdentity | undefined {
    const binding = deploymentBinding(conn, frame.agentAddress);
    return frame.repoId.kind === "workflow-run" &&
      binding !== undefined &&
      stoppedAllocations.get(binding.allocationId) === binding.generation
      ? binding
      : undefined;
  }

  // The sender holds a transfer open until it is answered, so a done that
  // fails validation is still rejected when it names its transfer.
  function rejectMalformedPackDone(
    ws: WsHandle,
    done: typeof MalformedPackDone.infer,
  ): void {
    const conn = connections.get(ws);
    if (conn === undefined) return;
    if (done.repoId.kind === "workflow-run") {
      workflowRunPackReceiver.cancel(done.transferId);
    }
    conn.send({
      type: "repo.pack.reject",
      agentAddress: done.agentAddress,
      repoId: done.repoId,
      transferId: done.transferId,
      reason: "corrupt",
    });
  }

  function handlePackPush(ws: WsHandle, frame: PackPushFrame): void {
    const conn = connections.get(ws);
    if (conn === undefined) return;
    // A chunk of a transfer the connection may not make is dropped: the
    // transfer is answered once, when its `repo.pack.done` is rejected.
    if (
      stoppedPackSender(conn, frame) !== undefined ||
      !connCanPushRepo(conn, frame)
    )
      return;

    const reason = workflowRunPackReceiver.handlePush(frame);
    if (reason !== null) {
      conn.send({
        type: "repo.pack.reject",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
        reason,
      });
    }
  }

  async function handlePackDone(
    ws: WsHandle,
    frame: PackDoneFrame,
  ): Promise<void> {
    const conn = connections.get(ws);
    if (conn === undefined) return;
    const stopped = stoppedPackSender(conn, frame);
    if (stopped !== undefined) {
      logger.warn`Rejected repo.pack.done from allocation ${stopped.allocationId} after its workflow stop`;
      conn.send({
        type: "repo.pack.reject",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
        reason: "path_violation",
      });
      return;
    }
    const identity = deploymentBinding(conn, frame.agentAddress);
    if (identity === undefined || !connCanPushRepo(conn, frame)) {
      // Answer rather than drop: the sender holds the transfer open until it
      // is answered, and later pushes to the same repository wait behind it.
      logger.warn`Rejected repo.pack.done for ${frame.agentAddress} generation ${String(frame.generation)} outside sidecar ${conn.sidecarId}'s routed repositories`;
      conn.send({
        type: "repo.pack.reject",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
        reason: "path_violation",
      });
      return;
    }

    const result = workflowRunPackReceiver.handleDone(frame);
    if (result === null) {
      conn.send({
        type: "repo.pack.reject",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
        reason: "corrupt",
      });
      return;
    }

    const receivePackLookup = lookups.receiveWorkflowRunPack;
    if (receivePackLookup === undefined) {
      conn.send({
        type: "repo.pack.ack",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
      });
      return;
    }

    let verdict: Awaited<ReturnType<typeof receivePackLookup>>;
    try {
      verdict = await receivePackLookup(
        frame.repoId,
        result.pack,
        result.ref,
        result.commitSha,
        {
          kind: "allocated",
          agentAddress: frame.agentAddress,
          allocationId: identity.allocationId,
          anchorRunId: identity.anchorRunId,
          generation: identity.generation,
        },
      );
    } catch (err) {
      // A lookup that throws still owes the sender its answer: the socket
      // stays open for the sidecar's other deployments, so nothing else
      // settles the transfer, and later pushes to the repository wait on it.
      logger.error`Receiving the pack for ${frame.agentAddress} generation ${String(frame.generation)} failed: ${err instanceof Error ? err.message : String(err)}`;
      verdict = { accepted: false, reason: "corrupt" };
    }

    // Connection may have closed during async verification.
    const currentConn = connections.get(ws);
    if (currentConn === undefined) return;

    if (verdict.accepted) {
      currentConn.send({
        type: "repo.pack.ack",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
      });
    } else {
      currentConn.send({
        type: "repo.pack.reject",
        agentAddress: frame.agentAddress,
        repoId: frame.repoId,
        transferId: frame.transferId,
        reason: verdict.reason,
      });
    }
  }

  function fenceAllocation(
    allocationId: string,
    generation: number,
    { cleanup }: { cleanup?: { sidecarId: string } } = {},
  ): void {
    const existing = allocationFences.get(allocationId);
    if (existing !== undefined && generation < existing.generation) {
      throw new Error(
        `Cannot move allocation ${allocationId} fence backward from ${String(existing.generation)} to ${String(generation)}`,
      );
    }
    allocationFences.set(allocationId, { generation, cleanup });
    const stopped = stoppedAllocations.get(allocationId);
    if (stopped !== undefined && stopped < generation)
      stoppedAllocations.delete(allocationId);
    const reportedStop = reportedStops.get(allocationId);
    if (reportedStop !== undefined && reportedStop.generation < generation)
      reportedStops.delete(allocationId);

    // A durable generation advance resolves unfinished initialization as failed.
    // This also covers a cleanup transaction whose response was lost: the next
    // reconciliation rebuilds this fence before it can start a replacement.
    for (const attempt of [...allocatedKeyRecordInFlight.values()]) {
      if (
        attempt.allocationId === allocationId &&
        attempt.generation < generation
      ) {
        noteSenderDeploySettled(attempt, {
          failed: `Allocation ${allocationId} advanced beyond the deployment attempt`,
        });
      }
    }

    const current = allocatedConnections.get(allocationId);
    if (current !== undefined && current.identity.generation !== generation) {
      const cleanupCurrent = cleanup?.sidecarId === current.identity.sidecarId;
      const conn = connections.get(current.ws);
      detachBinding(
        current.ws,
        allocationId,
        `Generation ${String(generation)} superseded it`,
        { undeploy: !cleanupCurrent },
      );
      if (
        cleanupCurrent &&
        conn !== undefined &&
        current.identity.kind !== "probe"
      ) {
        // Keep the control binding while the reconciler releases the provider
        // hold. It carries no workflow routes, and cleanup still revalidates
        // the durable generation before sending.
        attachBindings(current.ws, conn, [
          ...conn.bindings.values(),
          { ...current.identity, kind: "cleanup", generation },
        ]);
      }
    }

    const waiters = allocationWaiters.get(allocationId);
    if (waiters === undefined) return;
    for (const waiter of [...waiters]) {
      if (waiter.generation === generation) continue;
      clearTimeout(waiter.timer);
      waiters.delete(waiter);
      waiter.reject(
        new Error(
          `Allocation ${allocationId} advanced to generation ${String(generation)}`,
        ),
      );
    }
    if (waiters.size === 0) allocationWaiters.delete(allocationId);
  }

  function retireAllocation(target: AllocatedSidecarTarget): void {
    if (
      allocationFences.get(target.allocationId)?.generation !==
      target.generation
    )
      return;

    detachAllocation(target);
    allocationFences.delete(target.allocationId);
    lostAllocatedBindings.delete(target.allocationId);
    stoppedAllocations.delete(target.allocationId);
    reportedStops.delete(target.allocationId);

    // The fence is gone, so a lingering attempt can never settle normally.
    // Fail it here rather than leaving a marker that blocks the address.
    for (const attempt of [...allocatedKeyRecordInFlight.values()]) {
      if (
        attempt.allocationId === target.allocationId &&
        attempt.generation <= target.generation
      ) {
        noteSenderDeploySettled(attempt, {
          failed: `Allocation ${target.allocationId} generation ${String(target.generation)} retired`,
        });
      }
    }

    const waiters = allocationWaiters.get(target.allocationId);
    if (waiters === undefined) return;
    allocationWaiters.delete(target.allocationId);
    for (const waiter of waiters) {
      clearTimeout(waiter.timer);
      waiter.reject(
        new Error(
          `Allocation ${target.allocationId} generation ${String(target.generation)} retired`,
        ),
      );
    }
  }

  async function getProvisionedConnection(
    target: AllocatedSidecarTarget,
    use:
      | "readiness"
      | "routing"
      | "cleanup"
      | "retention"
      | "retention-transition",
  ): Promise<{
    ws: WsHandle;
    conn: SidecarConnection;
    binding: SidecarAuthIdentity;
  }> {
    if (
      allocationFences.get(target.allocationId)?.generation !==
      target.generation
    ) {
      throw new Error(
        `Allocation ${target.allocationId} generation ${String(target.generation)} is not current`,
      );
    }
    const current = allocatedConnections.get(target.allocationId);
    if (
      current === undefined ||
      current.identity.generation !== target.generation
    ) {
      throw new SidecarNotConnectedError(
        `Allocated sidecar is not connected for allocation ${target.allocationId} generation ${String(target.generation)}`,
        notConnectedSince(target),
      );
    }
    if (
      (current.identity.kind === "cleanup" && use !== "cleanup") ||
      (current.identity.kind !== "cleanup" && use === "cleanup")
    ) {
      throw new Error(
        `Allocation ${target.allocationId} does not permit ${use}`,
      );
    }
    let identityCurrent: boolean;
    try {
      identityCurrent = await validateSidecarIdentity(current.identity, use);
    } catch (cause) {
      throw new SidecarIdentityValidationError(
        target.allocationId,
        target.generation,
        cause,
      );
    }
    if (!identityCurrent) {
      if (
        use !== "retention-transition" &&
        use !== "retention" &&
        allocatedConnections.get(target.allocationId) === current
      ) {
        // The database may have committed release before its caller published
        // the fence. Do not let an old acknowledgement undeploy that copy.
        let bindings: readonly SidecarAuthIdentity[];
        try {
          bindings = await resolveSidecarBindings(current.identity.sidecarId);
        } catch (cause) {
          throw new SidecarIdentityValidationError(
            target.allocationId,
            target.generation,
            cause,
          );
        }
        if (allocatedConnections.get(target.allocationId) === current) {
          fenceCleanupBindings(
            bindings.filter(
              (binding) => binding.allocationId === target.allocationId,
            ),
          );
          if (allocatedConnections.get(target.allocationId) === current)
            detachBinding(
              current.ws,
              target.allocationId,
              "Its identity is no longer current",
              { undeploy: true },
            );
        }
      }
      throw new Error(
        `Allocated sidecar identity is no longer current for allocation ${target.allocationId}`,
      );
    }
    if (allocatedConnections.get(target.allocationId) !== current) {
      throw new Error(
        `Allocated sidecar connection changed for allocation ${target.allocationId}`,
      );
    }
    const conn = connections.get(current.ws);
    const binding = conn?.bindings.get(target.allocationId);
    if (
      conn === undefined ||
      binding === undefined ||
      binding.generation !== target.generation
    ) {
      throw new SidecarNotConnectedError(
        `Allocated sidecar is not connected for allocation ${target.allocationId}`,
        notConnectedSince(target),
      );
    }
    return { ws: current.ws, conn, binding };
  }

  async function getAllocatedConnection(
    target: AllocatedSidecarTarget,
    use: "readiness" | "routing" | "retention" | "retention-transition",
  ): Promise<{
    ws: WsHandle;
    conn: SidecarConnection;
    binding: Extract<SidecarAuthIdentity, { kind: "allocated" }>;
  }> {
    const { ws, conn, binding } = await getProvisionedConnection(target, use);
    if (binding.kind !== "allocated") {
      throw new Error(
        `Allocation ${target.allocationId} is connected as probe capacity`,
      );
    }
    return { ws, conn, binding };
  }

  async function isAllocatedSidecarReady(
    target: AllocatedSidecarTarget,
  ): Promise<boolean> {
    try {
      await getProvisionedConnection(target, "readiness");
      return true;
    } catch (error) {
      // A failed validation is unknown, not absent: the worker may be healthy
      // behind a failed lookup, so report it distinctly instead of answering
      // `false` and letting the caller release a live worker.
      if (error instanceof SidecarIdentityValidationError) throw error;
      return false;
    }
  }

  function holdsAllocatedBinding(target: AllocatedSidecarTarget): boolean {
    const held = allocatedConnections.get(target.allocationId)?.identity;
    return held?.kind === "allocated" && held.generation === target.generation;
  }

  function getAllocationRetention(
    target: AllocatedSidecarTarget,
  ): DeploymentRetention | undefined {
    const current = allocatedConnections.get(target.allocationId);
    if (
      current?.identity.kind !== "allocated" ||
      current.identity.generation !== target.generation ||
      !isFencedAsCurrent(current.identity) ||
      connections.get(current.ws)?.bindings.get(target.allocationId) !==
        current.identity
    )
      return undefined;
    const retained = connectionRetention
      .get(current.ws)
      ?.get(current.identity.workflowRunAddress);
    return retained?.generation === target.generation
      ? retained.retention
      : undefined;
  }

  function sidecarInventoryConnection(sidecarId: string) {
    const ws = sidecarSockets.get(sidecarId);
    const conn = ws === undefined ? undefined : connections.get(ws);
    if (
      ws === undefined ||
      conn === undefined ||
      closedSockets.has(ws) ||
      !welcomedSockets.has(ws) ||
      sidecarClaims.has(sidecarId)
    )
      return undefined;
    return { ws, conn };
  }

  function notifySidecarInventory(sidecarId: string): void {
    if (sidecarInventoryConnection(sidecarId) === undefined) return;
    for (const ready of [...(inventoryWaiters.get(sidecarId) ?? [])]) ready();
  }

  async function waitForSidecarInventory(
    sidecarId: string,
    signal: AbortSignal,
  ): Promise<void> {
    signal.throwIfAborted();
    if (sidecarInventoryConnection(sidecarId) !== undefined) return;
    await new Promise<void>((resolve, reject) => {
      const waiters = inventoryWaiters.get(sidecarId) ?? new Set<() => void>();
      const cleanUp = () => {
        signal.removeEventListener("abort", abort);
        waiters.delete(ready);
        if (waiters.size === 0) inventoryWaiters.delete(sidecarId);
      };
      const ready = () => {
        cleanUp();
        resolve();
      };
      const abort = () => {
        cleanUp();
        reject(signal.reason);
      };
      waiters.add(ready);
      inventoryWaiters.set(sidecarId, waiters);
      signal.addEventListener("abort", abort, { once: true });
    });
  }

  function getSidecarInventory(
    sidecarId: string,
  ): SidecarInventory | undefined {
    const current = sidecarInventoryConnection(sidecarId);
    if (current === undefined) return undefined;
    const { ws, conn } = current;
    const retained = connectionRetention.get(ws);
    const retainedIncarnations = [...conn.bindings.values()].flatMap(
      (binding) => {
        if (
          binding.kind === "probe" ||
          !isFencedAsCurrent(binding) ||
          allocatedConnections.get(binding.allocationId)?.ws !== ws
        )
          return [];
        const copy = retained?.get(binding.workflowRunAddress);
        if (
          copy?.retention !== "kept" ||
          (binding.kind === "cleanup"
            ? copy.generation > binding.generation
            : copy.generation !== binding.generation)
        )
          return [];
        return [
          { allocationId: binding.allocationId, generation: copy.generation },
        ];
      },
    );
    return { capacity: conn.capacity, retainedIncarnations };
  }

  function getIdleStandbyCandidates() {
    const candidates: (AllocatedSidecarTarget & {
      sidecarId: string;
      runId: string;
    })[] = [];
    for (const [allocationId, current] of allocatedConnections) {
      const conn = connections.get(current.ws);
      if (
        current.identity.kind !== "allocated" ||
        !isFencedAsCurrent(current.identity) ||
        conn?.bindings.get(allocationId) !== current.identity ||
        conn.workflowAddresses.get(current.identity.workflowRunAddress) !==
          allocationId
      )
        continue;
      const target = { allocationId, generation: current.identity.generation };
      if (stoppedAllocations.get(allocationId) === target.generation) continue;
      candidates.push({
        ...target,
        sidecarId: current.identity.sidecarId,
        runId: current.identity.anchorRunId,
      });
    }
    return candidates;
  }

  function getRetentionCandidates() {
    const candidates: (AllocatedSidecarTarget & { sidecarId: string })[] = [];
    for (const [allocationId, current] of allocatedConnections) {
      if (
        current.identity.kind !== "allocated" ||
        !isFencedAsCurrent(current.identity) ||
        connections.get(current.ws)?.bindings.get(allocationId) !==
          current.identity
      )
        continue;
      const target = { allocationId, generation: current.identity.generation };
      if (
        getAllocationRetention(target) !== "kept" ||
        stoppedAllocations.get(allocationId) !== target.generation
      )
        candidates.push({ ...target, sidecarId: current.identity.sidecarId });
    }
    return candidates;
  }

  async function isAllocatedWorkflowActive(
    target: AllocatedSidecarTarget,
  ): Promise<boolean> {
    const { conn, binding } = await getAllocatedConnection(target, "readiness");
    return (
      conn.workflowAddresses.get(binding.workflowRunAddress) ===
      binding.allocationId
    );
  }

  function reportedStop(target: AllocatedSidecarTarget) {
    const reported = reportedStops.get(target.allocationId);
    return reported?.generation === target.generation ? reported : undefined;
  }

  function reportedDeploymentFailure(
    target: AllocatedSidecarTarget,
  ): string | undefined {
    return reportedStop(target)?.error;
  }

  async function stoppedDeploymentHistory(
    target: AllocatedSidecarTarget,
  ): Promise<{ unreceived: string | null; reportedAt: Date } | undefined> {
    const reported = reportedStop(target);
    if (reported === undefined) return undefined;
    // A generation whose stop the Hub confirmed is fenced, so the history the
    // Hub holds is final.
    return {
      unreceived:
        stoppedAllocations.get(target.allocationId) === target.generation
          ? null
          : await findUnreceivedWorkflowHistory(
              reported.address,
              reported.refTips,
            ),
      reportedAt: reported.reportedAt,
    };
  }

  async function waitForAllocatedSidecar(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    onValidation?: (validation: Promise<boolean>) => void,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    // An indeterminable worker waits out the unknown while time remains: only
    // confirmed absence may surface as a connection timeout. At expiry the
    // wait reports the validation failure rather than a missed deadline, so
    // the caller retries instead of releasing a worker that may be healthy.
    let validationFailure: SidecarIdentityValidationError | undefined;
    let ready = false;
    try {
      ready = await isAllocatedSidecarReady(target);
    } catch (error) {
      if (!(error instanceof SidecarIdentityValidationError)) throw error;
      validationFailure = error;
    }
    signal?.throwIfAborted();
    if (ready) return;
    if (
      allocationFences.get(target.allocationId)?.generation !==
      target.generation
    ) {
      throw new Error(
        `Allocation ${target.allocationId} generation ${String(target.generation)} is not current`,
      );
    }
    if (timeoutMs <= 0) {
      if (validationFailure !== undefined) throw validationFailure;
      throw new Error(
        `Timed out waiting for allocated sidecar ${target.allocationId}`,
      );
    }

    const waitMs = Math.min(timeoutMs, MAX_TIMER_DELAY_MS);
    await new Promise<void>((resolve, reject) => {
      const cleanUp = () => {
        clearTimeout(waiter.timer);
        signal?.removeEventListener("abort", onAbort);
        const current = allocationWaiters.get(target.allocationId);
        current?.delete(waiter);
        if (current?.size === 0) allocationWaiters.delete(target.allocationId);
      };
      const onAbort = () => {
        waiter.reject(
          signal?.reason instanceof Error
            ? signal.reason
            : new Error("Sidecar connection wait cancelled"),
        );
      };
      const waiter: AllocationWaiter = {
        generation: target.generation,
        validations: new Set(),
        ...(onValidation !== undefined ? { onValidation } : {}),
        resolve() {
          cleanUp();
          resolve();
        },
        reject(error) {
          cleanUp();
          reject(error);
        },
        timer: setTimeout(() => {
          waiter.reject(
            waiter.validationFailure ??
              (waiter.validations.size > 0
                ? new SidecarIdentityValidationError(
                    target.allocationId,
                    target.generation,
                  )
                : new Error(
                    `Timed out waiting for allocated sidecar ${target.allocationId} generation ${String(target.generation)}`,
                  )),
          );
        }, waitMs),
        ...(validationFailure !== undefined ? { validationFailure } : {}),
      };
      let waiters = allocationWaiters.get(target.allocationId);
      if (waiters === undefined) {
        waiters = new Set();
        allocationWaiters.set(target.allocationId, waiters);
      }
      waiters.add(waiter);
      signal?.addEventListener("abort", onAbort, { once: true });
      void notifyAllocationWaiters(target.allocationId);
    });
  }

  // Pack transfers may take longer than session requests due to data volume.
  const PACK_TIMEOUT_MS = requestTimeoutMs * 4;

  function sendPackOnConnection(
    ws: WsHandle,
    conn: SidecarConnection,
    agentAddress: string,
    generation: number,
    pack: Uint8Array,
    ref: string,
    commitSha: string,
    repoId: RepoId,
  ): Promise<void> {
    const transferId = `pack-${crypto.randomUUID()}`;

    // Register pending entry before sending frames so that a synchronous
    // repo.pack.ack (e.g. in tests or loopback transports) resolves correctly.
    return new Promise<void>((resolve, reject) => {
      pendingPacks.register(
        transferId,
        ws,
        {
          timeoutMs: PACK_TIMEOUT_MS,
          timeoutMessage: `Pack transfer ${transferId} timed out after ${PACK_TIMEOUT_MS}ms`,
          resolve,
          reject(error: string) {
            reject(new Error(error));
          },
        },
        { agentAddress, repoId },
      );

      // Send chunks
      for (const chunk of chunkPack(pack)) {
        conn.send({
          type: "repo.pack.push",
          agentAddress,
          generation,
          repoId,
          transferId,
          seq: chunk.seq,
          data: chunk.data,
        });
      }

      // Send done
      conn.send({
        type: "repo.pack.done",
        agentAddress,
        generation,
        repoId,
        transferId,
        ref,
        commitSha,
      });
    });
  }

  async function sendWorkflowRunPackToAllocation(
    target: AllocatedSidecarTarget,
    agentAddress: string,
    pack: Uint8Array,
    ref: string,
    commitSha: string,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    const { ws, conn, binding } = await getAllocatedConnection(
      target,
      "routing",
    );
    signal?.throwIfAborted();
    if (agentAddress !== binding.workflowRunAddress) {
      throw new Error(
        `Allocation ${target.allocationId} cannot restore unrelated address ${agentAddress}`,
      );
    }
    let transfer: Promise<void> | undefined;
    await withAllocationWorkAdmission(
      ws,
      binding,
      () => {
        if (conn.workflowAddresses.has(agentAddress)) {
          throw new Error(
            `Allocation ${target.allocationId} already hosts active workflow ${agentAddress}; refusing to overwrite its run history`,
          );
        }
        transfer = sendPackOnConnection(
          ws,
          conn,
          agentAddress,
          target.generation,
          pack,
          ref,
          commitSha,
          workflowRunRepoIdForAddress(agentAddress),
        );
        // The acknowledgement can reject before admission's transaction ends.
        void transfer.catch(() => undefined);
        return true;
      },
      signal,
    );
    if (transfer === undefined)
      throw new Error("Workflow restore was not sent");
    return transfer;
  }

  async function routeMail(
    agentAddress: string,
    rawMessage: string,
    authenticatedSender: string,
    messageId?: string,
    runGrants?: {
      runId: string;
      stepGrants: RunGrantsFrame["stepGrants"];
      senderIdentities?: RunGrantsFrame["senderIdentities"];
    },
  ): Promise<boolean> {
    // `authenticatedSender` is hub-assigned by the caller from a hub-verified
    // value (the ownership-gated sender of a relayed mail, or the triggering
    // principal's address) -- never the message's own MIME `From`. It rides
    // the frame as the hub-verified sender of record, so a recipient can take
    // the sender from it rather than the forgeable `From`. The recipient's
    // signature check reads it as the sender of record -- resolving the
    // sender's key from its local cache to verify the signature -- and its
    // admission policy gates delivery on the verdict.
    //
    // Carry the messageId on the frame so the sidecar's durable-receipt ack
    // (`mail.inbound.ack`) names it; the hub tracks the delivery under the key
    // of the authenticated sender and the messageId, and a redelivery replays
    // identical bytes for the downstream RunStarted dedup.
    // Optional: the workflow-trigger and session-conversation callers supply
    // it (they participate in the ack/retry handshake); a caller without a
    // hub-minted id omits it and the delivery is not tracked for redelivery.
    const deliveryKey =
      messageId === undefined
        ? undefined
        : await deriveDeliveryKey(authenticatedSender, messageId);
    const routed = routedIncarnation(agentAddress);
    if (routed === undefined) return false;
    const { ws, conn, binding } = routed;
    const frame: MailInboundFrame = {
      type: "mail.inbound",
      agentAddress,
      generation: binding.generation,
      rawMessage,
      authenticatedSender,
      ...(messageId !== undefined ? { messageId } : {}),
    };
    const credentials =
      runGrants === undefined
        ? null
        : await loadRunCredentials(runGrants.runId);
    const grantsFrame: HubFrame | undefined =
      runGrants === undefined
        ? undefined
        : {
            type: "run.grants",
            agentAddress,
            generation: binding.generation,
            runId: runGrants.runId,
            stepGrants: runGrants.stepGrants,
            ...(runGrants.senderIdentities !== undefined
              ? { senderIdentities: runGrants.senderIdentities }
              : {}),
            ...(credentials !== null ? { credentials } : {}),
          };
    const target = {
      allocationId: binding.allocationId,
      generation: binding.generation,
    };
    try {
      return await withWorkflowWorkAdmission(ws, conn, agentAddress, () => {
        if (grantsFrame !== undefined) conn.send(grantsFrame);
        conn.send(frame);
        // Track the delivery for redelivery until the sidecar acks its durable
        // inbox write. Only mail carrying a hub-minted messageId participates
        // in the ack handshake; relayed agent-to-agent mail omits it and is
        // delivered fire-and-forget as before. A mail that triggered a workflow
        // run carries the run's grants so redelivery can replay them ahead of
        // the mail.
        if (messageId !== undefined && deliveryKey !== undefined) {
          trackPendingMail(
            agentAddress,
            messageId,
            deliveryKey,
            frame,
            target,
            false,
            runGrants,
          );
        }
        return true;
      });
    } catch (error) {
      if (error instanceof WorkflowRunNotExecutableError) throw error;
      logger.warn`Mail admission failed for ${agentAddress}: ${error instanceof Error ? error.message : String(error)}`;
      if (messageId === undefined || deliveryKey === undefined) return false;
      // Admission may have awaited a disconnect and missed handleClose's
      // pending-mail retention. Record the mail now, then either retry on
      // the current owner or retain it for the next verified reconnect.
      trackPendingMail(
        agentAddress,
        messageId,
        deliveryKey,
        frame,
        target,
        false,
        runGrants,
      );
      const current = addressIndex.get(agentAddress);
      if (current === undefined || !connections.has(current))
        retainPendingMailForAddress(agentAddress);
      return true;
    }
  }

  async function sendWorkflowRunDispatchToAllocation(
    target: AllocatedSidecarTarget,
    agentAddress: string,
    runId: string,
    stepGrants: RunGrantsFrame["stepGrants"],
    rawMessage: string,
    authenticatedSender: string,
    messageId: string,
    signal?: AbortSignal,
  ): Promise<void> {
    signal?.throwIfAborted();
    const { ws, conn } = await getAllocatedConnection(target, "routing");
    signal?.throwIfAborted();
    if (
      addressIndex.get(agentAddress) !== ws ||
      conn.workflowAddresses.get(agentAddress) !== target.allocationId
    ) {
      throw new Error(
        `Address ${agentAddress} is not routed on allocation ${target.allocationId}`,
      );
    }
    // authenticatedSender is the sender persisted at enqueue on the dispatch
    // row (the triggering principal's hub-verified address); the caller reads
    // it from that row. It is never the message's MIME From.
    //
    // Resolve its key here, at dispatch (redelivery) time, from that persisted
    // address, to co-deliver on the run's grants barrier so the recipient
    // caches the sender's current hub-held key. A run sender's key changes
    // only when its sidecar is replaced, and the hub vouches for no retired
    // key; a user sender's key rotating mid-flight would
    // leave the fixed signed bytes checked against the new key, which the
    // recipient logs as unverifiable. Null when unresolvable (no resolver
    // wired, or the sender has no durable key). The lookup contract (see
    // SidecarLookups.resolveSenderKey) is best-effort and never throws, so
    // resolving ahead of the run.grants send cannot block it.
    const authenticatedSenderPublicKey =
      lookups.resolveSenderKey !== undefined
        ? await lookups.resolveSenderKey(authenticatedSender)
        : null;
    signal?.throwIfAborted();
    // Co-deliver the resolved key on the run's grants barrier, omitting a null
    // key so it is never cached (see deliverMailToRecipient). The same list
    // rides the pending-mail entry so the reconnect replay carries it too.
    const senderIdentities =
      authenticatedSenderPublicKey !== null
        ? [
            {
              address: authenticatedSender,
              publicKey: authenticatedSenderPublicKey,
            },
          ]
        : undefined;
    const runGrants = {
      runId,
      stepGrants: await currentTriggerGrants(runId, stepGrants),
      ...(senderIdentities !== undefined ? { senderIdentities } : {}),
    };
    // Loaded at send time, never persisted with the dispatch row: the run's
    // tokens ride every barrier, including a redelivery.
    const credentials = await loadRunCredentials(runId);
    const deliveryKey = await deriveDeliveryKey(authenticatedSender, messageId);
    signal?.throwIfAborted();
    const frame: MailInboundFrame = {
      type: "mail.inbound",
      agentAddress,
      generation: target.generation,
      rawMessage,
      authenticatedSender,
      messageId,
    };
    await withWorkflowWorkAdmission(
      ws,
      conn,
      agentAddress,
      () => {
        conn.send({
          type: "run.grants",
          agentAddress,
          generation: target.generation,
          ...runGrants,
          ...(credentials !== null ? { credentials } : {}),
        });
        conn.send(frame);
        trackPendingMail(
          agentAddress,
          messageId,
          deliveryKey,
          frame,
          target,
          true,
          runGrants,
        );
        return true;
      },
      signal,
    );
  }

  // The deploy in flight for a reply's address on this connection, when the
  // reply answers it: the one with the reply's request id and generation.
  function deployAnsweredBy(
    ws: WsHandle,
    frame: AgentDeployAckFrame | AgentDeployErrorFrame,
  ):
    | PendingEntry<string, string, PendingDeploy, DeploymentRejectedError>
    | undefined {
    const req = pendingDeploys.get(frame.agentAddress);
    return req?.ws === ws &&
      req.meta.requestId === frame.requestId &&
      req.meta.generation === frame.generation
      ? req
      : undefined;
  }

  function handleDeployAck(ws: WsHandle, frame: AgentDeployAckFrame): void {
    connections.get(ws)?.unansweredDeploys.delete(frame.requestId);
    if (deployAnsweredBy(ws, frame) === undefined) {
      logger.warn`Ignoring agent.deploy.ack ${frame.requestId} for ${frame.agentAddress} generation ${String(frame.generation)}: it answers no deploy in flight on this connection`;
      return;
    }
    pendingDeploys.resolve(frame.agentAddress, frame.publicKey);
  }

  function rejectDeployPendingFromFrame(
    ws: WsHandle,
    frame: AgentDeployErrorFrame,
  ): void {
    connections.get(ws)?.unansweredDeploys.delete(frame.requestId);
    if (deployAnsweredBy(ws, frame) === undefined) {
      logger.warn`Ignoring agent.deploy.error ${frame.requestId} for ${frame.agentAddress} generation ${String(frame.generation)}: it answers no deploy in flight on this connection: ${frame.error.code}: ${frame.error.message}`;
      return;
    }
    pendingDeploys.reject(
      frame.agentAddress,
      frame.error.code === "capacity_full"
        ? new DeploymentRejectedError(frame.error.code, frame.error.message)
        : frame.error.message,
    );
  }

  function sendAgentDeployOnConnection(
    ws: WsHandle,
    conn: SidecarConnection,
    target: AllocatedSidecarTarget,
    agentAddress: string,
    config: AgentDeployFrame["config"],
    workflow: AgentDeployFrame["workflow"],
  ): Promise<{ publicKey: string }> {
    if (pendingDeploys.has(agentAddress)) {
      throw deployFrameFailure(
        `Deploy already in progress for agent "${agentAddress}"`,
        false,
      );
    }

    conn.workflowAddresses.set(agentAddress, target.allocationId);
    addressIndex.set(agentAddress, ws);

    const requestId = nextRequestId();
    const response = Promise.withResolvers<{ publicKey: string }>();
    // Every failure removes the provisional route. Only an explicit rejection
    // proves the sidecar did not start; other replies and timeouts stay uncertain.
    pendingDeploys.register(
      agentAddress,
      ws,
      {
        timeoutMs: requestTimeoutMs,
        timeoutMessage: `Deploy of "${agentAddress}" timed out after ${requestTimeoutMs}ms`,
        resolve(publicKey) {
          response.resolve({ publicKey });
        },
        reject(error) {
          if (addressIndex.get(agentAddress) === ws) {
            conn.workflowAddresses.delete(agentAddress);
            addressIndex.delete(agentAddress);
          }
          // The deployment's owner settles any pre-ack sender mail parked on
          // this address once it knows the outcome.
          response.reject(
            typeof error === "string" ? deployFrameFailure(error, true) : error,
          );
        },
      },
      { requestId, generation: target.generation },
    );

    try {
      conn.send({
        type: "agent.deploy",
        requestId,
        agentAddress,
        generation: target.generation,
        config: { sessionId: config.sessionId },
        workflow,
      });
      conn.unansweredDeploys.set(requestId, agentAddress);
    } catch (cause) {
      // Throw synchronously on a proven-unsent frame. Returning the response
      // promise below is the caller's evidence that the send took place.
      pendingDeploys.delete(agentAddress);
      if (addressIndex.get(agentAddress) === ws) {
        conn.workflowAddresses.delete(agentAddress);
        addressIndex.delete(agentAddress);
      }
      throw deployFrameFailure(
        `Deploy of "${agentAddress}" failed to send: ${cause instanceof Error ? cause.message : String(cause)}`,
        false,
        cause,
      );
    }
    return response.promise;
  }

  async function sendAgentDeployToAllocation(
    target: AllocatedSidecarTarget,
    agentAddress: string,
    config: AgentDeployFrame["config"],
    workflow: AgentDeployFrame["workflow"],
    signal?: AbortSignal,
    beforeSend?: () => Promise<void>,
  ): Promise<{ publicKey: string }> {
    let response: Promise<{ publicKey: string }> | undefined;
    try {
      signal?.throwIfAborted();
      const { ws, conn, binding } = await getAllocatedConnection(
        target,
        "routing",
      );
      signal?.throwIfAborted();
      if (agentAddress !== binding.workflowRunAddress) {
        throw new Error(
          `Allocation ${target.allocationId} cannot deploy unrelated address ${agentAddress}`,
        );
      }
      const existing = addressIndex.get(agentAddress);
      if (existing !== undefined && existing !== ws) {
        throw new Error(
          `Deployment ${agentAddress} is already routed to another sidecar`,
        );
      }
      if (pendingDeploys.has(agentAddress))
        throw new Error(
          `Deploy already in progress for agent "${agentAddress}"`,
        );
      // The sidecar may still be tearing down a copy of this address it was
      // told to undeploy, and anything that copy sends names the same address.
      // Routing the address back before the answer would credit it all here.
      await undeployAnswered(conn, agentAddress, signal);
      signal?.throwIfAborted();
      await beforeSend?.();
      await withAllocationWorkAdmission(
        ws,
        binding,
        () => {
          response = sendAgentDeployOnConnection(
            ws,
            conn,
            target,
            agentAddress,
            config,
            workflow,
          );
          // Own an early ack rejection while the admission transaction ends.
          void response.catch(() => undefined);
          return true;
        },
        signal,
      );
      if (response === undefined)
        throw new Error("Workflow deploy was not sent");
    } catch (cause) {
      // A failed transaction response cannot roll back a frame already sent.
      throw deployFrameFailure(
        cause instanceof Error ? cause.message : String(cause),
        response !== undefined,
        cause,
      );
    }
    // Never hold the lifecycle locks while waiting for the worker's reply.
    return response;
  }

  function sendProbeOnConnection(
    ws: WsHandle,
    conn: SidecarConnection,
    probeId: string,
    args: SendProbeArgs,
  ): Promise<WorkflowProbeResult> {
    const requestId = nextRequestId();

    return new Promise<WorkflowProbeResult>((resolve, reject) => {
      pendingProbes.register(
        requestId,
        ws,
        {
          timeoutMs: probeTimeoutMs,
          timeoutMessage: `Probe ${requestId} timed out after ${probeTimeoutMs}ms`,
          resolve,
          reject(error: string) {
            reject(new Error(error));
          },
        },
        probeId,
      );

      conn.send({
        type: "workflow.probe.request",
        requestId,
        source: args.source,
        closure: args.closure,
        entry: args.entry,
        ...(args.assets !== undefined ? { assets: args.assets } : {}),
      });
    });
  }

  async function sendProbeToAllocation(
    target: AllocatedSidecarTarget,
    args: SendProbeArgs,
  ): Promise<WorkflowProbeResult> {
    const { ws, conn } = await getProvisionedConnection(target, "routing");
    return sendProbeOnConnection(ws, conn, target.allocationId, args);
  }

  function detachAllocation(target: AllocatedSidecarTarget): void {
    const current = allocatedConnections.get(target.allocationId);
    if (
      current === undefined ||
      current.identity.generation !== target.generation
    ) {
      return;
    }
    detachBinding(current.ws, target.allocationId, "It was released", {
      undeploy: true,
    });
  }

  async function handleWorkflowControlAck(
    ws: WsHandle,
    frame: WorkflowControlAckFrame,
  ): Promise<void> {
    const entry = pendingWorkflowControls.get(frame.requestId);
    if (entry === undefined || entry.ws !== ws) return;
    entry.meta.answered();
    const fail = (error: Error) => {
      pendingWorkflowControls.delete(frame.requestId);
      entry.meta.fail(error);
    };
    try {
      const current = await getAllocatedConnection(
        entry.meta,
        entry.meta.terminal ? "retention-transition" : "routing",
      );
      if (current.ws !== ws) return;
    } catch (cause) {
      // A failed lookup leaves the stop unknown, not refused. The caller
      // retries, and the worker acknowledges a repeated stop.
      fail(
        cause instanceof SidecarIdentityValidationError
          ? cause
          : new WorkflowControlUnreachableError(
              "Workflow control allocation changed",
              cause,
            ),
      );
      return;
    }
    if (pendingWorkflowControls.get(frame.requestId) !== entry) return;
    if (frame.error !== undefined)
      fail(
        frame.error === WORKFLOW_CONTROL_INITIALIZING_ERROR
          ? new WorkflowControlInitializingError()
          : frame.quietForMs !== undefined &&
              (entry.meta.action === "standby-if-idle" ||
                entry.meta.action === "idle-check")
            ? new WorkflowControlNotIdleError(frame.error, frame.quietForMs)
            : new WorkflowControlRejectedError(frame.error),
      );
    else {
      if (entry.meta.action === "retain") {
        if (frame.retention === undefined) {
          fail(new WorkflowControlRejectedError("Retention was not confirmed"));
          return;
        }
        // A durable kept decision frees active capacity independently of the
        // earlier history receives that may still be settling on the Hub.
        const retained = connectionRetention.get(ws) ?? new Map();
        retained.set(entry.meta.agentAddress, {
          generation: entry.meta.generation,
          retention: frame.retention,
        });
        connectionRetention.set(ws, retained);
        removeRoute(ws, entry.meta.agentAddress);
      }
      const isStandby =
        entry.meta.action === "standby" ||
        entry.meta.action === "standby-if-idle" ||
        entry.meta.action === "pause";
      if (
        entry.meta.action === "stop" ||
        entry.meta.action === "retain" ||
        isStandby
      ) {
        // A live stop or a standby request waits for the worker's tips.
        // Terminal controls follow the admission cutoff instead: later history
        // cannot change an ended run. A stop and a retention wait for earlier
        // accepted writes before fencing further packs; a worker in standby
        // keeps its routes.
        let unreceived: string | null = null;
        let unreceivedCause: unknown;
        if (
          stoppedAllocations.get(entry.meta.allocationId) !==
          entry.meta.generation
        ) {
          if (entry.meta.terminal) {
            unreceived = "the Hub has not finalized the terminal run's history";
            if (lookups.isWorkflowRunHistoryFinal !== undefined) {
              try {
                if (
                  await lookups.isWorkflowRunHistoryFinal({
                    kind: "allocated",
                    allocationId: entry.meta.allocationId,
                    anchorRunId: entry.meta.runId,
                    agentAddress: entry.meta.agentAddress,
                    generation: entry.meta.generation,
                  })
                )
                  unreceived = null;
              } catch (cause) {
                unreceived = `the Hub cannot confirm final history: ${cause instanceof Error ? cause.message : String(cause)}`;
                unreceivedCause = cause;
              }
            }
          } else {
            unreceived = await findUnreceivedWorkflowHistory(
              entry.meta.agentAddress,
              frame.refTips,
            );
          }
        }
        // History lookup can outlive the request, connection, or release fence.
        if (pendingWorkflowControls.get(frame.requestId) !== entry) return;
        const current = allocatedConnections.get(entry.meta.allocationId);
        if (
          current?.ws !== ws ||
          current.identity.generation !== entry.meta.generation ||
          !isFencedAsCurrent(current.identity)
        ) {
          fail(
            new WorkflowControlUnreachableError(
              "Workflow control allocation changed",
            ),
          );
          return;
        }
        if (unreceived !== null) {
          fail(
            new WorkflowControlHistoryPendingError(
              unreceived,
              unreceivedCause === undefined
                ? undefined
                : { cause: unreceivedCause },
            ),
          );
          return;
        }
        if (!isStandby) {
          stoppedAllocations.set(
            entry.meta.allocationId,
            entry.meta.generation,
          );
          removeRoute(ws, entry.meta.agentAddress);
        }
      }
      pendingWorkflowControls.resolve(frame.requestId, {
        ...(entry.meta.action === "retain" && frame.retention !== undefined
          ? { retention: frame.retention }
          : {}),
        ...(isStandby && frame.wakeAt !== undefined
          ? { wakeAt: frame.wakeAt }
          : {}),
      });
    }
  }

  // A stop keeps its first error and when it was first reported, whichever
  // connection or frame carries it later, so a reconnect cannot restart the
  // wait for its history. The tips are the latest the sidecar reported.
  function noteReportedStop(
    binding: Extract<SidecarAuthIdentity, { kind: "allocated" }>,
    error: string,
    refTips?: WorkflowRunRefTips,
  ): void {
    const previous = reportedStops.get(binding.allocationId);
    const first =
      previous?.generation === binding.generation ? previous : undefined;
    const tips = refTips ?? first?.refTips;
    reportedStops.set(binding.allocationId, {
      generation: binding.generation,
      address: binding.workflowRunAddress,
      error: first?.error ?? error,
      reportedAt: first?.reportedAt ?? now(),
      ...(tips !== undefined ? { refTips: tips } : {}),
    });
  }

  // A deployment stopped though the Hub did not stop it. A current
  // generation's stays unrouted, as a stopped one a hello reports does, and
  // the reconciler fails it once the Hub holds the history the stopped copy
  // reported, or once it stops waiting for it. Cleanup bindings leave removal
  // to the reconciler; any other stopped incarnation is undeployed.
  function handleDeploymentStopped(
    ws: WsHandle,
    frame: DeploymentStoppedFrame,
  ): void {
    const conn = connections.get(ws);
    if (conn === undefined) return;
    // Cleanup bindings retain access for the reconciler's acknowledged removal.
    if (
      [...conn.bindings.values()].some(
        (binding) =>
          binding.kind === "cleanup" &&
          binding.workflowRunAddress === frame.agentAddress &&
          binding.generation >= frame.generation &&
          isFencedAsCurrent(binding),
      )
    )
      return;
    const binding = deploymentBinding(conn, frame.agentAddress);
    if (
      binding?.generation !== frame.generation ||
      !isFencedAsCurrent(binding)
    ) {
      sendUndeploy(
        conn,
        { address: frame.agentAddress, generation: frame.generation },
        "The Hub does not keep this incarnation on this sidecar",
        { waitable: binding !== undefined },
      );
      return;
    }
    removeRoute(ws, frame.agentAddress);
    noteReportedStop(binding, frame.error, frame.refTips);
    events.emit("deployment.stopped", {
      allocationId: binding.allocationId,
      generation: binding.generation,
    });
  }

  // A child in standby that an input woke. Only the current generation's report
  // counts.
  function handleDeploymentWoken(
    ws: WsHandle,
    frame: DeploymentWokenFrame,
  ): void {
    const conn = connections.get(ws);
    if (conn === undefined) return;
    const binding = deploymentBinding(conn, frame.agentAddress);
    if (binding?.generation !== frame.generation || !isFencedAsCurrent(binding))
      return;
    events.emit("deployment.standby", {
      allocationId: binding.allocationId,
      generation: binding.generation,
      inStandby: false,
      reason: frame.reason,
    });
  }

  // Describes the first ref whose reported tip the Hub does not hold, or
  // returns null when the Hub holds the worker's whole history.
  async function findUnreceivedWorkflowHistory(
    agentAddress: string,
    reported: WorkflowRunRefTips | undefined,
  ): Promise<string | null> {
    if (reported === undefined) return "the worker did not report its ref tips";
    if (lookups.readWorkflowRunRefTips === undefined)
      return "the Hub cannot read workflow history";
    let received: WorkflowRunRefTips;
    try {
      received = await lookups.readWorkflowRunRefTips(agentAddress, {
        durable: true,
      });
    } catch (cause) {
      return `the Hub cannot read workflow history: ${cause instanceof Error ? cause.message : String(cause)}`;
    }
    for (const [ref, tip] of Object.entries(received)) {
      const reportedTip = reported[ref];
      if (reportedTip !== tip)
        return `${ref} is at ${tip ?? "no commit"} on the Hub and ${reportedTip ?? "no commit"} on the worker`;
    }
    return null;
  }

  async function sendWorkflowControl(
    target: AllocatedSidecarTarget,
    command: WorkflowControlCommand,
    timeoutMs: number,
  ): Promise<void> {
    await requestWorkflowControl(target, command, timeoutMs);
  }

  async function putAllocationInStandby(
    target: AllocatedSidecarTarget,
    mode: "standby" | "pause",
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<{ readonly wakeAt?: string }> {
    const result = await sendStandbyControl(
      target,
      { action: mode },
      timeoutMs,
      {
        untilAnswered: true,
        ...(onAnswered !== undefined ? { onAnswered } : {}),
      },
    );
    return result.wakeAt === undefined ? {} : { wakeAt: result.wakeAt };
  }

  async function putAllocationInStandbyIfIdle(
    target: AllocatedSidecarTarget,
    minQuietMs: number,
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<{ readonly wakeAt?: string }> {
    const result = await sendStandbyControl(
      target,
      { action: "standby-if-idle", minQuietMs },
      timeoutMs,
      onAnswered !== undefined ? { onAnswered } : {},
    );
    return result.wakeAt === undefined ? {} : { wakeAt: result.wakeAt };
  }

  async function checkAllocationIdle(
    target: AllocatedSidecarTarget,
    minQuietMs: number,
    timeoutMs: number,
  ): Promise<void> {
    await sendStandbyControl(
      target,
      { action: "idle-check", minQuietMs },
      timeoutMs,
      {},
    );
  }

  async function wakeAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    onAnswered?: () => void,
  ): Promise<void> {
    await sendStandbyControl(
      target,
      { action: "wake" },
      timeoutMs,
      onAnswered !== undefined ? { onAnswered } : {},
    );
  }

  // A deployment's standby and wake commands go out in the order they were
  // asked for, so a wake reaches the sidecar after the standby request it
  // abandons. Each waits only for the frame before it to go out, not for its
  // answer.
  async function sendStandbyControl(
    target: AllocatedSidecarTarget,
    control:
      | { action: "standby" | "pause" }
      | { action: "standby-if-idle" | "idle-check"; minQuietMs: number }
      | { action: "wake" },
    timeoutMs: number,
    opts: {
      untilAnswered?: boolean;
      onAnswered?: () => void;
    },
  ): Promise<WorkflowControlResult> {
    const { action } = control;
    const key = `${target.allocationId}:${String(target.generation)}`;
    const previous = standbySends.get(key) ?? Promise.resolve();
    const sent = Promise.withResolvers<undefined>();
    const tail = previous.then(() => sent.promise);
    standbySends.set(key, tail);
    let answer: Promise<WorkflowControlResult> | undefined;
    try {
      await previous;
      const connection = await routingConnection(target);
      const sendOnConnection = (): true => {
        // The connection can have closed since the lookup, and its close
        // sweep never finds a request registered after it.
        const held = allocatedConnections.get(target.allocationId);
        if (
          held?.ws !== connection.ws ||
          held.identity.generation !== target.generation ||
          connections.get(connection.ws) !== connection.conn ||
          connection.conn.bindings.get(target.allocationId) !==
            connection.binding ||
          allocationFences.get(target.allocationId)?.generation !==
            target.generation
        ) {
          throw new WorkflowControlUnreachableError(
            `Allocated sidecar connection changed for allocation ${target.allocationId}`,
          );
        }
        const command: WorkflowControlFramePayload =
          control.action === "standby-if-idle" ||
          control.action === "idle-check"
            ? {
                runId: connection.binding.anchorRunId,
                agentAddress: connection.binding.workflowRunAddress,
                action: control.action,
                minQuietMs: control.minQuietMs,
                reason:
                  control.action === "idle-check"
                    ? "Check whether the deployment's runs have waited long enough for standby"
                    : "Put the deployment's workflow child in standby if its runs have waited long enough",
              }
            : {
                runId: connection.binding.anchorRunId,
                agentAddress: connection.binding.workflowRunAddress,
                action: control.action,
                reason:
                  control.action === "wake"
                    ? "Wake the deployment's workflow child"
                    : control.action === "pause"
                      ? "Pause the deployment's workflow child"
                      : "Put the deployment's workflow child in standby",
              };
        answer = sendWorkflowControlOnConnection(
          connection,
          target,
          command,
          timeoutMs,
          { terminal: false, ...opts },
        );
        // Own an early rejection until the caller awaits `answer`.
        void answer.catch(() => undefined);
        return true;
      };
      if (action === "standby-if-idle" || action === "idle-check") {
        // The anchor lock orders a wake against a cancellation. Neither of
        // these can start a child, and both go out on every check, so they
        // do not take it.
        sendOnConnection();
      } else {
        // Sent under the anchor lock, so a wake never starts a child whose run
        // a cancellation or expiry already ended.
        await withAllocationWorkAdmission(
          connection.ws,
          connection.binding,
          sendOnConnection,
        ).catch((cause: unknown) => {
          // The lock only orders the send against a cancellation or expiry, so
          // once the frame is out its answer stands.
          if (answer === undefined) throw cause;
          logger.warn`Workflow ${action} for allocation ${target.allocationId} was sent, but its admission did not end cleanly: ${cause instanceof Error ? cause.message : String(cause)}`;
        });
      }
      if (answer === undefined)
        throw new Error(`Workflow ${action} was not sent`);
    } finally {
      sent.resolve(undefined);
      void tail.then(() => {
        if (standbySends.get(key) === tail) standbySends.delete(key);
      });
    }
    return answer;
  }

  async function retainAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
  ): Promise<DeploymentRetention> {
    const connection = await getAllocatedConnection(target, "retention");
    return retainOnConnection(connection, target, timeoutMs);
  }

  async function retainOnConnection(
    connection: Awaited<ReturnType<typeof getAllocatedConnection>>,
    target: AllocatedSidecarTarget,
    timeoutMs: number,
  ): Promise<DeploymentRetention> {
    const { ws, binding } = connection;
    const confirmed = getAllocationRetention(target);
    if (
      confirmed !== undefined &&
      stoppedAllocations.get(target.allocationId) === target.generation
    )
      return confirmed;
    const held = retainingAllocations.get(target.allocationId);
    if (held?.ws === ws && held.generation === target.generation)
      return held.result;
    const result = sendWorkflowControlOnConnection(
      connection,
      target,
      {
        runId: binding.anchorRunId,
        agentAddress: binding.workflowRunAddress,
        action: "retain",
        reason: "The deployment ended; retain its stopped copy",
      },
      timeoutMs,
      { terminal: true },
    ).then(({ retention }) => {
      if (retention === undefined)
        throw new WorkflowControlRejectedError("Retention was not confirmed");
      return retention;
    });
    const request = { ws, generation: target.generation, result };
    retainingAllocations.set(target.allocationId, request);
    try {
      return await result;
    } finally {
      if (retainingAllocations.get(target.allocationId) === request)
        retainingAllocations.delete(target.allocationId);
    }
  }

  // The connection a control goes out on; unreachable while the sidecar has
  // none for the allocation.
  async function routingConnection(
    target: AllocatedSidecarTarget,
  ): Promise<Awaited<ReturnType<typeof getAllocatedConnection>>> {
    try {
      return await getAllocatedConnection(target, "routing");
    } catch (cause) {
      if (cause instanceof SidecarIdentityValidationError) throw cause;
      if (cause instanceof SidecarNotConnectedError)
        throw new WorkflowControlNotConnectedError(cause);
      throw new WorkflowControlUnreachableError(
        cause instanceof Error ? cause.message : String(cause),
        cause,
      );
    }
  }

  async function requestWorkflowControl(
    target: AllocatedSidecarTarget,
    command: WorkflowControlFramePayload,
    timeoutMs: number,
  ): Promise<WorkflowControlResult> {
    return sendWorkflowControlOnConnection(
      await routingConnection(target),
      target,
      command,
      timeoutMs,
      { terminal: false },
    );
  }

  function sendWorkflowControlOnConnection(
    connection: Awaited<ReturnType<typeof getAllocatedConnection>>,
    target: AllocatedSidecarTarget,
    command: WorkflowControlFramePayload,
    timeoutMs: number,
    {
      terminal,
      untilAnswered = false,
      onAnswered,
    }: { terminal: boolean; untilAnswered?: boolean; onAnswered?: () => void },
  ): Promise<WorkflowControlResult> {
    const { ws, conn, binding } = connection;
    if (
      command.agentAddress !== binding.workflowRunAddress ||
      command.runId !== binding.anchorRunId
    ) {
      throw new Error(
        "Workflow control does not target the allocation's anchor run",
      );
    }
    const requestId = nextRequestId();
    const timeoutMessage = `Workflow control ${requestId} timed out`;
    const unconfirmedMessage = `Workflow control ${requestId} was acknowledged but not processed in time`;
    return new Promise<WorkflowControlResult>((resolve, reject) => {
      let cancelProcessing: (() => void) | undefined;
      let answered = false;
      const settle = () => {
        cancelProcessing?.();
      };
      pendingWorkflowControls.register(
        requestId,
        ws,
        {
          timeoutMs: untilAnswered ? null : timeoutMs,
          timeoutMessage,
          resolve: (retention) => {
            settle();
            resolve(retention);
          },
          // The tracker reports timeouts, disconnect sweeps, send failures,
          // and the processing limit as strings. Only a timeout shows the live
          // connection stayed silent.
          reject: (error) => {
            settle();
            reject(
              error === timeoutMessage
                ? [...conn.unansweredDeploys.values()].includes(
                    command.agentAddress,
                  )
                  ? new WorkflowControlInitializingError()
                  : new WorkflowControlTimeoutError(error)
                : error === unconfirmedMessage
                  ? new WorkflowControlUnconfirmedError(error)
                  : new WorkflowControlUnreachableError(error),
            );
          },
        },
        {
          ...target,
          agentAddress: command.agentAddress,
          runId: command.runId,
          action: command.action,
          terminal,
          fail: (error) => {
            settle();
            reject(error);
          },
          received: () => {
            const entry = pendingWorkflowControls.get(requestId);
            if (entry === undefined || cancelProcessing !== undefined) return;
            entry.cancelTimeout();
            cancelProcessing = scheduleTimeout(() => {
              pendingWorkflowControls.reject(requestId, unconfirmedMessage);
            }, timeoutMs);
          },
          answered: () => {
            if (answered) return;
            answered = true;
            onAnswered?.();
          },
        },
      );
      try {
        conn.send({
          type: "workflow.control",
          requestId,
          generation: target.generation,
          ...command,
        });
      } catch (error) {
        pendingWorkflowControls.reject(
          requestId,
          error instanceof Error ? error.message : String(error),
        );
      }
    });
  }

  function sendAgentUndeploy(
    agentAddress: string,
    reason: string,
  ): Promise<void> {
    const routed = routedIncarnation(agentAddress);
    if (routed === undefined) {
      return Promise.reject(
        new Error(`No sidecar connected for agent "${agentAddress}"`),
      );
    }
    const { ws, conn, binding } = routed;
    return requestUndeploy({
      ws,
      conn,
      agentAddress,
      generation: binding.generation,
      reason,
      timeoutMs: requestTimeoutMs,
    });
  }

  function getCleanupConnection(
    target: AllocatedSidecarTarget,
  ): object | undefined {
    const current = allocatedConnections.get(target.allocationId);
    return allocationFences.get(target.allocationId)?.generation ===
      target.generation &&
      current?.identity.kind === "cleanup" &&
      current.identity.generation === target.generation
      ? current.ws
      : undefined;
  }

  async function undeployAllocation(
    target: AllocatedSidecarTarget,
    timeoutMs: number,
    signal: AbortSignal,
    expectedConnection: object,
    onSent: () => void,
  ): Promise<void> {
    signal.throwIfAborted();
    const { ws, conn, binding } = await getProvisionedConnection(
      target,
      "cleanup",
    );
    if (binding.kind !== "cleanup") {
      throw new Error(
        `Allocation ${target.allocationId} is not being cleaned up`,
      );
    }
    if (ws !== expectedConnection) {
      throw new Error("Cleanup connection changed before the request was sent");
    }
    await requestUndeploy({
      ws,
      conn,
      agentAddress: binding.workflowRunAddress,
      generation: binding.generation,
      reason: "The allocation is being released",
      timeoutMs,
      target,
      signal,
      onSent,
    });
  }

  function requestUndeploy(args: {
    ws: WsHandle;
    conn: SidecarConnection;
    agentAddress: string;
    generation: number;
    reason: string;
    timeoutMs: number;
    signal?: AbortSignal;
    target?: AllocatedSidecarTarget;
    onSent?: () => void;
  }): Promise<void> {
    const {
      ws,
      conn,
      agentAddress,
      generation,
      reason,
      timeoutMs,
      signal,
      target,
    } = args;
    signal?.throwIfAborted();
    if (pendingUndeploys.has(agentAddress)) {
      return Promise.reject(
        new Error(`Undeploy of ${agentAddress} is already pending`),
      );
    }
    const requestId = nextRequestId();
    return new Promise<void>((resolve, reject) => {
      const finish = () => {
        signal?.removeEventListener("abort", onAbort);
        if (target === undefined) removeRoute(ws, agentAddress);
      };
      const onAbort = () => {
        if (pendingUndeploys.get(agentAddress)?.meta.requestId !== requestId)
          return;
        pendingUndeploys.delete(agentAddress);
        finish();
        reject(
          signal?.reason instanceof Error
            ? signal.reason
            : new Error("Cleanup aborted"),
        );
      };
      pendingUndeploys.register(
        agentAddress,
        ws,
        {
          timeoutMs,
          timeoutMessage: `Undeploy of "${agentAddress}" timed out after ${timeoutMs}ms`,
          resolve() {
            finish();
            resolve();
          },
          reject(error: string) {
            finish();
            reject(new Error(error));
          },
        },
        { requestId, generation, ...(target !== undefined ? { target } : {}) },
      );
      signal?.addEventListener("abort", onAbort, { once: true });
      try {
        conn.send({
          type: "agent.undeploy",
          requestId,
          agentAddress,
          generation,
          reason,
        });
        args.onSent?.();
        noteUndeploying(conn, agentAddress, requestId);
      } catch (error) {
        pendingUndeploys.reject(
          agentAddress,
          error instanceof Error ? error.message : String(error),
        );
      }
    });
  }

  function removeRoute(ws: WsHandle, agentAddress: string): void {
    if (addressIndex.get(agentAddress) === ws) {
      addressIndex.delete(agentAddress);
      retainPendingMailForAddress(agentAddress);
    }
    connections.get(ws)?.workflowAddresses.delete(agentAddress);
  }

  function dispatchToSubscribers(agentAddress: string, event: unknown): void {
    const subs = agentSubscribers.get(agentAddress);
    if (subs === undefined) return;
    for (const cb of [...subs]) {
      try {
        cb(event);
      } catch (err) {
        logger.warn`Agent subscriber threw: ${err instanceof Error ? err.message : String(err)}`;
      }
    }
  }

  function subscribeAgent(
    agentAddress: string,
    callback: (event: unknown) => void,
  ): () => void {
    let subs = agentSubscribers.get(agentAddress);
    if (subs === undefined) {
      subs = new Set();
      agentSubscribers.set(agentAddress, subs);
    }
    subs.add(callback);
    return () => {
      const current = agentSubscribers.get(agentAddress);
      if (current === undefined) return;
      current.delete(callback);
      if (current.size === 0) {
        agentSubscribers.delete(agentAddress);
      }
    };
  }

  function getConnectedSidecars(): string[] {
    return Array.from(connections.values()).map((c) => c.sidecarId);
  }

  function getRoutableAddresses(): string[] {
    return Array.from(addressIndex.keys());
  }

  function getConnectorState(
    agentAddress: string,
  ): ConnectorThreadState | null {
    return connectorStates.get(agentAddress) ?? null;
  }

  async function sendCredentialsUpdate(
    agentAddress: string,
    delivery: CredentialDelivery,
    revoke?: string[],
  ): Promise<void> {
    await sendRequest(agentAddress, (requestId, generation) => ({
      type: "credentials.update",
      requestId,
      agentAddress,
      generation,
      delivery,
      ...(revoke !== undefined ? { revoke } : {}),
    }));
  }

  // No lifecycle admission: the frame can only carry the run's current
  // grants, and a run that is stopping still runs its child, which must lose
  // a revoked grant too. The sidecar drops a frame for a stale generation.
  async function sendRunGrants(agentAddress: string): Promise<boolean> {
    const runId = parseRunAddress(agentAddress)?.runId;
    if (runId === undefined) return false;
    const route = routedIncarnation(agentAddress);
    if (route === undefined) return false;
    const frame = await signalGrantsFrame(
      agentAddress,
      route.binding.generation,
      runId,
    );
    if (frame === undefined) return false;
    // The load awaited; send only on the incarnation the frame was stamped for.
    const current = routedIncarnation(agentAddress);
    if (
      current === undefined ||
      current.ws !== route.ws ||
      current.binding.generation !== route.binding.generation
    ) {
      return false;
    }
    current.conn.send(frame);
    return true;
  }

  async function sendSignalDeliver(opts: {
    agentAddress: string;
    runId: string;
    signalName: string;
    signalId: string;
    payload: unknown;
    correlationId?: string;
  }): Promise<void> {
    const routed = routedIncarnation(opts.agentAddress);
    if (routed === undefined) {
      throw new Error(
        `No sidecar connected for deployment "${opts.agentAddress}"`,
      );
    }
    const { ws, conn, binding } = routed;
    const grantsFrame = await signalGrantsFrame(
      opts.agentAddress,
      binding.generation,
      opts.runId,
    );
    await withWorkflowWorkAdmission(ws, conn, opts.agentAddress, () => {
      if (grantsFrame !== undefined) conn.send(grantsFrame);
      conn.send({
        type: "signal.deliver",
        agentAddress: opts.agentAddress,
        generation: binding.generation,
        runId: opts.runId,
        signalName: opts.signalName,
        signalId: opts.signalId,
        payload: opts.payload,
        ...(opts.correlationId !== undefined
          ? { correlationId: opts.correlationId }
          : {}),
      });
      return true;
    });
  }

  async function sendSignalDeliverToAllocation(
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
  ): Promise<void> {
    signal?.throwIfAborted();
    const { ws, conn } = await getAllocatedConnection(target, "routing");
    signal?.throwIfAborted();
    if (
      addressIndex.get(opts.agentAddress) !== ws ||
      conn.workflowAddresses.get(opts.agentAddress) !== target.allocationId
    ) {
      throw new Error(
        `Address ${opts.agentAddress} is not routed on allocation ${target.allocationId}`,
      );
    }
    const grantsFrame = await signalGrantsFrame(
      opts.agentAddress,
      target.generation,
      opts.runId,
    );
    signal?.throwIfAborted();
    await withWorkflowWorkAdmission(
      ws,
      conn,
      opts.agentAddress,
      () => {
        if (grantsFrame !== undefined) conn.send(grantsFrame);
        conn.send({
          type: "signal.deliver",
          ...opts,
          generation: target.generation,
        });
        return true;
      },
      signal,
    );
  }

  function sendDrain(opts: { agentAddress: string; deadlineMs: number }): void {
    const routed = routedIncarnation(opts.agentAddress);
    if (routed === undefined) {
      throw new Error(
        `No sidecar connected for deployment "${opts.agentAddress}"`,
      );
    }
    routed.conn.send({
      type: "drain.deliver",
      agentAddress: opts.agentAddress,
      generation: routed.binding.generation,
      deadlineMs: opts.deadlineMs,
    });
  }

  return {
    handleOpen,
    handleMessage,
    handleClose,
    routeMail,
    noteSenderDeployStarted,
    noteSenderDeploySettled,
    sendProbeToAllocation,
    detachAllocation,
    syncSidecar,
    sendAgentUndeploy,
    undeployAllocation,
    getCleanupConnection,
    sendWorkflowControl,
    putAllocationInStandby,
    putAllocationInStandbyIfIdle,
    checkAllocationIdle,
    wakeAllocation,
    getIdleStandbyCandidates,
    retainAllocation,
    getAllocationRetention,
    getRetentionCandidates,
    getSidecarInventory,
    waitForSidecarInventory,
    sendCredentialsUpdate,
    sendRunGrants,
    sendWorkflowRunPackToAllocation,
    fenceAllocation,
    retireAllocation,
    waitForAllocatedSidecar,
    isAllocatedSidecarReady,
    holdsAllocatedBinding,
    isAllocatedWorkflowActive,
    reportedDeploymentFailure,
    stoppedDeploymentHistory,
    sendAgentDeployToAllocation,
    sendWorkflowRunDispatchToAllocation,
    sendSignalDeliver,
    sendSignalDeliverToAllocation,
    sendDrain,
    subscribeAgent,
    dispatchAgentEvent: dispatchToSubscribers,
    getConnectedSidecars,
    getRoutableAddresses,
    getConnectorState,
    events,
  };
}

function utf8ByteLength(text: string): number {
  let bytes = 0;
  for (let i = 0; i < text.length; i += 1) {
    const code = text.charCodeAt(i);
    if (code < 0x80) {
      bytes += 1;
    } else if (code < 0x800) {
      bytes += 2;
    } else if (
      code >= 0xd800 &&
      code <= 0xdbff &&
      i + 1 < text.length &&
      text.charCodeAt(i + 1) >= 0xdc00 &&
      text.charCodeAt(i + 1) <= 0xdfff
    ) {
      bytes += 4;
      i += 1;
    } else {
      // BMP code points and lone surrogates (encoded as U+FFFD) take 3 bytes.
      bytes += 3;
    }
  }
  return bytes;
}
