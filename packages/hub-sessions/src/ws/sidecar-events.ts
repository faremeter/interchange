// Typed event emitter for the sidecar router.
//
// The router emits events at the points where wire-layer frame handling
// completes and a host-side decision or side effect is required.
// `emit(type, payload)` has notification semantics: each listener runs
// inside its own try/catch, and a thrown error is logged and does not
// affect other listeners or the wire layer.

import type {
  PackRejectReason,
  RunGrantsFrame,
  WorkflowRunRefTips,
} from "@intx/types/sidecar";
import type { RepoId } from "@intx/types/repo";
import type { ApprovalSnapshot } from "@intx/types/tool-execution";
import type { ConnectorThreadState } from "@intx/types/context-store";
import type { SignalKind } from "@intx/types";
import type { MatchedGrant } from "@intx/authz";
import type { ResolvedSenderPrincipal } from "@intx/db";
import type { RunCredentialsLoader } from "../run-credentials";
import type { MailAcceptCoordinate } from "@intx/types/mail-accept";
import { getLogger } from "@intx/log";

const logger = getLogger(["hub", "ws", "sidecar", "events"]);

export type SidecarMailPersistedRow = {
  id: string;
  createdAt: Date;
  direction: "inbound" | "outbound";
  runId: string | null;
  address: string;
};

export type SidecarMailPersistedPayload = SidecarMailPersistedRow & {
  raw: Uint8Array;
};

/** Authenticated connection scope attached to a workflow-run pack. */
export type WorkflowRunPackSource = {
  readonly kind: "allocated";
  readonly agentAddress: string;
  readonly allocationId: string;
  readonly anchorRunId: string;
  readonly generation: number;
};

// The code a mail-transport admission denial rejects under. Distinct from
// `insufficient_grants` (a declared requirement's authority is missing) and
// `workflow_run_terminal` (the run is settled): this one means the run's
// accept-policy does not admit the authenticated sender.
export const MAIL_ADMISSION_DENIED_CODE = "mail_admission_denied";

/**
 * Outcome of reserving a mail-triggered run's grants. `skip` means the
 * recipient names no workflow deployment; `rejected` means the deployment's
 * stable run is terminal, its requirements cannot be authorized, or the
 * sender gate refused the mail (`MAIL_ADMISSION_DENIED_CODE`: the sender is
 * not admitted, or the deployment has no mail trigger); `notReady` means
 * credential resolution is not recorded yet, so nothing was committed and
 * the caller should retry after initialization; `materialized` carries the
 * canonical persisted wire rows.
 */
export type MailTriggeredRunGrantsResult =
  | { outcome: "skip" }
  | { outcome: "rejected"; status: 403 | 409; code: string; message: string }
  | { outcome: "notReady" }
  | {
      outcome: "materialized";
      stepGrants: RunGrantsFrame["stepGrants"];
    };

export type SidecarEventMap = {
  /** Notification. Emitted for every agent.event frame the wire layer
   * decodes. The wire layer also forwards the event to in-process agent
   * subscribers registered via `router.subscribeAgent`; this event is
   * the host-side observation point. */
  "agent.event": {
    agentAddress: string;
    sessionId: string;
    event: unknown;
  };

  /** Notification. Emitted when a sidecar's connection closes, and when
   * one allocation leaves a connection that stays open for others,
   * carrying every workflow address that lost its route. */
  "sidecar.disconnect": {
    ownedAddresses: string[];
    /** Allocation generations whose current connection this was. */
    allocated: {
      allocationId: string;
      generation: number;
    }[];
  };

  /** Notification after the exact authenticated allocation generation registers. */
  "sidecar.allocated.connected": {
    allocationId: string;
    generation: number;
  };

  /**
   * Notification after the sidecar reports that the current generation's
   * deployment stopped though the Hub did not stop it.
   */
  "deployment.stopped": {
    allocationId: string;
    generation: number;
  };

  /**
   * Notification of whether the current generation's workflow child is
   * in standby, as the sidecar reports it: on every `hello` for each live
   * incarnation it routes, and when an input wakes a child in standby.
   */
  "deployment.standby": {
    allocationId: string;
    generation: number;
    inStandby: boolean;
    /** Why a child in standby runs again, when an input woke it. */
    reason?: string;
  };

  /** Notification. Emitted for mail the Hub gives up on: recipients no
   * connection routes, un-acked mail it stops redelivering that no
   * dispatch row stands behind, and mail held for a sender key that never
   * arrived. The host is free to relay it onto an external transport or
   * drop it. */
  "mail.outbound.undelivered": {
    rawMessage: string;
    recipients: string[];
  };

  /** Notification. Emitted once per row produced by the host's
   * `persistMail` lookup. The wire layer calls `persistMail` to obtain
   * the rows; this event fires for each so subscribers can react
   * per-row (e.g. dispatch a delivered event). */
  "mail.persisted": SidecarMailPersistedPayload;

  /** Notification after a sidecar confirms a mail trigger is in its durable
   * local inbox. For a provisioned worker, `allocated` identifies the exact
   * generation that acknowledged the message. This is not workflow
   * settlement; the Hub retains the payload until the Git claim-check records
   * consumption. */
  "mail.inbound.acknowledged": {
    agentAddress: string;
    messageId: string;
    /** The delivery key of the mail's authenticated sender and `messageId`. */
    deliveryKey: string;
    allocated?: {
      allocationId: string;
      anchorRunId: string;
      generation: number;
    };
  };

  /** Notification. Emitted when the sidecar reports a change to an
   * agent's connector-thread state. The wire layer caches the state
   * per agent so the host can read it via
   * `router.getConnectorState(agentAddress)`; this event is for hosts
   * that want to observe transitions directly. `connectorState` is
   * `null` when the agent has no active connector thread. */
  "connector.state.changed": {
    agentAddress: string;
    connectorState: ConnectorThreadState | null;
  };
};

export type SidecarEventType = keyof SidecarEventMap;

export type SidecarEventListener<T extends SidecarEventType> = (
  payload: SidecarEventMap[T],
) => void | Promise<void>;

export type SidecarEventEmitter = {
  on<T extends SidecarEventType>(
    type: T,
    listener: SidecarEventListener<T>,
  ): () => void;
  emit<T extends SidecarEventType>(type: T, payload: SidecarEventMap[T]): void;
};

export function createSidecarEmitter(): SidecarEventEmitter {
  const listeners: { [K in SidecarEventType]: Set<SidecarEventListener<K>> } = {
    "agent.event": new Set(),
    "sidecar.disconnect": new Set(),
    "sidecar.allocated.connected": new Set(),
    "deployment.stopped": new Set(),
    "deployment.standby": new Set(),
    "mail.outbound.undelivered": new Set(),
    "mail.persisted": new Set(),
    "mail.inbound.acknowledged": new Set(),
    "connector.state.changed": new Set(),
  };

  function on<T extends SidecarEventType>(
    type: T,
    listener: SidecarEventListener<T>,
  ): () => void {
    listeners[type].add(listener);
    return () => {
      listeners[type].delete(listener);
    };
  }

  function emit<T extends SidecarEventType>(
    type: T,
    payload: SidecarEventMap[T],
  ): void {
    const set = listeners[type];
    if (set.size === 0) return;
    for (const listener of [...set]) {
      try {
        const result = listener(payload);
        if (result instanceof Promise) {
          result.catch((err: unknown) => {
            logger.warn`Listener for ${type} threw: ${
              err instanceof Error ? err.message : String(err)
            }`;
          });
        }
      } catch (err) {
        logger.warn`Listener for ${type} threw: ${
          err instanceof Error ? err.message : String(err)
        }`;
      }
    }
  }

  return { on, emit };
}

/**
 * Outcome of a send decision for one recipient.
 *
 * `effect` is the effect of the winning `mail.send` grant across the
 * recipient's coordinates, or `null` when no grant matched (default deny).
 * An `ask` that wins is treated as no allow (`allowed: false`,
 * `effect: null`): a relay cannot satisfy an interactive prompt. `grant` is
 * the winning grant, so a caller can name the row that decided.
 */
export type MailSendResult = {
  allowed: boolean;
  effect: "allow" | "deny" | null;
  grant: MatchedGrant | null;
};

/**
 * Who sends: a deployment named by its run address (the relay path, where the
 * sidecar connection already binds the address), or a principal the caller
 * has already authenticated (the REST path).
 */
export type MailSendSender =
  | { kind: "address"; address: string }
  | { kind: "principal"; principalId: string; tenantId: string };

/**
 * The send decision for one recipient, keyed by the caller's string. A caller
 * decides on `allowed` alone. An `evaluated` decision's `effect` and `grant`
 * describe the winning grant for a log: `effect` is `null` when no grant
 * matched, and an `ask` winner is not allowed although `grant` names it. An
 * `unresolved` decision means the recipient's coordinates could not be
 * resolved, a fault and not a grant decision; it is never allowed.
 */
export type MailSendDecision =
  | ({ recipient: string; outcome: "evaluated" } & MailSendResult)
  | { recipient: string; outcome: "unresolved"; allowed: false };

export type MailSendAuthorization =
  | { ok: true; decisions: MailSendDecision[] }
  | { ok: false; reason: "sender_unresolved" };

/**
 * Decide, for each recipient of one mail, whether the sender may send it.
 * The hub implements it against its database; a fault rejects the promise,
 * and the caller then refuses every recipient.
 */
export type MailSendAuthorizer = (args: {
  sender: MailSendSender;
  recipients: readonly string[];
}) => Promise<MailSendAuthorization>;

export type SidecarLookups = {
  /** Re-resolves a reconnecting deployment's current credential delivery and
   * reconciles the child, so a credential revoked, deleted, or rotated while
   * the sidecar was disconnected is applied on reconnect (closing the offline
   * window). Keyed by the run address. Fire-and-forget: the wire layer does not
   * await it and it never throws -- a failure is logged and dropped, like the
   * best-effort source-update pushes. No-ops for a run that persisted no
   * credential refs. */
  resyncCredentials?: (agentAddress: string) => void;

  /** Loads a deployment run's hub credentials (its run tokens) by run id for
   * the placement a barrier goes to, or null when it has none there. The wire
   * layer attaches the result to each `run.grants` barrier it sends ahead of
   * a trigger mail, so a replayed barrier carries them again. Absent:
   * barriers carry no hub credentials. It may throw; the wire layer logs a
   * fault and sends the barrier without them, so a load failure never drops
   * the mail it precedes. */
  loadRunCredentials?: RunCredentialsLoader;

  /** Loads a deployment run's committed grants by run id, or null when the run
   * has no run principal. The wire layer loads them when it sends:
   *  - in a `run.grants` frame right before each `signal.deliver`, so a signal
   *    that resumes a parked run reaches the sidecar after the grants a
   *    decision committed; null sends no frame;
   *  - in the `run.grants` frame ahead of a dispatched or redelivered trigger
   *    mail, in place of the grants the trigger was enqueued with; null sends
   *    no grants, so the run fails closed.
   * Absent, or on a throw (logged): a signal goes out with no grants frame,
   * and a trigger keeps the grants it already holds. A load failure never
   * drops the signal or the mail. */
  loadRunGrants?: (
    runId: string,
  ) => Promise<RunGrantsFrame["stepGrants"] | null>;

  /** Persists a delivered outbound mail frame. Returns one row per
   * persisted record; the wire layer attaches `raw` to each row and
   * emits a `mail.persisted` event. */
  persistMail?: (args: {
    senderAddress: string;
    recipients: string[];
    raw: Uint8Array;
  }) => Promise<SidecarMailPersistedRow[]>;

  /** Resolves the hub-held public key a sender address signs with, hex-encoded,
   * or `null` when the sender has no resolvable key (a run whose deploy is not
   * yet acked, an address matching no known principal). The `mail.inbound` frame
   * carries the result so a recipient verifies the signature locally against the
   * hub-resolved key rather than the message's own spoofable From. Returns only
   * the key string, not its source, so the recipient cannot branch on sender
   * kind.
   *
   * Best-effort: this NEVER throws. A resolution fault degrades to `null`
   * (logged at ERROR by the resolver), so a key-resolution problem can never
   * block mail delivery. The strict, throwing resolver is `resolveSenderKey`
   * in `@intx/db`; the reconnect reconciliation consumes it through
   * `resolveSenderKeyStrict` below, which needs to tell a fault from a genuine
   * absence. */
  resolveSenderKey?: (address: string) => Promise<string | null>;

  /** Strict sibling of `resolveSenderKey` for the reconnect reconciliation. The
   * `hello` handler re-resolves each cached sender a hello reports and acts
   * on the three-way outcome the best-effort resolver collapses:
   *   - returns the hex key when the sender resolves -> push `sender.key.refresh`;
   *   - returns `null` for a CONFIRMED absence (no matching principal = a deleted
   *     sender) -> push `sender.key.evict`;
   *   - THROWS on a fault (ambiguous address, a keyless-principal invariant
   *     break, a DB error) -> keep the stale cached key, evict nothing.
   * Never evicting on a throw is load-bearing: dropping a live key on a
   * transient DB fault would be worse than doing nothing. Wraps the strict
   * `resolveSenderKey` in `@intx/db` (unwrapped to the key string). Note the
   * naming inversion: in `@intx/db` the STRICT resolver is `resolveSenderKey`
   * and the best-effort one is `resolveFrameSenderKey`, whereas on this lookup
   * type the best-effort field is `resolveSenderKey` and this is the strict
   * one. */
  resolveSenderKeyStrict?: (address: string) => Promise<string | null>;

  /** Resolves an authenticated mail sender to its durable identity -- its
   * principal and tenant, and its admission coordinates. Distinct from
   * `resolveSenderKey`: that one is best-effort (degrade-to-null) and yields only
   * a signing key for co-delivery; this one is the STRICT, coordinate-carrying
   * resolution admission needs, and it must NOT be sourced from the
   * degrade-to-null path.
   *
   * Returns `null` when the sender does not resolve to a concrete principal --
   * an address matching no principal, or an initialized run whose first
   * trigger has not yet linked its run principal. THROWS on a genuine
   * fault (an ambiguous address, a data-integrity break). Both a `null` and a
   * throw leave the sender with no admission coordinates at the seam, so the
   * gate never admits it. Wraps the strict `resolveSenderKey` in `@intx/db`
   * WITHOUT unwrapping to the key, keeping `senderCoordinates`' fail-closed on a
   * principal-less run.
   */
  resolveSenderPrincipal?: (
    address: string,
  ) => Promise<ResolvedSenderPrincipal | null>;

  /** Co-writes the `signal_correlation` routing row and the `approval` row
   * for a suspending workflow agent step, in one transaction. Called from
   * the `signal.correlation.register` frame handler after the wire layer has
   * confirmed the sending sidecar owns `agentAddress`. Idempotent: a
   * redelivered frame (reconnect, workflow-log replay, supervisor restart
   * re-emitting) is a no-op, not an error. The wire layer does not carry
   * `signalName`; the host derives it from `correlationId`. Resolves the
   * tenancy from the workflow deployment the address names.
   *
   * `connectionOpen` says whether the connection that carried the frame is
   * still open. The host reads it once it holds the lock that orders the
   * write against pack ingestion, and writes nothing when it had closed. */
  registerSignalCorrelation?: (args: {
    correlationId: string;
    runId: string;
    anchorRunId: string;
    agentAddress: string;
    kind: SignalKind;
    approvalSnapshot: ApprovalSnapshot;
    connectionOpen: () => boolean;
  }) => Promise<void>;

  /** Reserves a mail-triggered workflow run's grants from the receiving
   * deployment's definition, returning a discriminated result the
   * `mail.outbound` handler orders against delivery. Called for each recipient
   * that is a workflow deployment. The `runId` is the deployment's stable
   * address-derived run id.
   *
   * On `materialized`, `stepGrants` are already persisted and the caller sends
   * them ahead of the inbound mail. Reservation is idempotent on the runId, so
   * a redelivered inbound mail neither double-mints nor throws. On `skip` the
   * address names no deployed workflow deployment, so no grants are sent and
   * the mail still forwards. On `rejected` the stable run is terminal, a
   * declared requirement's authority is insufficient, or the sender gate
   * refused the mail (`mail_admission_denied`: the sender is not admitted, or
   * the deployment has no mail trigger); the caller fails the mail closed for
   * that recipient.
   *
   * `senderCoordinates` are the authenticated sender rendered as the
   * `mail.accept` admission coordinates, resolved ONCE at the seam via
   * `resolveSenderPrincipal`. The sender is not the run's invoker:
   * invoker-sourced requirements resolve against the deployment's deployer.
   * The materializer gates delivery on them: a start (first fire) is admitted
   * only when the run's staged `mail.accept` rows admit the sender, and a
   * delivery to an already-committed run is admitted only when the run's
   * collected grants do. `null` means the sender did not resolve to a concrete
   * principal, which the admission gate treats as an unknown sender and never
   * admits. */
  materializeMailTriggeredRunGrants?: (args: {
    agentAddress: string;
    runId: string;
    senderCoordinates: MailAcceptCoordinate[] | null;
  }) => Promise<MailTriggeredRunGrantsResult>;

  /**
   * Records that a live run mailed one or more parties, so their replies are
   * admitted: the dynamic `correspondent` relation. Called once per outbound
   * mail with all its recipients. It mints a `mail.accept:principal:<id>` grant
   * on the SENDING run for each recipient, only when the sending definition
   * authored the `correspondent` relation and the sending run is live; an
   * unresolvable recipient or a principal-less/terminal sender mints nothing.
   * Best-effort -- it never throws, so a mint fault never breaks delivery. */
  mintCorrespondentGrant?: (args: {
    senderAddress: string;
    recipientAddresses: string[];
  }) => Promise<void>;

  /**
   * Decides which recipients of a relayed mail its sender may send to, from
   * the sender's `mail.send` grants. The relay routes, parks, relays and
   * mints correspondent grants only for the recipients it allows. Without it
   * the relay refuses every recipient.
   */
  authorizeMailSend?: MailSendAuthorizer;

  /** Ingests a received workflow-run pack and returns whether the wire
   * layer should ack or reject the pack to the sidecar. `source` is derived
   * from the authenticated socket, never from the frame. The lookup must
   * revalidate that source against durable deployment/allocation ownership
   * before advancing the Git ref. `oldSha` is the tip of `ref` the sidecar
   * last saw on the Hub, or null when it saw none. `refTip` is the tip of
   * `ref`, or null when the ref has no tip. Only a rejection with one of
   * the three ref-transaction reasons, `incorrect_old_value`,
   * `reference_already_exists` and `reference_does_not_exist`, carries it. */
  receiveWorkflowRunPack?: (
    repoId: RepoId,
    pack: Uint8Array,
    ref: string,
    commitSha: string,
    oldSha: string | null,
    source: WorkflowRunPackSource,
  ) => Promise<
    | { accepted: true }
    | { accepted: false; reason: PackRejectReason; refTip?: string | null }
  >;

  /** Reads the Hub's tip of each authoritative ref of the deployment's
   * workflow-run repo, `null` for a ref it has not received. A stop is
   * confirmed only once the worker reports the same durable tips; a
   * `welcome` reports them to the sidecar as they stand. */
  readWorkflowRunRefTips?: (
    agentAddress: string,
    opts: { readonly durable: boolean },
  ) => Promise<WorkflowRunRefTips>;
  /**
   * Records the adapter manifest a sidecar reports it loaded, so placement
   * matches what it runs rather than what it was handed.
   */
  recordSidecarAdapterManifest?: (
    sidecarId: string,
    adapterManifestDigest: string,
  ) => Promise<void>;
  /**
   * Closes the history of a deployment whose anchor run ended, so the Hub
   * takes no more packs from `source`, once the receives that can still move
   * Git have ended. A history that drains after an end the Hub accepted from
   * it closes when the worker's tips match the Hub's, or without them after
   * `WORKFLOW_HISTORY_WAIT_MS`; one whose end the Hub decided is already
   * closed. Not closed, it says why.
   */
  closeWorkflowRunHistory?: (
    source: WorkflowRunPackSource,
    workerTips: WorkflowRunRefTips | undefined,
  ) => Promise<WorkflowRunHistoryClose>;
};

export type WorkflowRunHistoryClose =
  | { readonly closed: true }
  | { readonly closed: false; readonly reason: string };
