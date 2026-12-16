// Workflow-run pack push client.
//
// Sits between the pack-pushing substrate facade and the hub-link's
// `pushWorkflowRunPack` wire surface. The facade fires this client
// after a successful supervisor-authored `writeTreeDelta` against a
// `workflow-run` repo; the client builds the new pack via
// `RepoStore.createPack` under the supervisor principal and ships it
// over the hub link. The hub routes the pack to its workflow-run
// receiver because `repoId.kind === "workflow-run"`.
//
// The client does NOT mint a fresh signing key, transferId, or
// principal kind. The principal is the same `WorkflowRunSupervisorPrincipal`
// shape the supervisor uses for `writeTreeDelta`; the
// transferId is minted inside `HubLink.pushWorkflowRunPack`.

import { type } from "arktype";

import { getLogger } from "@intx/log";
import { PackRejectedError } from "@intx/pack-transport";
import { RefNotDurableError } from "@intx/storage-isogit";
import type { InboundDelivery } from "@intx/types/message-id";
import { CredentialDelivery } from "@intx/types/credential-delivery";
import { PackRejectReason, type WorkflowRunRefTips } from "@intx/types/sidecar";
import {
  WORKFLOW_RUN_RESTORE_REFS,
  type LocalRepoStore,
  type RepoId,
  type RepoStore,
  type WorkflowRunSupervisorPrincipal,
  type WriteResult,
} from "@intx/hub-sessions/substrate";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";

const logger = getLogger([
  "interchange",
  "sidecar",
  "workflow-run-pack-client",
]);

export type WorkflowRunPackClient = {
  /**
   * Build a pack of the workflow-run repo at `ref` and ship it to the
   * hub. Resolves on the hub's `repo.pack.ack`; rejects on
   * `repo.pack.reject`, on a disconnect that cancels the in-flight
   * transfer, or on a substrate-side `createPack` failure. The push
   * failure shape is intentionally loud per the project's
   * defensive-coding rule. A `missing_objects` reject means the hub no
   * longer holds what it acked, so the push forgets the acked tip and
   * ships the full history once before it gives up. A pack built from a
   * cursor that `current` no longer vouches for is not sent: the push
   * throws `StalePackError` instead. A refusal of the old tip that brings
   * a different tip of the ref sets the cursor to that tip, and the push
   * throws `HubRefTipAdoptedError`.
   */
  push(opts: {
    agentAddress: string;
    /** The generation of the incarnation whose commits the push ships. */
    generation: number;
    repoId: RepoId;
    ref: string;
    /** Whether the cursor the pack was built from still holds. */
    current: () => boolean;
  }): Promise<void>;
  /**
   * Seed the acknowledged-tip state after the Hub restores a ref into a fresh
   * worker. This prevents a reconnect from trying to re-send an empty delta at
   * the restored tip; the next real local commit remains incremental from it.
   */
  markRestored(repoId: RepoId, ref: string, commitSha: string): void;
  /**
   * Retire the pushes of a repository its deployment left, so an ack that
   * lands afterwards moves no cursor.
   */
  forget(repoId: RepoId): void;
};

/**
 * A push whose pack was built from a cursor that a connection opening or
 * closing, or a `welcome`, has since moved. Sending it could carry history
 * the Hub holds already, or build on a commit it no longer holds.
 */
export class StalePackError extends Error {
  constructor(repoId: RepoId, ref: string) {
    super(
      `the pack for ${repoId.id} ${ref} was built from a cursor that has since moved`,
    );
    this.name = "StalePackError";
  }
}

/**
 * A push the Hub refused because its ref does not hold the old tip the push
 * named. The refusal gave the tip the Hub holds, and the push set its cursor
 * to it, so a push built again from that cursor names the Hub's tip.
 */
export class HubRefTipAdoptedError extends Error {
  constructor(repoId: RepoId, ref: string, refTip: string | null) {
    super(
      `the hub refused the old tip of ${repoId.id} ${ref}; its tip is ${refTip ?? "none"}`,
    );
    this.name = "HubRefTipAdoptedError";
  }
}

// git's ref-transaction failures: the Hub's ref does not hold the old tip a
// push named.
const REF_TIP_REJECT_REASONS: readonly PackRejectReason[] = [
  "incorrect_old_value",
  "reference_already_exists",
  "reference_does_not_exist",
];

function isRefTipReject(err: PackRejectedError): boolean {
  const reason = PackRejectReason(err.reason);
  return (
    !(reason instanceof type.errors) && REF_TIP_REJECT_REASONS.includes(reason)
  );
}

export type CreateWorkflowRunPackClientOpts = {
  substrate: RepoStore;
  hubLink: {
    pushWorkflowRunPack(opts: {
      agentAddress: string;
      generation: number;
      repoId: RepoId;
      pack: Uint8Array;
      ref: string;
      commitSha: string;
      oldSha: string | null;
    }): Promise<void>;
  };
};

export function createWorkflowRunPackClient(
  opts: CreateWorkflowRunPackClientOpts,
): WorkflowRunPackClient {
  const { substrate, hubLink } = opts;

  // A repository's pushes share a token that `forget` retires, so a push whose
  // ack lands after the repository was forgotten writes nothing back.
  const pushTokens = new Map<string, symbol>();
  function pushToken(repoId: RepoId): symbol {
    let token = pushTokens.get(repoId.id);
    if (token === undefined) {
      token = Symbol(repoId.id);
      pushTokens.set(repoId.id, token);
    }
    return token;
  }

  return {
    markRestored(repoId, ref, commitSha) {
      if (repoId.kind !== "workflow-run") {
        throw new Error(
          `workflow-run pack client: restored repoId.kind must be "workflow-run", got ${JSON.stringify(repoId.kind)}`,
        );
      }
      substrate.commitPackedTip(repoId, ref, commitSha);
    },
    forget(repoId) {
      pushTokens.delete(repoId.id);
    },
    async push({ agentAddress, generation, repoId, ref, current }) {
      if (repoId.kind !== "workflow-run") {
        throw new Error(
          `workflow-run pack client: repoId.kind must be "workflow-run", got ${JSON.stringify(repoId.kind)}`,
        );
      }
      const token = pushToken(repoId);
      const principal: WorkflowRunSupervisorPrincipal = {
        kind: "supervisor",
        anchorRunId: repoId.id,
      };
      // Nothing to ship when the ref does not exist here, or its tip is the
      // one the hub holds, as its last ack or `welcome` said. The Hub would
      // change nothing for a push of that tip, so a re-drive of an
      // already-shipped tip, such as the reconnect re-drive
      // (`notifyAddressRoutable`), returns without a wire send.
      const tip = await substrate.resolveRef(principal, repoId, ref);
      // The packed tip is the tip of `ref` this sidecar last saw on the Hub.
      // Every ship of this push names it as the old tip, the full-history
      // resend too. The resend forgets the packed tip, so a later push
      // names no old tip and adopts the Hub's tip from the refusal.
      const oldSha = substrate.packedTip(repoId, ref);
      if (tip === null || tip === oldSha) return;
      // A ref-transaction refusal says the Hub's ref does not hold `oldSha`.
      // When it gives a different tip, that tip is news: the cursor takes it,
      // and the caller pushes again from there. The repeat has no cap: it
      // rests on the Hub reporting its live tip, so it repeats only while
      // that tip moves between the refusal and the next push's compare, as
      // when another writer wins each time. A refusal that names the tip the
      // push sent holds.
      const adoptRefusedRefTip = (err: unknown) => {
        if (
          !(err instanceof PackRejectedError) ||
          !isRefTipReject(err) ||
          err.refTip === undefined ||
          err.refTip === oldSha ||
          pushTokens.get(repoId.id) !== token ||
          !current()
        ) {
          return;
        }
        logger.warn`The hub holds ${err.refTip ?? "no tip"} at ${repoId.id} ${ref}, not ${oldSha ?? "no tip"}; pushing from its tip`;
        if (err.refTip === null) substrate.forgetPackedTip(repoId, ref);
        else substrate.commitPackedTip(repoId, ref, err.refTip);
        throw new HubRefTipAdoptedError(repoId, ref, err.refTip);
      };
      const ship = async () => {
        const { pack, commitSha } = await substrate.createPack(
          principal,
          repoId,
          ref,
        );
        // A write can have moved the ref to this commit without syncing
        // it. Synced now, the ref names this commit or one after it, so a
        // crash cannot leave the sidecar behind the tip the Hub accepts.
        await substrate.resolveRef(principal, repoId, ref, { durable: true });
        if (!current()) throw new StalePackError(repoId, ref);
        try {
          await hubLink.pushWorkflowRunPack({
            agentAddress,
            generation,
            repoId,
            pack,
            ref,
            commitSha,
            oldSha,
          });
        } catch (err) {
          adoptRefusedRefTip(err);
          throw err;
        }
        return commitSha;
      };
      let commitSha: string;
      try {
        commitSha = await ship();
      } catch (err) {
        if (
          !(err instanceof PackRejectedError) ||
          err.reason !== "missing_objects" ||
          pushTokens.get(repoId.id) !== token
        ) {
          throw err;
        }
        logger.error`The hub lacks objects of ${repoId.id} ${ref} that it acked; sending the full history`;
        substrate.forgetPackedTip(repoId, ref);
        commitSha = await ship();
      }
      // `pushWorkflowRunPack` resolves only on the hub's
      // `repo.pack.ack` and rejects on a reject or a reconnect that
      // cancels the transfer. Advancing the substrate's shipped-tip
      // cursor here — after the ack, never at build time — is what
      // lets a cancelled transfer be re-shipped: a rejected push throws
      // before this line, so the cursor stays put and the next
      // `createPack` re-includes the un-acked commits.
      if (pushTokens.get(repoId.id) !== token) return;
      substrate.commitPackedTip(repoId, ref, commitSha);
    },
  };
}

/** The incarnation a workflow-run repository's commits belong to. */
export type DeploymentIncarnation = {
  agentAddress: string;
  generation: number;
};

/**
 * Mapping registry the pack-pushing substrate facade consults to resolve
 * `repoId.id` (the workflow-run runId, which the deploy router
 * derives by slugging the agent's mail address) back into the
 * incarnation every outbound pack frame names. Populated by the
 * deploy router as each deployment is stood up.
 */
export type DeploymentAddressRegistry = {
  record(runId: string, incarnation: DeploymentIncarnation): void;
  resolve(runId: string): DeploymentIncarnation | null;
  unregister(runId: string): void;
};

export function createDeploymentAddressRegistry(): DeploymentAddressRegistry {
  const table = new Map<string, DeploymentIncarnation>();
  return {
    record(runId, incarnation) {
      table.set(runId, incarnation);
    },
    resolve(runId) {
      return table.get(runId) ?? null;
    },
    unregister(runId) {
      table.delete(runId);
    },
  };
}

/**
 * Handler the multi-step deploy router installs on the
 * `MultistepMailRouter` after a supervisor's `spawn` succeeds. The
 * handler hands a delivered inbound mail and its authenticated sender off
 * to the per-deployment supervisor's `routeInbound`, which dispatches into
 * the workflow-host mail-bus the multi-step child's `awaitSignal`
 * subscribes against.
 */
export type MultistepMailHandler = (delivery: InboundDelivery) => Promise<void>;

/**
 * Per-deployment-address mail handler registry the sidecar hub-link
 * consults before falling back to `transport.deliver`. The multi-step
 * deploy router registers a handler against the deployment's mail
 * address after `wired.supervisor.spawn` succeeds, so an inbound
 * `mail.inbound` frame for that address dispatches into the
 * supervisor's mail-bus subscription rather than the
 * never-provisioned-for-this-address transport mailbox.
 *
 * The registry is owned at the sidecar's host layer (not inside the
 * workflow-host library) because the routing decision is between
 * "legacy single-agent path" and "supervisor mail-bus path" -- two
 * concrete sidecar host concerns. The workflow-host package stays
 * agnostic to which transport surface its mail-bus rides on.
 */
export type MultistepMailRouter = {
  register(address: string, handler: MultistepMailHandler): void;
  unregister(address: string): void;
  /**
   * Dispatch `delivery` to the handler registered for `address`. Returns
   * `null` when no handler is registered (the caller logs and drops, and
   * sends no ack). Otherwise returns the handler's durable settlement: a
   * promise that resolves once the message is durably accepted and rejects
   * when it was not, so the caller acks only on resolution.
   */
  tryRoute(address: string, delivery: InboundDelivery): Promise<void> | null;
};

export function createMultistepMailRouter(): MultistepMailRouter {
  const handlers = new Map<string, MultistepMailHandler>();
  return {
    register(address, handler) {
      handlers.set(address, handler);
    },
    unregister(address) {
      handlers.delete(address);
    },
    tryRoute(address, delivery) {
      const handler = handlers.get(address);
      if (handler === undefined) return null;
      return handler(delivery);
    },
  };
}

/**
 * Per-deployment signal-delivery handler the multi-step deploy router
 * installs against the `MultistepSignalRouter` after a supervisor's
 * `spawn` succeeds. The handler hands the signal off to the supervisor's
 * `deliverSignal`, which sends a `signal.deliver` control IPC frame to
 * the workflow-process child. Routing every workflow-run signal through
 * the child keeps the workflow-run repo's single-writer invariant
 * intact -- the child is the only writer of `runs/<runId>/events/` on
 * the sidecar side, so the pack-push pipeline that propagates the
 * commit to the hub never races against a concurrent host-side write.
 */
export type MultistepSignalHandler = (args: {
  runId: string;
  signalName: string;
  signalId: string;
  payload: unknown;
  correlationId?: string;
}) => Promise<void>;

/**
 * Per-deployment-address signal handler registry the sidecar hub-link
 * consults on every inbound `signal.deliver` frame. The deploy router
 * registers a handler against the deployment's mail address after
 * `wired.supervisor.spawn` succeeds, for single-step and multi-step
 * deployments alike; the handler dispatches the signal into the
 * supervisor's `deliverSignal`.
 *
 * The registry lives at the sidecar's host layer (not inside the
 * workflow-host library) for the same boundary reason as
 * `MultistepMailRouter`: the routing decision is a concrete sidecar
 * host concern, and the workflow-host package stays agnostic to which
 * transport surface its supervisor handle rides on.
 */
export type MultistepSignalRouter = {
  register(address: string, handler: MultistepSignalHandler): void;
  unregister(address: string): void;
  tryRoute(frame: {
    type: "signal.deliver";
    agentAddress: string;
    runId: string;
    signalName: string;
    signalId: string;
    payload: unknown;
    correlationId?: string;
  }): Promise<boolean>;
};

export function createMultistepSignalRouter(): MultistepSignalRouter {
  const handlers = new Map<string, MultistepSignalHandler>();
  return {
    register(address, handler) {
      handlers.set(address, handler);
    },
    unregister(address) {
      handlers.delete(address);
    },
    async tryRoute(frame) {
      const handler = handlers.get(frame.agentAddress);
      if (handler === undefined) return false;
      await handler({
        runId: frame.runId,
        signalName: frame.signalName,
        signalId: frame.signalId,
        payload: frame.payload,
        ...(frame.correlationId !== undefined
          ? { correlationId: frame.correlationId }
          : {}),
      });
      return true;
    },
  };
}

/**
 * Per-deployment grants-write handler the deploy router installs against
 * the `MultistepGrantsRouter` after a supervisor's `spawn` succeeds. The
 * handler writes the run's grants to `runs/<runId>/grants.json` inside the
 * deployment's `workflow-run` repo -- sibling to the run's
 * `runs/<runId>/events/` subtree. The write is awaited so the frame's FIFO
 * completion means the grants are durable on disk before the next frame is
 * processed.
 *
 * The hub-link caches the sender keys co-delivered on the `run.grants` frame
 * before it hands the grants over. `senderKeysCached` is false when one of
 * them did not land; the handler then fails the grants, so a run never starts
 * with a sender its recipient cannot verify.
 */
export type MultistepGrantsHandler = (args: {
  runId: string;
  stepGrants: readonly unknown[];
  senderKeysCached: boolean;
}) => Promise<void>;

/**
 * Per-deployment-address grants handler registry the sidecar hub-link
 * consults on every inbound `run.grants` frame. The deploy router
 * registers a handler against the deployment's mail address after
 * `wired.supervisor.spawn` succeeds, for single-step and multi-step
 * deployments alike; the handler writes the run's grants into the
 * deployment's workflow-run repo.
 *
 * The registry lives at the sidecar's host layer (not inside the
 * workflow-host library) for the same boundary reason as
 * `MultistepMailRouter` / `MultistepSignalRouter`: the routing decision
 * is a concrete sidecar host concern, and the workflow-host package
 * stays agnostic to which transport surface its supervisor handle rides
 * on.
 */
export type MultistepGrantsRouter = {
  register(address: string, handler: MultistepGrantsHandler): void;
  unregister(address: string): void;
  tryRoute(
    frame: {
      type: "run.grants";
      agentAddress: string;
      runId: string;
      stepGrants: readonly unknown[];
    },
    senderKeysCached: boolean,
  ): Promise<boolean>;
};

export function createMultistepGrantsRouter(): MultistepGrantsRouter {
  const handlers = new Map<string, MultistepGrantsHandler>();
  return {
    register(address, handler) {
      handlers.set(address, handler);
    },
    unregister(address) {
      handlers.delete(address);
    },
    async tryRoute(frame, senderKeysCached) {
      const handler = handlers.get(frame.agentAddress);
      if (handler === undefined) return false;
      await handler({
        runId: frame.runId,
        stepGrants: frame.stepGrants,
        senderKeysCached,
      });
      return true;
    },
  };
}

/**
 * Per-deployment drain handler the multi-step deploy router installs
 * against the `MultistepDrainRouter` after a supervisor's `spawn`
 * succeeds. The handler hands the drain opts off to the supervisor's
 * `drain`, which sends a `drain` control IPC frame to the
 * workflow-process child and arms one `drainTimeout` accumulator per
 * in-flight run. Cancel-mode in-flight steps abort as the child's
 * controller signal flips; wait-mode steps continue. Each accumulator
 * commits a signed `CancelRequested{origin: "supervisor-drain"}`
 * against the workflow-run repo when the deadline expires.
 */
export type MultistepDrainHandler = (args: {
  deadlineMs: number;
}) => Promise<void>;

/**
 * Per-deployment-address drain handler registry the sidecar hub-link
 * consults on every inbound `drain.deliver` frame. The deploy router
 * registers a handler against the deployment's mail address after
 * `wired.supervisor.spawn` succeeds, for single-step and multi-step
 * deployments alike; the handler dispatches into the supervisor's
 * `drain`.
 *
 * The registry lives at the sidecar's host layer (not inside the
 * workflow-host library) for the same boundary reason as
 * `MultistepMailRouter` / `MultistepSignalRouter`: the routing decision
 * is a concrete sidecar host concern, and the workflow-host package
 * stays agnostic to which transport surface its supervisor handle
 * rides on.
 */
export type MultistepDrainRouter = {
  register(address: string, handler: MultistepDrainHandler): void;
  unregister(address: string): void;
  tryRoute(frame: {
    type: "drain.deliver";
    agentAddress: string;
    deadlineMs: number;
  }): Promise<boolean>;
};

export function createMultistepDrainRouter(): MultistepDrainRouter {
  const handlers = new Map<string, MultistepDrainHandler>();
  return {
    register(address, handler) {
      handlers.set(address, handler);
    },
    unregister(address) {
      handlers.delete(address);
    },
    async tryRoute(frame) {
      const handler = handlers.get(frame.agentAddress);
      if (handler === undefined) return false;
      await handler({ deadlineMs: frame.deadlineMs });
      return true;
    },
  };
}

/**
 * Per-deployment credential-delivery handler the deploy router installs
 * against the `MultistepCredentialsRouter` after a supervisor's `spawn`
 * succeeds. The handler hands the delivery to the supervisor's
 * `deliverCredentials`, which sends a `credentials-updated` control IPC frame
 * to the workflow-process child, where the material cell is swapped in place,
 * and then seals the supervisor's merged delivery into the run record so a
 * restart restores it.
 *
 * Every deployment registers one, because the material cell is per-child
 * and read by every step's tool capabilities.
 */
export type MultistepCredentialsHandler = (args: {
  delivery: CredentialDelivery;
  revoke?: string[];
}) => Promise<void>;

/**
 * Per-deployment-address credential-delivery handler registry.
 * `credentials.update` is a REQUEST/ACK frame, so a registered address
 * that throws surfaces as a `session.error` and an unregistered address
 * returns `false` (unrouted). Lives at the sidecar host
 * layer for the same boundary reason -- the workflow-host package stays
 * agnostic to the transport surface its supervisor rides on.
 */
export type MultistepCredentialsRouter = {
  register(address: string, handler: MultistepCredentialsHandler): void;
  unregister(address: string): void;
  tryRoute(frame: {
    type: "credentials.update";
    agentAddress: string;
    delivery: CredentialDelivery;
    revoke?: string[];
  }): Promise<boolean>;
};

export function createMultistepCredentialsRouter(): MultistepCredentialsRouter {
  const handlers = new Map<string, MultistepCredentialsHandler>();
  return {
    register(address, handler) {
      handlers.set(address, handler);
    },
    unregister(address) {
      handlers.delete(address);
    },
    async tryRoute(frame) {
      const handler = handlers.get(frame.agentAddress);
      // Registration check first: an unregistered (torn-down) address is
      // unrouted -- reported as `false`, its payload never inspected.
      if (handler === undefined) return false;
      // Validate the delivery BEFORE dispatch: a malformed delivery would
      // reach the child's control-channel receiver and crash it on
      // `CredentialsUpdateFrame`'s narrow. Rejecting here throws, and the
      // hub-link turns the throw into a truthful `session.error` instead of
      // acking and detonating the child.
      const validated = CredentialDelivery(frame.delivery);
      if (validated instanceof type.errors) {
        throw new Error(validated.summary);
      }
      await handler({
        delivery: frame.delivery,
        ...(frame.revoke !== undefined ? { revoke: frame.revoke } : {}),
      });
      return true;
    },
  };
}

/**
 * Run `callback` after `delayMs`, and return a function that cancels it.
 */
export type PushRetryScheduler = (
  callback: () => void,
  delayMs: number,
) => () => void;

/**
 * Boot-edge facade around the substrate-shaped `RepoStore`. Forwards
 * every method to the underlying store; intercepts the return path of
 * `writeTreeDelta` and `writeTreePreservingPrefix` so a successful write
 * against a `workflow-run` repo schedules a workflow-run pack push.
 * Writes against any other `repoId.kind` flow through unchanged.
 *
 * Pack-push coalescing: the facade returns from a write as soon as the
 * LOCAL commit lands and schedules an asynchronous pack push for
 * `(repoId.id, ref)`. At most one push per (repoId, ref) is in flight
 * at a time. Writes that arrive while a push is in flight are NOT
 * enqueued as additional pushes; instead they mark the slot as "dirty", and the
 * loop runs one more push after the current one settles. This means
 * a burst of N writes against the same ref produces at most 2
 * pushes (the one already running when the burst starts, plus one
 * more for everything that arrived during it), rather than N
 * serial round-trips' worth of hub-ack latency. The push body
 * captures the current local ref tip at the moment it runs, so the
 * single pack it builds covers every commit landed since the prior
 * ACKED tip -- the substrate's incremental `createPack` walks the
 * chain from the cursor `commitPackedTip` last committed on an ack
 * forward, so the receiver still sees every commit transition.
 *
 * Single-writer + FIFO correctness: the underlying substrate
 * serialises local writes via `withRepoLock`, so commits land on
 * disk in submission order. The hub's `receivePack` validates each
 * commit's parent against its existing-commits set; as long as the
 * pack carries the full chain from prior acked tip to current tip,
 * every intermediate commit is validated by the receiver. Coalescing
 * multiple local commits into one network push therefore keeps every
 * commit transition validated, while collapsing N hub round-trips
 * into 1. The hub keeps the newest tip this store sent: a push of a
 * tip the hub ref already holds, from an old tip that is not the hub's,
 * is refused with the hub's tip, and the client adopts that tip.
 *
 * Reconnect-safe re-shipping: the substrate advances its shipped-tip
 * cursor on the ack (`push` calls `commitPackedTip` only after
 * `pushWorkflowRunPack` resolves), never at build time. A transfer a
 * reconnect cancels before its ack therefore leaves the cursor where
 * it was, so the retry loop's next `createPack` re-includes the
 * un-acked commits and the receiver gets a self-consistent chain
 * rather than a pack whose base commit it never received. A new
 * connection forgets the cursor, and its `welcome` sets it to the tip
 * the hub holds, which can be older than the last ack after a restore
 * from a backup, so the next pack starts from there.
 *
 * Failure handling: a failed push never fails a local write. The run's
 * history is durable on the sidecar, and the Hub copy catches up later.
 * The push stays due and waits:
 *
 * - When the Hub refused the old tip the push named and gave a different
 *   tip of its ref, the cursor takes that tip and the push starts again at
 *   once, with that tip as its old tip.
 * - When the Hub refused the pack otherwise, sending the same pack again
 *   soon is not expected to help, so the slot holds until a `welcome`
 *   routes the address again or the sidecar reports the address's tips, as
 *   it does for a stop and in each answer to a stop or standby request.
 * - Any other failure retries on a backoff timer: `unavailable` (the Hub
 *   failed on its own database or filesystem), `conflict` (another
 *   transfer of the address was in flight), and failures before the Hub
 *   saw the pack, such as a local `createPack` error. A `welcome` or a
 *   tips report also ends the wait at once.
 *
 * While a slot waits, a write marks it dirty and starts no push, so a
 * burst of writes cannot turn one rejection into one push per write.
 *
 * Flush: callers that need a hub-visible barrier (shutdown,
 * integration tests that read hub-side state) call
 * `flushWorkflowRunPushes(repoId, ref)` to await the per-(repoId,
 * ref) slot to drain (both the in-flight push and any follow-up
 * triggered by writes that arrived during it).
 */
export type WorkflowRunPackPushingRepoStoreOpts = {
  underlying: RepoStore & Pick<LocalRepoStore, "normalizedRuntime">;
  packClient: Pick<WorkflowRunPackClient, "push" | "forget">;
  registry: DeploymentAddressRegistry;
  isConnectionLost: (error: unknown) => boolean;
  /** Times the backoff of a push that failed and may succeed if retried. */
  scheduleRetry: PushRetryScheduler;
};

/** The wait before the first retry of a failed push. */
export const PUSH_RETRY_INITIAL_DELAY_MS = 1_000;
/** The longest wait between retries of a failed push. */
export const PUSH_RETRY_MAX_DELAY_MS = 30_000;

// Whether a push failure is worth sending again on a timer. A refusal is
// not: `path_violation`, `non_fast_forward`, `bad_ref`,
// `invalid_new_value`, `corrupt`, a `missing_objects` after the
// full-history resend, an `incorrect_old_value`,
// `reference_already_exists` or `reference_does_not_exist` that gives no
// tip other than the old tip the push named, and a reason this build does
// not know.
// Each waits for the next `welcome` or tips report instead.
// `conflict` is in the retry class on purpose: the Hub takes one transfer
// per address at a time, so the two branches a `welcome` pushes together
// often collide.
function isRetryablePushFailure(cause: unknown): boolean {
  if (!(cause instanceof PackRejectedError)) return true;
  const reason = PackRejectReason(cause.reason);
  return reason === "unavailable" || reason === "conflict";
}

/**
 * The wrapped store plus a side-channel API for waiting on the
 * per-(repoId.id, ref) pack-push pipeline to drain. The `RepoStore`
 * shape is unchanged so call sites that consume `RepoStore` keep
 * working; `flushWorkflowRunPushes` is opt-in for code that
 * genuinely needs hub-side visibility (shutdown, integration tests,
 * end-to-end benchmarks). Call sites that don't need it pay zero
 * cost.
 */
export type WorkflowRunPackPushingRepoStore = RepoStore & {
  /** The runtime of the store it wraps. */
  readonly normalizedRuntime: LocalRepoStore["normalizedRuntime"];
  /**
   * Await the pack-push pipeline for `(repoId.id, ref)` to drain.
   * Resolves once no push is in flight and no follow-up push is
   * pending; rejects if the pipeline stopped with a push still due: with
   * the error of the last failed push when one failed, otherwise because
   * no connection could carry it or the deployment was undeployed first.
   */
  flushWorkflowRunPushes: (repoId: RepoId, ref: string) => Promise<void>;
  /**
   * Set the pack cursor of each history branch of `agentAddress` to the tip
   * the Hub holds, as a `welcome` reports it, `null` for none. The Hub's
   * history can be older than what it acknowledged, as after a restore from a
   * backup, so the next pushes start from where it stands, and the next
   * `notifyAddressRoutable` or `reportWorkflowRunRefTips` pushes every branch
   * whose tip differs.
   */
  adoptHubRefTips: (agentAddress: string, tips: WorkflowRunRefTips) => void;
  /**
   * Re-drive any workflow-run push for `agentAddress` that a disconnect
   * cancelled, a block held, or a failure left waiting. Called when a
   * `welcome` routes the deployment address again. For each slot bound to
   * `agentAddress` with a push still due, it ends any wait and re-arms the
   * coalescing loop so a fresh `createPack` re-ships the un-acked commits --
   * the liveness path a synchronous single-step run lacks, because it has no
   * later local write to re-set `dirty`. After `adoptHubRefTips`, it also
   * pushes each branch, so a Hub whose history is older than this sidecar's
   * gets the rest without waiting for the run to write.
   *
   * A re-ship that fails again waits again, so a refusal the Hub repeats
   * costs one push per `welcome`. It is gated on the address being routable
   * again (the caller only fires post-reconnect) so the re-ship cannot race
   * ahead of the hub re-routing the address.
   */
  notifyAddressRoutable: (agentAddress: string) => void;
  /**
   * Block workflow-run pushes for `agentAddress` until the next
   * `notifyAddressRoutable`, or until a stop reports the address's tips
   * after a `welcome` gave the Hub's. Called for a deployment restored before
   * the link starts, and when a hub-link connection opens or closes: the Hub
   * does not route the address on a connection until its `welcome` does, and
   * the link carries no push until then. Holding the push at the block --
   * rather than shipping and failing -- is what lets the reconnect re-ship
   * wait for route restoration. It also forgets the address's pack cursors:
   * the Hub on the next connection can hold older history than it
   * acknowledged, and only its `welcome` says where that history stands.
   * Routed without one, the next push of each branch carries its whole
   * history.
   */
  markAddressUnroutable: (agentAddress: string) => void;
  /**
   * Read the local tip of each authoritative ref of the deployment's
   * workflow-run repo, `null` for an absent ref, and schedule a push of every
   * existing ref without waiting for it, ending any wait a failed push left.
   * The push ships commits the hub has not acknowledged, including ones
   * written outside this facade's write hooks, such as run grants. No
   * `welcome` routes a stopped deployment, so this lifts a disconnect's
   * block once a `welcome` gave the address's tips. A
   * blocked address without them pushes nothing: before that `welcome` no
   * connection carries the push, and one that gives none refuses the copy's
   * packs, as for a copy the Hub cleans up or undeploys as stale. The sidecar
   * reports such a stop again after every `welcome`.
   */
  reportWorkflowRunRefTips: (
    incarnation: DeploymentIncarnation,
  ) => Promise<WorkflowRunRefTips>;
  /**
   * Drop the push state of a deployment the sidecar no longer hosts. A
   * sidecar shared by many deployments runs long, and nothing else removes
   * it. A push still in flight settles against the dropped state, and a tips
   * report still reading when the forget runs schedules no push after it.
   */
  forgetDeployment: (deploymentId: string, agentAddress: string) => void;
};

export function createWorkflowRunPackPushingRepoStore(
  opts: WorkflowRunPackPushingRepoStoreOpts,
): WorkflowRunPackPushingRepoStore {
  const { underlying, packClient, registry, scheduleRetry } = opts;

  type Slot = {
    agentAddress: string;
    generation: number;
    repoId: RepoId;
    ref: string;
    inFlight: Promise<void> | null;
    dirty: boolean;
    // The error of the last failed push, kept until a push is acked, so a
    // flush can say why the slot did not drain.
    lastError: Error | null;
    // Why a due push does not start: it waits for its retry timer, or holds
    // until a `welcome` or a tips report.
    waiting: "none" | "backoff" | "hold";
    // A `welcome` or tips report arrived while a push was in flight, so if
    // that push fails, the next one starts at once.
    rearmedInFlight: boolean;
    retryDelayMs: number;
    cancelRetry: (() => void) | null;
    settled: (() => void)[];
  };
  const slots = new Map<string, Slot>();
  function slotKey(repoId: RepoId, ref: string): string {
    return `${repoId.kind}/${repoId.id}/${ref}`;
  }

  // Addresses the Hub does not route on the current connection yet. Absent
  // means routable -- the steady state, and the state of a deployment deployed
  // on the current connection, which the Hub routes from its `agent.deploy`.
  // An address restored before the link starts, or that the link held when a
  // connection opened or closed, is added on `markAddressUnroutable` and
  // removed on `notifyAddressRoutable`, once a `welcome` routes it, or when a
  // stop reports its tips after a `welcome` gave the Hub's: no `welcome`
  // routes a stopped deployment. A push for a blocked address is held: the
  // coalescing loop pauses with `dirty` still set rather than shipping before
  // the link can carry it -- which is what makes the re-ship wait for route
  // restoration.
  const blockedAddresses = new Set<string>();
  // Addresses whose cursors a `welcome` set since their block, so the next
  // `notifyAddressRoutable` or stop report pushes each of their branches.
  const adoptedAddresses = new Set<string>();
  // The tips reports reading each address. Reports that overlap share one
  // entry, which the last of them removes, and `forgetDeployment` removes it
  // too, so a report that no longer finds its entry knows the deployment was
  // forgotten during its reads.
  const tipReads = new Map<string, { readers: number }>();
  // Bumped whenever something other than a push's own ack moves an
  // address's cursors, so a push can tell that the pack it built is stale.
  const cursorEpochs = new Map<string, number>();
  const cursorEpoch = (agentAddress: string) =>
    cursorEpochs.get(agentAddress) ?? 0;
  function moveCursors(agentAddress: string): void {
    cursorEpochs.set(agentAddress, cursorEpoch(agentAddress) + 1);
  }

  function notifySettled(slot: Slot): void {
    const callbacks = slot.settled;
    slot.settled = [];
    for (const cb of callbacks) cb();
  }

  function startLoop(slot: Slot, repoId: RepoId, ref: string): void {
    if (slot.inFlight !== null) return;
    // Hold the push while the address is not routable (no `welcome` has
    // routed it on the current connection). Leave `dirty` set and start no loop: the loop
    // resumes when `notifyAddressRoutable` clears the block and re-arms it.
    if (blockedAddresses.has(slot.agentAddress)) return;
    slot.inFlight = (async () => {
      while (slot.dirty) {
        // Re-check routability each iteration: a disconnect mid-drain must
        // pause the loop rather than push into a severed link. Leave `dirty`
        // set so the post-reconnect resume re-ships.
        if (blockedAddresses.has(slot.agentAddress)) break;
        // A forgotten deployment ships nothing more: the Hub no longer routes
        // it.
        if (slots.get(slotKey(repoId, ref)) !== slot) break;
        slot.dirty = false;
        slot.rearmedInFlight = false;
        const epoch = cursorEpoch(slot.agentAddress);
        try {
          await packClient.push({
            agentAddress: slot.agentAddress,
            generation: slot.generation,
            repoId,
            ref,
            current: () =>
              slots.get(slotKey(repoId, ref)) === slot &&
              cursorEpoch(slot.agentAddress) === epoch,
          });
          slot.lastError = null;
          slot.retryDelayMs = PUSH_RETRY_INITIAL_DELAY_MS;
        } catch (cause) {
          // Built from cursors that moved, or refused for an old tip the
          // Hub's ref does not hold: build again from where the cursors are
          // now, once the address is routable. A forgotten deployment's
          // pack is dropped, as the loop then stops.
          if (
            cause instanceof StalePackError ||
            cause instanceof HubRefTipAdoptedError
          ) {
            slot.dirty = true;
            continue;
          }
          // Nothing carried the push, so nothing about it failed: it stays due
          // until a `welcome` routes the address again or gives its tips to a
          // stop report, and no timer is armed for it.
          if (opts.isConnectionLost(cause)) {
            slot.dirty = true;
            break;
          }
          // A forgotten deployment ships nothing more, so its failed push
          // neither waits nor retries.
          if (slots.get(slotKey(repoId, ref)) !== slot) break;
          const msg = cause instanceof Error ? cause.message : String(cause);
          slot.lastError =
            cause instanceof Error ? cause : new Error(String(cause));
          // The push stays due and waits, even when a write landed during
          // it: that write's commits ride the next pack anyway.
          slot.dirty = true;
          if (slot.rearmedInFlight) {
            logger.warn`workflow-run pack push failed for deployment ${repoId.id} (${slot.agentAddress}), pushing again for news from the Hub that arrived during it: ${msg}`;
            continue;
          }
          if (isRetryablePushFailure(cause)) {
            logger.warn`workflow-run pack push failed for deployment ${repoId.id} (${slot.agentAddress}), retrying in ${String(slot.retryDelayMs)} ms: ${msg}`;
            slot.waiting = "backoff";
          } else {
            logger.error`workflow-run pack push refused for deployment ${repoId.id} (${slot.agentAddress}), holding it until the Hub routes the address again or the sidecar reports its tips: ${msg}`;
            slot.waiting = "hold";
          }
          break;
        }
      }
      slot.inFlight = null;
      // Armed once the loop is done, so a timer that fires at once finds no
      // push in flight.
      if (slot.waiting === "backoff") armRetry(slot);
      // A timer that fired at once started the retry, so a flush waits for
      // that loop instead.
      if (slot.inFlight === null) notifySettled(slot);
    })();
  }

  function armRetry(slot: Slot): void {
    const delayMs = slot.retryDelayMs;
    slot.retryDelayMs = Math.min(delayMs * 2, PUSH_RETRY_MAX_DELAY_MS);
    let fired = false;
    const cancel = scheduleRetry(() => {
      fired = true;
      slot.cancelRetry = null;
      if (slots.get(slotKey(slot.repoId, slot.ref)) !== slot) return;
      slot.waiting = "none";
      startLoop(slot, slot.repoId, slot.ref);
    }, delayMs);
    // A timer that fired at once has nothing left to cancel.
    if (!fired) slot.cancelRetry = cancel;
  }

  // A `welcome` or a tips report is news from the Hub, so a push that
  // waits after a failure starts at once. The delay is not reset: only an
  // ack shows the Hub recovered.
  function endWait(slot: Slot): void {
    if (slot.inFlight !== null) slot.rearmedInFlight = true;
    slot.cancelRetry?.();
    slot.cancelRetry = null;
    slot.waiting = "none";
  }

  function schedulePush(
    incarnation: DeploymentIncarnation,
    repoId: RepoId,
    ref: string,
  ): void {
    const key = slotKey(repoId, ref);
    let slot = slots.get(key);
    if (slot === undefined) {
      slot = {
        agentAddress: incarnation.agentAddress,
        generation: incarnation.generation,
        repoId,
        ref,
        inFlight: null,
        dirty: false,
        lastError: null,
        waiting: "none",
        rearmedInFlight: false,
        retryDelayMs: PUSH_RETRY_INITIAL_DELAY_MS,
        cancelRetry: null,
        settled: [],
      };
      slots.set(key, slot);
    }
    slot.dirty = true;
    // After a failure, only the retry timer, a `welcome` or a tips report
    // starts the next push.
    if (slot.waiting !== "none") return;
    startLoop(slot, repoId, ref);
  }

  function markAddressUnroutable(agentAddress: string): void {
    // The Hub does not route this address on the current connection (it just
    // opened or closed). Block its pushes until a `welcome` routes it. A push
    // already in flight when the link dropped is cancelled and stays due; the
    // block stops the coalescing loop from re-shipping it before then.
    blockedAddresses.add(agentAddress);
    adoptedAddresses.delete(agentAddress);
    moveCursors(agentAddress);
    const repoId = workflowRunRepoIdForAddress(agentAddress);
    for (const ref of WORKFLOW_RUN_RESTORE_REFS) {
      underlying.forgetPackedTip(repoId, ref);
    }
  }

  function adoptHubRefTips(
    agentAddress: string,
    tips: WorkflowRunRefTips,
  ): void {
    const repoId = workflowRunRepoIdForAddress(agentAddress);
    moveCursors(agentAddress);
    for (const ref of WORKFLOW_RUN_RESTORE_REFS) {
      const tip = tips[ref] ?? null;
      if (tip === null) underlying.forgetPackedTip(repoId, ref);
      else underlying.commitPackedTip(repoId, ref, tip);
    }
    adoptedAddresses.add(agentAddress);
  }

  function notifyAddressRoutable(agentAddress: string): void {
    // A `welcome` routed this address on the Hub. Clear the block and re-drive
    // so a push the disconnect cancelled -- or one held while the block was
    // up -- ships now. This is the liveness path a
    // synchronous single-step run lacks: with all its events in one batch it
    // has no later local write to re-arm the coalescing loop, so the drop
    // would otherwise strand it forever.
    blockedAddresses.delete(agentAddress);
    // A branch whose tip is the one the Hub holds ships nothing, so this
    // sends only what the Hub's history lacks.
    if (adoptedAddresses.delete(agentAddress)) {
      const repoId = workflowRunRepoIdForAddress(agentAddress);
      const incarnation = registry.resolve(repoId.id);
      if (incarnation !== null) {
        for (const ref of WORKFLOW_RUN_RESTORE_REFS) {
          schedulePush(incarnation, repoId, ref);
        }
      }
    }
    for (const slot of slots.values()) {
      if (slot.agentAddress !== agentAddress) continue;
      // Re-drive a slot that has pending work (`dirty`: a push held at the
      // block, cancelled with its connection, or waiting after a failure), or
      // a push in flight, which then pushes again at once if it fails. A
      // clean, idle slot has nothing un-shipped -- the `packClient.push`
      // empty-delta guard would skip it anyway, but not re-arming it avoids
      // a pointless loop spin. Restarting is safe against double-ship:
      // `startLoop` no-ops when a push is already in flight, and the
      // per-(repoId, ref) serialization in the hub-link's
      // `pushWorkflowRunPack` prevents overlapping transfers.
      if (!slot.dirty && slot.inFlight === null) continue;
      endWait(slot);
      startLoop(slot, slot.repoId, slot.ref);
    }
  }

  function forgetDeployment(deploymentId: string, agentAddress: string): void {
    for (const [key, slot] of slots) {
      if (slot.repoId.id !== deploymentId) continue;
      slots.delete(key);
      endWait(slot);
    }
    blockedAddresses.delete(agentAddress);
    adoptedAddresses.delete(agentAddress);
    cursorEpochs.delete(agentAddress);
    tipReads.delete(agentAddress);
    packClient.forget({ kind: "workflow-run", id: deploymentId });
  }

  async function flushWorkflowRunPushes(
    repoId: RepoId,
    ref: string,
  ): Promise<void> {
    const key = slotKey(repoId, ref);
    const slot = slots.get(key);
    if (slot === undefined) return;
    if (slot.inFlight !== null) {
      await new Promise<void>((resolve) => {
        slot.settled.push(resolve);
      });
    }
    if (!slot.dirty) return;
    if (slot.lastError !== null) throw slot.lastError;
    if (slots.get(key) !== slot) {
      throw new Error(
        `workflow-run pushes for ${repoId.id} ${ref} did not drain: ${slot.agentAddress} generation ${String(slot.generation)} was undeployed first`,
      );
    }
    // The loop stopped, or never started, with a push still due: the Hub
    // does not route the address on the current connection, or the
    // connection carrying the push closed. A `welcome` that routes the
    // address, a stop report after a `welcome` gave its tips, or the next
    // write ships it; until then nothing drains.
    throw new Error(
      `workflow-run pushes for ${repoId.id} ${ref} did not drain: a push of ${slot.agentAddress} is still due while the Hub does not route it on a connection`,
    );
  }

  async function reportWorkflowRunRefTips(
    incarnation: DeploymentIncarnation,
  ): Promise<WorkflowRunRefTips> {
    const { agentAddress } = incarnation;
    const repoId = workflowRunRepoIdForAddress(agentAddress);
    const principal: WorkflowRunSupervisorPrincipal = {
      kind: "supervisor",
      anchorRunId: repoId.id,
    };
    let reading = tipReads.get(agentAddress);
    if (reading === undefined) {
      reading = { readers: 0 };
      tipReads.set(agentAddress, reading);
    }
    reading.readers += 1;
    const pushes =
      adoptedAddresses.delete(agentAddress) ||
      !blockedAddresses.has(agentAddress);
    if (pushes) blockedAddresses.delete(agentAddress);
    const tips: WorkflowRunRefTips = {};
    try {
      for (const ref of WORKFLOW_RUN_RESTORE_REFS) {
        // The Hub stops a worker whose tips match its own, so a tip a crash
        // could take back must not be reported.
        const tip = await underlying.resolveRef(principal, repoId, ref, {
          durable: true,
        });
        tips[ref] = tip;
        // The tips still go back to the caller, which decides whether they
        // answer anything, but a forgotten deployment gets no push state back.
        if (pushes && tip !== null && tipReads.get(agentAddress) === reading) {
          const slot = slots.get(slotKey(repoId, ref));
          if (slot !== undefined) endWait(slot);
          schedulePush(incarnation, repoId, ref);
        }
      }
    } finally {
      reading.readers -= 1;
      if (reading.readers === 0 && tipReads.get(agentAddress) === reading)
        tipReads.delete(agentAddress);
    }
    return tips;
  }

  // A write whose ref landed but could not be synced changed the ref all
  // the same, so its push is due; the push syncs the ref before it ships.
  async function writeAndPush(
    repoId: RepoId,
    ref: string,
    write: () => Promise<WriteResult>,
  ): Promise<WriteResult> {
    if (repoId.kind !== "workflow-run") return write();
    let result: WriteResult;
    try {
      result = await write();
    } catch (cause) {
      const incarnation = registry.resolve(repoId.id);
      if (cause instanceof RefNotDurableError && incarnation !== null) {
        schedulePush(incarnation, repoId, ref);
      }
      throw cause;
    }
    const incarnation = registry.resolve(repoId.id);
    if (incarnation === null) {
      throw new Error(
        `workflow-run pack push: no run address registered for deployment ${repoId.id}; the deploy router must record the mapping before the supervisor commits run events`,
      );
    }
    schedulePush(incarnation, repoId, ref);
    return result;
  }

  const wrapped: WorkflowRunPackPushingRepoStore = {
    normalizedRuntime: underlying.normalizedRuntime,
    initRepo: underlying.initRepo.bind(underlying),
    writeTree: underlying.writeTree.bind(underlying),
    receivePack: underlying.receivePack.bind(underlying),
    createPack: underlying.createPack.bind(underlying),
    commitPackedTip: underlying.commitPackedTip.bind(underlying),
    forgetPackedTip: underlying.forgetPackedTip.bind(underlying),
    packedTip: underlying.packedTip.bind(underlying),
    resolveRef: underlying.resolveRef.bind(underlying),
    listRefs: underlying.listRefs.bind(underlying),
    resolveHead: underlying.resolveHead.bind(underlying),
    getRepoDir: underlying.getRepoDir.bind(underlying),
    directoryReads: underlying.directoryReads,
    openCommittedReads: underlying.openCommittedReads.bind(underlying),
    openCommittedReadsAtCommit:
      underlying.openCommittedReadsAtCommit.bind(underlying),
    subscribe: underlying.subscribe.bind(underlying),
    flushWorkflowRunPushes,
    adoptHubRefTips,
    notifyAddressRoutable,
    markAddressUnroutable,
    reportWorkflowRunRefTips,
    forgetDeployment,
    writeTreePreservingPrefix: (principal, repoId, ref, args) =>
      writeAndPush(repoId, ref, () =>
        underlying.writeTreePreservingPrefix(principal, repoId, ref, args),
      ),
    writeTreeDelta: (principal, repoId, ref, args) =>
      writeAndPush(repoId, ref, () =>
        underlying.writeTreeDelta(principal, repoId, ref, args),
      ),
  };
  return wrapped;
}
