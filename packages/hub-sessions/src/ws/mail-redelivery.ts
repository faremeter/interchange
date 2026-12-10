import { getLogger } from "@intx/log";
import { WorkflowRunNotExecutableError } from "@intx/db";
import { isRunAddress } from "@intx/types";
import type { HubFrame, MailInboundFrame } from "@intx/types/sidecar";
import type {
  AllocatedIdentity,
  Attachment,
  Connection,
  LinkState,
} from "./link-state";
import { senderIdentitiesFromKey } from "./mail-relay";
import {
  runGrantsFrame,
  type RunGrantsLoader,
  type TriggerGrants,
} from "./run-grants";
import type { SidecarEventEmitter, SidecarLookups } from "./sidecar-events";
import type { AllocatedSidecarTarget } from "./sidecar-contracts";

const logger = getLogger(["hub", "ws", "sidecar"]);

/** Redelivery of mail the Hub sent until the sidecar acknowledges it. */
export function createMailRedelivery({
  link,
  lookups,
  events,
  grants: { loadRunCredentials, currentTriggerGrants },
  withWorkflowWorkAdmission,
  scheduleTimeout,
  mailAckRetryIntervalMs,
  mailAckMaxRetries,
  mailHoldTTLMs,
}: {
  link: LinkState;
  lookups: SidecarLookups;
  events: SidecarEventEmitter;
  grants: RunGrantsLoader;
  /** Runs `send` only while `attachment` still routes `agentAddress`. */
  withWorkflowWorkAdmission: (
    attachment: Attachment,
    agentAddress: string,
    send: () => boolean,
  ) => Promise<boolean>;
  scheduleTimeout: (handler: () => void, ms: number) => () => void;
  mailAckRetryIntervalMs: number;
  mailAckMaxRetries: number;
  mailHoldTTLMs: number;
}) {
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
    runGrants?: TriggerGrants;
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
    runGrants?: TriggerGrants,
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
    routed: AllocatedIdentity | undefined,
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
    return runGrantsFrame(
      entry.agentAddress,
      entry.frame.generation,
      { runId: entry.runGrants.runId, stepGrants, senderIdentities },
      credentials,
    );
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
    conn: Connection,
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
    const attachment = link.routeOf(entry.agentAddress);
    if (attachment?.connection !== conn) return false;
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
        attachment,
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
        if (stillOwned() && link.routeOf(entry.agentAddress) !== undefined) {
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
    const conn = link.routeOf(agentAddress)?.connection;
    if (conn === undefined) {
      followRoutedGeneration(byId, entry, undefined);
      return;
    }
    const allocated = link.current(entry.allocatedTarget.allocationId);
    const targetStillOwnsAddress =
      allocated !== undefined &&
      allocated.identity.generation === entry.allocatedTarget.generation &&
      allocated.connection === conn;
    if (
      !targetStillOwnsAddress &&
      !followRoutedGeneration(
        byId,
        entry,
        link.owningAllocation(conn, agentAddress),
      )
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
    conn: Connection,
  ): Promise<void> {
    // A handshake that took the sidecar over meanwhile redelivers what it
    // routes, and mail it does not route keeps its retention.
    if (link.routeOf(agentAddress)?.connection !== conn) return;
    const retention = pendingMailRetention.get(agentAddress);
    if (retention !== undefined) {
      clearTimeout(retention);
      pendingMailRetention.delete(agentAddress);
    }
    const byId = pendingMail.get(agentAddress);
    if (byId === undefined) return;
    let redelivered = 0;
    for (const entry of [...byId.values()]) {
      const routed = link.owningAllocation(conn, agentAddress);
      if (routed === undefined) {
        // The route went while an earlier entry awaited its replay. The rest
        // waits for the generation routed next, as a detach leaves it, unless
        // another connection already routes the address and delivers it there.
        if (link.routeOf(agentAddress) === undefined) {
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

  return {
    trackPendingMail,
    resolvePendingMail,
    retainPendingMailForAddress,
    redeliverPendingMail,
  };
}
