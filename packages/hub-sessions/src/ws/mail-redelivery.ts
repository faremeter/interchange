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
  // agentAddress → delivery key → mail sent over a live connection, awaiting
  // `mail.inbound.ack`. Redelivered with identical bytes until the sidecar acks
  // its durable inbox write, so a frame lost to a half-dead socket is
  // recovered. Keyed by the sender's delivery key so two senders reusing one
  // Message-ID stay apart. The inbox dedupes redeliveries, so at-least-once
  // redelivery is effectively-once.
  type PendingMailEntry = {
    agentAddress: string;
    messageId: string;
    deliveryKey: string;
    frame: MailInboundFrame;
    attempts: number;
    /**
     * Must be idempotent (`scheduleTimeout` contract): a reconnect can drop an
     * entry whose canceller the disconnect already called.
     */
    cancelRetry: () => void;
    /**
     * Token of the retry loop that owns redelivery, replaced when a redelivery
     * rearms. Cancelling a timer cannot stop a retry already awaiting its
     * replay, so a retry whose loop was replaced neither sends nor rearms.
     */
    retryLoop: symbol;
    // Grants of the workflow run this mail triggers. Redelivery sends them as a
    // `run.grants` frame ahead of the mail so the run's onRunStart barrier does
    // not fail closed. The frame carries the committed grants read at
    // redelivery time (never re-materialized); this snapshot is the fallback
    // when that read faults. Its `senderIdentities` let a sidecar that first
    // sees the grant on replay also learn the sender key.
    runGrants?: TriggerGrants;
    /** The incarnation the mail was delivered to, which alone may ack it. */
    allocatedTarget: AllocatedSidecarTarget;
    /**
     * Whether a durable dispatch row stands behind the mail. The row delivers
     * it to any replacing generation, so the entry covers only this one; mail
     * without a row follows the deployment to the next routed generation.
     */
    dispatchBacked: boolean;
  };
  const pendingMail = new Map<string, Map<string, PendingMailEntry>>();
  // agentAddress → TTL bounding how long un-acked mail is held across a
  // disconnect, so a sidecar that never reconnects does not leak entries.
  const pendingMailRetention = new Map<string, ReturnType<typeof setTimeout>>();

  // Logs a rejected retry (a socket write that throws once the sidecar is
  // gone) instead of leaving it unhandled.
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

  // Replaces any prior entry for the same (agentAddress, deliveryKey) and
  // cancels its timer, so a re-sent delivery never runs two retry loops.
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

  // Dispatch-backed mail is left to its row, which delivers it again once the
  // deployment is next ready (unless the deployment ended). Other mail is
  // surfaced as undelivered.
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

  // For mail whose generation no longer holds its address: dispatch-backed
  // mail is left to its row; other mail is restamped for the routed
  // generation, or surfaced as undelivered when none is routed. Returns
  // whether the entry is still pending.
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

  // The frame that must precede a replayed mail on the FIFO socket:
  //   - `run.grants` when the entry carries run grants, so the run's
  //     onRunStart barrier does not fail closed;
  //   - `sender.key.refresh` when it carries none but its run sender's key was
  //     never co-delivered;
  //   - `undefined` when nothing must precede the mail.
  //
  // Only run-address senders are re-resolved. A run's key changes only when
  // its sidecar is replaced, so re-resolving yields the signing-time key,
  // except for mail a replaced sidecar signed, which then fails the check: the
  // hub never vouches for a retired key. A user sender's key may have rotated
  // since signing, so re-resolving would turn a valid message into a false
  // `invalid`; without a captured key it stays keyless (`unknown`). A captured
  // `senderIdentities` snapshot holds the signing-time key and is replayed
  // as-is.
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
    const credentials = await loadRunCredentials(
      entry.runGrants.runId,
      entry.allocatedTarget,
    );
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

  // Returns null when no resolver is wired or the sender has no durable key.
  // Relies on `lookups.resolveSenderKey` never throwing (its contract in
  // sidecar-events.ts): `redeliverPendingMail` clears the retention TTL first
  // and rearms timers only on a successful send, so a throw would strand the
  // remaining entries with no timer and no TTL. Do not wire a throwing
  // resolver, and do not add a try/catch here: the boundary owns the contract.
  async function reresolveRunSenderKey(
    authenticatedSender: string,
  ): Promise<string | null> {
    const resolveSenderKey = lookups.resolveSenderKey;
    if (resolveSenderKey === undefined) return null;
    return resolveSenderKey(authenticatedSender);
  }

  // Resolves the lead frame first, then sends it and the mail with no await
  // between them, so the lead always precedes the mail on the FIFO socket.
  // Arms the retry inside admission, before an ack can remove the entry. A
  // retry passes its loop and sends nothing once a redelivery replaced it; a
  // redelivery passes none and starts a fresh loop. Returns whether the mail
  // was sent.
  async function replaySendPendingMail(
    conn: Connection,
    entry: PendingMailEntry,
    retryLoop: symbol | undefined,
  ): Promise<boolean> {
    const lead = await resolveReplayLeadFrame(entry);
    // A queued `mail.inbound.ack` can delete this entry while the resolve
    // awaits. Only a retry (its own timer macrotask) can interleave with it;
    // on the hello's redelivery the ack queues behind the registration on the
    // same ws. Re-check, or a post-ack send would arm a retry on a detached
    // entry.
    if (pendingMail.get(entry.agentAddress)?.get(entry.deliveryKey) !== entry) {
      return false;
    }
    if (retryLoop !== undefined && entry.retryLoop !== retryLoop) return false;
    // The gap can also span a disconnect or takeover. Sending on the stale
    // conn would rearm a retry that later drops a retained entry; skip so the
    // reconnect redelivers it.
    const attachment = link.routeOf(entry.agentAddress);
    if (attachment?.connection !== conn) return false;
    const stillOwned = (): boolean =>
      pendingMail.get(entry.agentAddress)?.get(entry.deliveryKey) === entry &&
      (retryLoop === undefined || entry.retryLoop === retryLoop);
    // A retry of this entry may still be awaiting its replay; one loop per
    // entry, so a redelivery replaces the loop.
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
      // A withheld ack means the durable inbox write failed: not delivered.
      deletePendingMail(byId, agentAddress, deliveryKey);
      abandonPendingMail(
        entry,
        `no acknowledgement after ${String(entry.attempts)} redelivery attempt(s)`,
      );
      return;
    }

    // A verified reconnect may have moved the address to a new connection.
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

  // Retry timers stop (the socket is dead) but the entries stay for a verified
  // reconnect to redeliver. On TTL expiry they are abandoned, since a withheld
  // ack means the durable write never landed.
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

  // Runs once a `hello` routes the address again. Rearms each retry with a
  // fresh budget so a redelivery that is itself dropped is retried.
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
        // waits for the next routed generation, unless another connection
        // already routes the address and delivers it there.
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
