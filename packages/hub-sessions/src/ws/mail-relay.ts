import { getLogger } from "@intx/log";
import type { ResolvedSenderPrincipal } from "@intx/db";
import {
  base64Decode,
  DELIVERY_KEY_PREFIX,
  deriveMessageId,
  deriveWorkflowRunId,
  isRunAddress,
} from "@intx/types";
import type { RunGrantsFrame } from "@intx/types/sidecar";
import {
  MAIL_ADMISSION_DENIED_CODE,
  type MailSendAuthorization,
  type SidecarEventEmitter,
  type SidecarLookups,
  type SidecarMailPersistedRow,
} from "./sidecar-events";
import type {
  AllocatedSenderDeployAttempt,
  AllocatedSidecarTarget,
  SenderDeploySettledOutcome,
  SidecarRouter,
} from "./sidecar-handler";

const logger = getLogger(["hub", "ws", "sidecar"]);

export function senderIdentitiesFromKey(
  address: string,
  publicKey: string | null,
): RunGrantsFrame["senderIdentities"] {
  return publicKey !== null ? [{ address, publicKey }] : undefined;
}

/** Mail a sidecar sends: send checks, sender-key holds, and fan-out. */
export function createMailRelay({
  lookups,
  events,
  routeMail,
  mailHoldTTLMs,
  scheduleTimeout,
}: {
  lookups: SidecarLookups;
  events: SidecarEventEmitter;
  routeMail: SidecarRouter["routeMail"];
  mailHoldTTLMs: number;
  scheduleTimeout: (handler: () => void, ms: number) => () => void;
}) {
  // Run addresses whose ALLOCATED deploy is mid-flight -- key-record has been
  // started but not yet committed. Mail from such a sender parks until the
  // attempt settles. session-service brackets this marker across its deploy
  // try/catch: set before the deploy emit, cleared by noteSenderDeploySettled
  // on record or failure.
  const allocatedKeyRecordInFlight = new Map<
    string,
    AllocatedSenderDeployAttempt
  >();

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

  return {
    handleMailOutbound,
    handleMailPersist,
    noteSenderDeployStarted,
    noteSenderDeploySettled,
    inFlightSenderDeploys: () => [...allocatedKeyRecordInFlight.values()],
  };
}
