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
} from "./sidecar-contracts";

const logger = getLogger(["hub", "ws", "sidecar"]);

export function senderIdentitiesFromKey(
  address: string,
  publicKey: string | null,
): RunGrantsFrame["senderIdentities"] {
  return publicKey !== null ? [{ address, publicKey }] : undefined;
}

type HeldMail = {
  rawMessage: string;
  recipients: string[];
  cancelTimer: (() => void) | null;
};

// Mail parked per address. The parking attempt, a settle, and the TTL race to
// claim an entry; a claim returns whether this call removed it, and only the
// claimer acts, so two paths never deliver the same message.
function createMailHold<E extends HeldMail>(keyOf: (entry: E) => string) {
  const held = new Map<string, Set<E>>();

  function release(entry: E): void {
    if (entry.cancelTimer === null) return;
    entry.cancelTimer();
    entry.cancelTimer = null;
  }

  return {
    park(entry: E): void {
      const key = keyOf(entry);
      let parked = held.get(key);
      if (parked === undefined) {
        parked = new Set();
        held.set(key, parked);
      }
      parked.add(entry);
    },
    holds(entry: E): boolean {
      return held.get(keyOf(entry))?.has(entry) === true;
    },
    entries(key: string): E[] {
      return [...(held.get(key) ?? [])];
    },
    claim(entry: E): boolean {
      const key = keyOf(entry);
      const parked = held.get(key);
      if (parked === undefined || !parked.delete(entry)) return false;
      release(entry);
      if (parked.size === 0) held.delete(key);
      return true;
    },
    claimAll(key: string): E[] {
      const parked = held.get(key);
      if (parked === undefined) return [];
      held.delete(key);
      const entries = [...parked];
      for (const entry of entries) release(entry);
      return entries;
    },
  };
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
  // Run addresses whose allocated deploy has started but not yet recorded its
  // key. Mail from such a sender parks until the attempt settles.
  // session-service sets it before the deploy emit; `noteSenderDeploySettled`
  // clears it on record or failure.
  const allocatedKeyRecordInFlight = new Map<
    string,
    AllocatedSenderDeployAttempt
  >();

  // Sender address -> mail parked until the sender's public key is recorded.
  // A run mints its keypair at the sidecar and can send before the hub records
  // the key; delivered keyless, a strict recipient drops it as an unknown
  // sender. A settle delivers or undelivers the entry; the TTL backstops both.
  type DeferredSenderMailEntry = HeldMail & { authenticatedSender: string };
  const deferredSenderMail = createMailHold<DeferredSenderMailEntry>(
    (entry) => entry.authenticatedSender,
  );
  // Recipient address -> mail held because that deployment has not recorded
  // credential resolution. Holding, not `rejected`, because rejecting drops
  // the mail.
  type DeferredRecipientResolutionMailEntry = HeldMail & {
    recipient: string;
    authenticatedSender: string;
    // The sender key bound before the hold; null means none was found. A
    // redrive passes it so a later key cannot replace it.
    recordedSenderKey: string | null;
    // True until the parking attempt finishes. A settle during that await
    // only records `wake`: the attempt may still route, and a re-drive
    // beside it would deliver twice.
    inflight: boolean;
    wake: SenderDeploySettledOutcome | null;
  };
  const deferredRecipientResolutionMail =
    createMailHold<DeferredRecipientResolutionMailEntry>(
      (entry) => entry.recipient,
    );

  function reportUndelivered(entry: HeldMail): void {
    events.emit("mail.outbound.undelivered", {
      rawMessage: entry.rawMessage,
      recipients: entry.recipients,
    });
  }

  // Synchronous, so the caller registers the entry before awaiting
  // `resolveSenderKey` and a settle landing during the resolve finds it.
  function parkDeferredSenderMail(
    authenticatedSender: string,
    rawMessage: string,
    recipients: string[],
  ): DeferredSenderMailEntry {
    const entry: DeferredSenderMailEntry = {
      authenticatedSender,
      rawMessage,
      recipients,
      cancelTimer: null,
    };
    const timer = setTimeout(() => {
      // A settle never arrived: the deploy neither acked nor failed loudly.
      if (!deferredSenderMail.claim(entry)) return;
      reportUndelivered(entry);
      logger.warn`Dropping mail from ${entry.authenticatedSender}: its sender key was not recorded before the deferred-mail TTL expired`;
    }, mailHoldTTLMs);
    entry.cancelTimer = () => {
      clearTimeout(timer);
    };
    deferredSenderMail.park(entry);
    return entry;
  }

  function drainDeferredSenderMail(
    authenticatedSender: string,
    reason: string,
  ): void {
    // Claiming every entry leaves nothing for a later settle or TTL.
    const entries = deferredSenderMail.claimAll(authenticatedSender);
    if (entries.length === 0) return;
    for (const entry of entries) reportUndelivered(entry);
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
    // The hold owns this recipient alone, so its settle, TTL, and re-drive
    // touch no co-recipient.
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
    deferredRecipientResolutionMail.park(entry);
    return entry;
  }

  function redriveRecipientResolutionMail(
    entry: DeferredRecipientResolutionMailEntry,
  ): void {
    // The sender key bound at acceptance, not the recipient's key: that one
    // authenticates the deployment, not the sender.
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
    reportUndelivered(entry);
    logger.warn`Dropping mail to ${entry.recipient}: ${reason}`;
  }

  // The in-flight attempt is about to route. Drop the hold, including a
  // settle that arrived during the await, so that settle does not route too.
  function takeInFlightRecipientDelivery(
    entry: DeferredRecipientResolutionMailEntry,
  ): boolean {
    entry.inflight = false;
    entry.wake = null;
    return deferredRecipientResolutionMail.claim(entry);
  }

  // Armed only after the attempt finishes parked: a TTL firing while
  // materialize is in flight would drop a recorded wake and supersede an
  // attempt ready to route. A detached entry gets no timer.
  function armRecipientResolutionTtl(
    entry: DeferredRecipientResolutionMailEntry,
  ): void {
    if (entry.cancelTimer !== null) return;
    if (!deferredRecipientResolutionMail.holds(entry)) return;
    entry.cancelTimer = scheduleTimeout(() => {
      if (!deferredRecipientResolutionMail.claim(entry)) return;
      undeliverRecipientResolutionEntry(
        entry,
        "credential resolution was not recorded before the deferred-mail TTL expired",
      );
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
    if (!deferredRecipientResolutionMail.claim(entry)) return;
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
    deferredRecipientResolutionMail.claim(entry);
  }

  function settleRecipientResolutionMail(
    address: string,
    outcome: SenderDeploySettledOutcome,
  ): void {
    // A failed attempt does not rule out a later one recording resolution,
    // so keep the hold; the TTL undelivers if none does.
    if ("failed" in outcome) return;
    const idle: DeferredRecipientResolutionMailEntry[] = [];
    for (const entry of deferredRecipientResolutionMail.entries(address)) {
      if (entry.inflight) {
        entry.wake = outcome;
      } else {
        idle.push(entry);
      }
    }
    for (const entry of idle) {
      if (!deferredRecipientResolutionMail.claim(entry)) continue;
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
    for (const entry of deferredSenderMail.claimAll(address)) {
      // Its own task, off the deploy-ack handler's stack. Carry the confirmed
      // key: another attempt may start before this runs, and must not capture
      // this mail or change the key that authenticates it.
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

  // `deliver: false` means the message is parked for a settle or the TTL.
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

    // Only a run recipient uses the co-delivered key; external mail is never
    // verified locally, so never park it.
    if (!recipients.some(isRunAddress))
      return { deliver: true, senderIdentities: undefined };

    // A non-run sender has a stable key and no pre-ack window.
    if (!isRunAddress(authenticatedSender)) {
      const key = await resolveSenderKey(authenticatedSender);
      return {
        deliver: true,
        senderIdentities: senderIdentitiesFromKey(authenticatedSender, key),
      };
    }

    // Park only while an open deploy attempt guarantees a settle. Without
    // one, no settle is coming and parking would strand the mail to the TTL.
    if (!allocatedKeyRecordInFlight.has(authenticatedSender)) {
      const key = await resolveSenderKey(authenticatedSender);
      return {
        deliver: true,
        senderIdentities: senderIdentitiesFromKey(authenticatedSender, key),
      };
    }

    // Register-before-read: park before the await so a settle landing during
    // the resolve finds the entry.
    const entry = parkDeferredSenderMail(
      authenticatedSender,
      rawMessage,
      recipients,
    );
    const key = await resolveSenderKey(authenticatedSender);
    if (key === null) {
      return { deliver: false };
    }
    // A failed claim means a settle already took the entry and re-drives it.
    if (!deferredSenderMail.claim(entry)) {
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
    // undefined resolves now, null is a finished resolve that found no key,
    // and a string is the key already bound. Treating null as missing would
    // resolve again and could co-deliver a key the mail was not accepted under.
    recordedSenderKey?: string | null,
  ): Promise<void> {
    // One workflow recipient per mail: per-recipient grant materialization,
    // consumed-tracking, and reply-addressing all assume a single workflow
    // recipient, so fail loudly rather than materialize a partial set.
    if (lookups.materializeMailTriggeredRunGrants !== undefined) {
      const workflowRecipients = recipients.filter(isRunAddress);
      if (workflowRecipients.length > 1) {
        throw new Error(
          `mail addressed to multiple workflow-derived recipients (${workflowRecipients.join(", ")}); materializing a run for more than one workflow deployment from a single mail is unsupported`,
        );
      }
    }

    const messageId = await relayedMessageId(rawMessage, authenticatedSender);
    if (messageId === null) return;

    // Check before anything holds the mail, so an undelivered report the
    // host may relay never names a refused recipient. Re-drives enter here
    // again, so a grant revoked while the mail waited still refuses it.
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

  // Null refuses the mail. Some records hold a bare Message-ID where others
  // hold a delivery key, and dispatch settlement reads a prefixed id as a
  // key, so a prefixed Message-ID could pass for another sender's key.
  async function relayedMessageId(
    rawMessage: string,
    authenticatedSender: string,
  ): Promise<string | null> {
    const messageId = await deriveMessageId(base64Decode(rawMessage));
    if (!messageId.startsWith(DELIVERY_KEY_PREFIX)) return messageId;
    logger.warn`Refused mail from ${authenticatedSender}: its Message-ID ${messageId} starts with the reserved delivery-key prefix`;
    return null;
  }

  // Fails closed: no authorizer, an unresolved sender, or a fault refuses
  // every recipient.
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

  async function routePermittedMail(
    rawMessage: string,
    messageId: string,
    authenticatedSender: string,
    recipients: string[],
    recordedSenderKey: string | null | undefined,
  ): Promise<void> {
    // Resolved once so every recipient binds the same key snapshot.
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

    // Strict resolution for the run recipient's sender gate, separate from the
    // best-effort key above: an unresolvable or ambiguous sender gets no
    // coordinates and is never admitted. A fault leaves the sender unadmitted
    // instead of aborting delivery to co-recipients.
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

    // Record the recipients as correspondents so their replies are admitted.
    // Minted on the send act, before routing, so a fast reply cannot beat the
    // grant; a failed delivery keeps it, since parked or relayed mail can
    // still arrive. The run's lifetime bounds it. The minter never throws.
    if (
      lookups.mintCorrespondentGrant !== undefined &&
      isRunAddress(authenticatedSender)
    ) {
      await lookups.mintCorrespondentGrant({
        senderAddress: authenticatedSender,
        recipientAddresses: recipients,
      });
    }

    const unrouted: string[] = [];
    for (const recipient of recipients) {
      // A failure fails only this recipient closed; co-recipients still get
      // the mail. The hold is registered before awaiting materialization so
      // a settle during the await records a wake instead of routing twice.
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
          if (outcome === "parked") finishParkedRecipientResolution(parked);
          continue;
        }
        if (outcome === "unrouted") unrouted.push(recipient);
      } catch (err) {
        if (parked !== undefined) abandonInFlightRecipientResolution(parked);
        logger.error`Failed to deliver mail to ${recipient}: ${err instanceof Error ? err.message : String(err)}`;
      }
    }

    // The host decides whether to relay, log, or drop unrouted mail.
    if (unrouted.length > 0) {
      events.emit("mail.outbound.undelivered", {
        rawMessage,
        recipients: unrouted,
      });
    }
  }

  // Returns:
  //   - `routed`: reached the recipient's connection, or pending redelivery.
  //   - `unrouted`: locally undeliverable; the host may relay it.
  //   - `failed-closed`: grants could not be materialized safely, so the
  //     mail is dropped, not relayed, to keep the run from starting
  //     under-authorized.
  //   - `parked`: credential resolution is not recorded yet; not relayed.
  //   - `superseded`: something else claimed the hold; do not also route.
  //
  // For a workflow deployment the `run.grants` frame goes before the mail,
  // and same-address FIFO lands it first, so the run's `onRunStart` barrier
  // finds its grants. Grants are reserved before routing so concurrent first
  // deliveries cannot send different snapshots.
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
      // Mail cannot change a run's authorization: the first delivery commits
      // the grants, and later ones re-send the committed grants, which heals
      // a lost `grants.json` without ever sending anything staler. The
      // materializer gates the mail on the sender; the run's invoker is the
      // deployer, not this sender.
      const result = await lookups.materializeMailTriggeredRunGrants({
        agentAddress: recipient,
        runId,
        // Null (unresolvable or ambiguous sender) is never admitted.
        senderCoordinates: senderPrincipal?.coordinates ?? null,
      });
      if (result.outcome === "notReady") return "parked";
      // Claim before any send so a settle during the await cannot also route.
      if (hold !== undefined && !takeInFlightRecipientDelivery(hold)) {
        return "superseded";
      }
      if (result.outcome === "rejected") {
        // Fail closed: routing or external relay would bypass the decision.
        // A refused sender is expected policy that any sender can trigger, so
        // it logs at info; other codes are faults.
        if (result.code === MAIL_ADMISSION_DENIED_CODE) {
          logger.info`Refusing mail to run ${runId} at ${recipient} from sender ${authenticatedSender} (principal ${senderPrincipal?.principalId ?? "unresolved"}): sender not admitted: ${result.message}`;
        } else {
          logger.error`Refusing mail-triggered run ${runId} for ${recipient} from sender ${authenticatedSender} (principal ${senderPrincipal?.principalId ?? "unresolved"}): grant materialization rejected (${result.code}): ${result.message}`;
        }
        return "failed-closed";
      }
      if (result.outcome === "materialized") {
        // Co-deliver the sender key on the grants frame so the recipient can
        // verify the sender locally; with no key, the recipient sees `unknown`.
        // Use the messageId handshake, not fire-and-forget: this commits a
        // run, and a mail lost before the sidecar's durable-write ack would
        // leave it "running" forever. Redelivery resends identical bytes, and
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
      // `skip`: no deployed workflow deployment. Forward without grants; no
      // run is committed, so no ack handshake is needed.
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
    // The audit copy is a delivery too (stored in and pushed to each
    // recipient's session), so it gets the same checks. The sender's own
    // record stays when every recipient is refused.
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
