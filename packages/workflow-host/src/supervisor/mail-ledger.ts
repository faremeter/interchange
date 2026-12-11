/** Mail a dispatch took out of the inbox. */
export type LedgerMail = {
  readonly messageId: string;
  readonly identity: string;
  readonly runId: string;
};

/**
 * Where one mail the supervisor knows about stands. Every stage but `queued`
 * is a mail in `processing/`.
 */
export type MailStage =
  /**
   * A dispatch holds it. `requestId` is the input that carries it while the
   * child has not answered; `taken` is set once the child committed it.
   */
  | {
      readonly kind: "dispatching";
      readonly mail: LedgerMail;
      readonly owner: object;
      requestId: string | null;
      answer: ((committed: boolean) => void) | null;
      taken: boolean;
    }
  /** Its dispatch failed after it was sent; the child's answer says whose. */
  | {
      readonly kind: "unanswered";
      readonly mail: LedgerMail;
      readonly requestId: string;
    }
  /**
   * Its dispatch failed before the child took it, so the dispatch puts it back
   * in the inbox, or rejects it, before it takes other mail. `counts` says
   * whether this failure counted against it.
   */
  | {
      readonly kind: "owed";
      readonly mail: LedgerMail;
      readonly counts: boolean;
    }
  /** A run took it, with no dispatch left to consume it. */
  | { readonly kind: "owned" }
  /** Back in the inbox after failed dispatches, which `failures` counts. */
  | { readonly kind: "queued" };

type MailRecord = { failures: number; stage: MailStage };

/** A transition the mail's stage does not allow. */
export class MailLedgerError extends Error {
  override name = "MailLedgerError";
}

export type AnswerOutcome =
  | { kind: "dispatch"; answer: ((committed: boolean) => void) | null }
  | { kind: "taken" }
  | { kind: "declined"; mail: LedgerMail };

export type OwedMail = {
  readonly mail: LedgerMail;
  readonly failures: number;
  readonly counts: boolean;
};

/**
 * One record per mail the supervisor holds in `processing/`, or remembers
 * failed dispatches of, by claim-check identity. Each event moves a mail from
 * the one stage that allows it, so a mail is in one stage at a time and every
 * failure leaves it in a stage that says who settles it. One dispatch loop
 * runs at a time, so an event its stage does not allow is a bug and throws.
 */
export function createMailLedger() {
  const records = new Map<string, MailRecord>();
  // The order mail became owed in, which it goes back to the inbox in.
  const owedOrder = new Set<string>();
  const byRequest = new Map<string, string>();

  function currentStage(identity: string): MailStage | undefined {
    return records.get(identity)?.stage;
  }

  // Read-only, so a caller cannot move a mail without an event.
  function stageOf(identity: string): Readonly<MailStage> | undefined {
    return currentStage(identity);
  }

  function leave(identity: string): void {
    const prior = records.get(identity)?.stage;
    if (prior?.kind === "owed") owedOrder.delete(identity);
    if (
      (prior?.kind === "dispatching" || prior?.kind === "unanswered") &&
      prior.requestId !== null
    )
      byRequest.delete(prior.requestId);
    records.delete(identity);
  }

  function enter(identity: string, record: MailRecord): void {
    leave(identity);
    records.set(identity, record);
    const { stage } = record;
    if (stage.kind === "owed") owedOrder.add(identity);
    if (stage.kind === "unanswered") byRequest.set(stage.requestId, identity);
  }

  function failuresOf(identity: string): number {
    return records.get(identity)?.failures ?? 0;
  }

  function heldBy(
    owner: object,
    action: string,
  ): Extract<MailStage, { kind: "dispatching" }> {
    const stage = dispatchingFor(owner);
    if (stage === undefined)
      throw new MailLedgerError(`a dispatch that holds no mail ${action}`);
    return stage;
  }

  function dispatchingFor(
    owner: object,
  ): Extract<MailStage, { kind: "dispatching" }> | undefined {
    for (const { stage } of records.values())
      if (stage.kind === "dispatching" && stage.owner === owner) return stage;
    return undefined;
  }

  // The failures of mail that must be owed for `action`.
  function owedFailures(identity: string, action: string): number {
    const record = records.get(identity);
    if (record?.stage.kind !== "owed")
      throw new MailLedgerError(
        `mail ${identity} ${action} while it is ${record?.stage.kind ?? "unknown"}`,
      );
    return record.failures;
  }

  function owe(mail: LedgerMail, counts: boolean): void {
    enter(mail.identity, {
      failures: failuresOf(mail.identity) + (counts ? 1 : 0),
      stage: { kind: "owed", mail, counts },
    });
  }

  return {
    /** `owner`'s dispatch took `mail` out of the inbox. */
    dequeued(mail: LedgerMail, owner: object): void {
      const held = dispatchingFor(owner);
      if (held !== undefined)
        throw new MailLedgerError(
          `mail ${mail.messageId} was dequeued while the same dispatch still holds ${held.mail.messageId}`,
        );
      const prior = currentStage(mail.identity);
      if (prior !== undefined && prior.kind !== "queued")
        throw new MailLedgerError(
          `mail ${mail.messageId} was dequeued while it is ${prior.kind}`,
        );
      enter(mail.identity, {
        failures: failuresOf(mail.identity),
        stage: {
          kind: "dispatching",
          mail,
          owner,
          requestId: null,
          answer: null,
          taken: false,
        },
      });
    },

    /** `owner`'s dispatch is sending its mail to the child as `requestId`. */
    sent(
      owner: object,
      requestId: string,
      answer: ((committed: boolean) => void) | null,
    ): void {
      const stage = heldBy(owner, `sent request ${requestId}`);
      if (stage.requestId !== null || stage.taken)
        throw new MailLedgerError(
          `mail ${stage.mail.messageId} was sent twice in one dispatch`,
        );
      stage.requestId = requestId;
      stage.answer = answer;
      byRequest.set(requestId, stage.mail.identity);
    },

    /** The send of `requestId` failed, so the child never saw it. */
    sendFailed(owner: object, requestId: string): void {
      const stage = heldBy(owner, `failed to send request ${requestId}`);
      if (stage.requestId !== requestId)
        throw new MailLedgerError(
          `mail ${stage.mail.messageId} failed to send ${requestId}, which it does not wait on`,
        );
      byRequest.delete(requestId);
      stage.requestId = null;
      stage.answer = null;
    },

    /**
     * The child answered `requestId`. Null when no dispatch or failed dispatch
     * waits on it: it carried no mail, such as a structured signal, or its mail
     * moved on, as after a replay or a replaced child.
     */
    answered(requestId: string, committed: boolean): AnswerOutcome | null {
      const identity = byRequest.get(requestId);
      if (identity === undefined) return null;
      byRequest.delete(requestId);
      const record = records.get(identity);
      const stage = record?.stage;
      if (stage?.kind === "dispatching") {
        const { answer } = stage;
        stage.requestId = null;
        stage.answer = null;
        if (committed) stage.taken = true;
        return { kind: "dispatch", answer };
      }
      if (stage?.kind !== "unanswered")
        throw new MailLedgerError(
          `the answer to ${requestId} found mail ${identity} ${stage?.kind ?? "unknown"}`,
        );
      if (committed) {
        enter(identity, { failures: 0, stage: { kind: "owned" } });
        return { kind: "taken" };
      }
      owe(stage.mail, true);
      return { kind: "declined", mail: stage.mail };
    },

    /**
     * `owner`'s dispatch failed. Mail the child took is the run's; mail it was
     * sent waits for its answer; any other is owed a way back.
     */
    dispatchFailed(
      owner: object,
      counts: boolean,
    ): { kind: "owned" | "unanswered" | "owed"; mail: LedgerMail } | null {
      const stage = dispatchingFor(owner);
      if (stage === undefined) return null;
      const { mail } = stage;
      const identity = mail.identity;
      if (stage.taken) {
        enter(identity, { failures: 0, stage: { kind: "owned" } });
        return { kind: "owned", mail };
      }
      if (stage.requestId !== null) {
        const { requestId } = stage;
        enter(identity, {
          failures: failuresOf(identity),
          stage: { kind: "unanswered", mail, requestId },
        });
        return { kind: "unanswered", mail };
      }
      owe(mail, counts);
      return { kind: "owed", mail };
    },

    /** Earlier owed mail goes first, so `owner`'s dispatch gives its mail back. */
    gaveWay(owner: object): void {
      const stage = heldBy(owner, "gave way");
      if (stage.requestId !== null || stage.taken)
        throw new MailLedgerError(
          `mail ${stage.mail.messageId} gave way after it was sent`,
        );
      owe(stage.mail, false);
    },

    /**
     * `owner`'s consume failed after its run parked or ended. Mail the run took
     * is the run's to consume. False when the run never took it.
     */
    consumeFailed(owner: object): boolean {
      const stage = heldBy(owner, "failed to consume");
      if (!stage.taken) return false;
      enter(stage.mail.identity, { failures: 0, stage: { kind: "owned" } });
      return true;
    },

    /** `owner`'s dispatch consumed or rejected its mail. */
    dispatchConsumed(owner: object): void {
      leave(heldBy(owner, "consumed").mail.identity);
    },

    /** Owed mail was rejected, or something else consumed it. */
    owedSettled(identity: string): void {
      owedFailures(identity, "was settled");
      leave(identity);
    },

    /** The first mail owed a way back, in the order it became owed. */
    nextOwed(): OwedMail | undefined {
      const identity = owedOrder.values().next().value;
      if (identity === undefined) return undefined;
      const record = records.get(identity);
      if (record?.stage.kind !== "owed")
        throw new MailLedgerError(`owed mail ${identity} has no owed record`);
      return {
        mail: record.stage.mail,
        failures: record.failures,
        counts: record.stage.counts,
      };
    },

    /** Owed mail went back to the inbox. */
    putBack(identity: string): void {
      const failures = owedFailures(identity, "was put back");
      enter(identity, { failures, stage: { kind: "queued" } });
    },

    /**
     * A replay's scan found exactly these taken by a live run. The durable
     * history wins over whatever stage the mail was in, and any other mail
     * held as owned is no longer in `processing/` for a run to own.
     */
    replayOwned(identities: readonly string[]): void {
      const owned = new Set(identities);
      for (const [identity, { stage }] of [...records])
        if (stage.kind === "owned" && !owned.has(identity)) leave(identity);
      for (const identity of owned)
        enter(identity, { failures: 0, stage: { kind: "owned" } });
    },

    /** The owned mail, now handed to the caller to consume. */
    takeOwned(): string[] {
      const taken: string[] = [];
      for (const [identity, { stage }] of records)
        if (stage.kind === "owned") taken.push(identity);
      for (const identity of taken) leave(identity);
      return taken;
    },

    /**
     * The child and its dispatch loop are gone. The replay that follows puts
     * back every mail no live run took, so only failure counts and the mail
     * runs own are kept, and a late answer from the child finds nothing.
     */
    childGone(): void {
      for (const [identity, record] of [...records]) {
        const { kind } = record.stage;
        if (kind === "owned" || kind === "queued") continue;
        if (record.failures === 0) leave(identity);
        else
          enter(identity, {
            failures: record.failures,
            stage: { kind: "queued" },
          });
      }
    },

    /** Mail `owner`'s dispatch took that the child has not committed. */
    holdsUntaken(owner: object): boolean {
      const stage = dispatchingFor(owner);
      return stage !== undefined && !stage.taken;
    },

    hasOwed(): boolean {
      return owedOrder.size > 0;
    },

    /** Mail a failed dispatch left that is not back in the inbox or a run's. */
    hasFailedMail(): boolean {
      if (owedOrder.size > 0) return true;
      for (const { stage } of records.values())
        if (stage.kind === "unanswered") return true;
      return false;
    },

    stageOf,
  };
}
