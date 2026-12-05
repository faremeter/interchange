import type { MatchedGrant } from "./types";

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
