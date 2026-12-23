import { and, eq } from "drizzle-orm";

import {
  evaluateCoordinateGrants,
  matchPattern,
  timeWindowEvaluator,
  type GrantConditionCheck,
} from "@intx/authz";
import { parseAddress } from "@intx/types/agent-address";
import {
  isGrammarCoordType,
  type ConditionRegistry,
  type GrantRule,
} from "@intx/types/authz";
import {
  isMailSendNamespaceResource,
  MAIL_SEND_GRAMMAR,
  MAIL_SEND_NAMESPACE,
  type MailSendCoordinate,
} from "@intx/types/mail-send";
import type { DB, GrantStoreFactory } from "@intx/db";
import type {
  MailSendAuthorizer,
  MailSendDecision,
  MailSendResult,
  MailSendSender,
} from "@intx/hub-sessions";
import {
  readRunDeploymentOrigin,
  resolveLocalMailParty,
  type LocalMailParty,
} from "@intx/db";
import { principal } from "@intx/db/schema";
import { getLogger } from "@intx/log";

import { collectActingForGrants } from "./run-grant-materialization";

const logger = getLogger(["hub-api", "mail-send-authorization"]);

/**
 * The conditions the hub's mail send check can evaluate: only the clock. The
 * check has no consumer, so a `tool` condition could never hold there. The
 * check evaluates `mail.send` grants with this registry, and any other
 * condition key throws there, so the send fails closed.
 */
export const MAIL_SEND_CONDITION_REGISTRY: Readonly<ConditionRegistry> =
  Object.freeze({
    time_window: timeWindowEvaluator,
  });

/**
 * The send check evaluates a `mail.send` grant on any holder with
 * `MAIL_SEND_CONDITION_REGISTRY`, so a grant check that stores a `mail.send`
 * row passes this check to refuse a condition the send check cannot
 * evaluate.
 */
export const MAIL_SEND_CONDITIONS_CHECK: GrantConditionCheck = {
  place: "a mail send",
  applies: (target) => isMailSendNamespaceResource(target.resource),
  registry: MAIL_SEND_CONDITION_REGISTRY,
};

/**
 * Decide whether a sender may send mail to one recipient.
 *
 * `recipientCoordinates` are the recipient's coordinates: its domain, and its
 * tenant, asset and principal when the hub resolves them. `senderGrants` are
 * the sender's direct and role grants. The winning `mail.send` grant decides,
 * by tier (principal, then asset, then tenant, then domain, then a
 * namespace-wide grant such as `mail.send:*:*`), then the specificity of the
 * coordinate pattern (the action does not count), then effect. A broad `*`
 * or `mail.*` grant is outside the namespace and never allows a send. A
 * recipient with no coordinates matches no grant, so it is refused.
 */
export async function evaluateMailSend(args: {
  recipientCoordinates: readonly MailSendCoordinate[];
  senderGrants: GrantRule[];
  registry: ConditionRegistry;
}): Promise<MailSendResult> {
  const winner = await evaluateCoordinateGrants({
    grammar: MAIL_SEND_GRAMMAR,
    coordinates: args.recipientCoordinates,
    grants: args.senderGrants,
    registry: args.registry,
  });

  if (winner === null) {
    return { allowed: false, effect: null, grant: null };
  }
  switch (winner.effect) {
    case "allow":
      return { allowed: true, effect: "allow", grant: winner };
    case "deny":
      return { allowed: false, effect: "deny", grant: winner };
    case "ask":
      return { allowed: false, effect: null, grant: winner };
    default: {
      const _exhaustive: never = winner.effect;
      throw new Error(`unhandled effect: ${String(_exhaustive)}`);
    }
  }
}

// Dot-separated labels of letters, digits and inner hyphens.
const HOST_NAME =
  /^[a-z0-9](?:[a-z0-9-]*[a-z0-9])?(?:\.[a-z0-9](?:[a-z0-9-]*[a-z0-9])?)*$/;

/**
 * The `domain` coordinate id of a mail address: the part after the `@`, as
 * `parseAddress` splits it, in lower case and without a trailing root dot.
 * Every spelling of one domain therefore gives one id, so a domain grant
 * decides for all of them. Returns `null` when the address does not parse or
 * its domain is not a host name. A recipient whose domain is `null` has no
 * domain coordinate.
 */
export function mailAddressDomain(address: string): string | null {
  const parsed = parseAddress(address);
  if (parsed === null) return null;
  let domain = parsed.domain.toLowerCase();
  if (domain.endsWith(".")) domain = domain.slice(0, -1);
  return HOST_NAME.test(domain) ? domain : null;
}

/**
 * Why a resource can never decide a send as its author means, or `null` when
 * it can, or when it is a grant for other namespaces.
 *
 * The send check reads only grants in the `mail.send` namespace. A pattern
 * outside it that the author wrote toward `mail.send`, such as
 * `mail.send*:domain:x` or `mail.*:domain:x`, matches some send resources but
 * never decides a send, so it is refused. A pattern that matches every send
 * resource, such as `*` or `mail.*`, serves other namespaces and is accepted.
 *
 * A usable resource is either `mail.send:<coord type>:<id>`, with a coord
 * type of the send grammar and a non-empty id, or a pattern whose type
 * segment holds a `*` and whose id part, when present, is one non-empty
 * segment. Any other shape matches no coordinate, so a deny row of that shape
 * would block nothing.
 *
 * Domain coordinates are lower-case host names without a trailing dot (see
 * `mailAddressDomain`), and grant matching is case sensitive. A `domain` id
 * must therefore have that form, and a resource whose type segment holds a
 * `*` must be lower case, because it can match a domain coordinate. A grant
 * id also matches literally, so `mail.send:domain:*example.com` matches
 * `evilexample.com`; `mail.send:domain:*.example.com` names the subdomains
 * of `example.com`.
 */
export function mailSendResourceProblem(resource: string): string | null {
  const quoted = JSON.stringify(resource);
  if (!isMailSendNamespaceResource(resource)) {
    return nearMailSendPattern(resource)
      ? `resource ${quoted} is outside the ${MAIL_SEND_NAMESPACE} namespace, so it never decides a send; write a ${MAIL_SEND_NAMESPACE}:<coord type>:<id> grant, and a separate grant for other namespaces`
      : null;
  }
  if (resource === MAIL_SEND_NAMESPACE) {
    return `${MAIL_SEND_NAMESPACE} resource ${quoted} names no coordinate`;
  }

  const rest = resource.slice(MAIL_SEND_NAMESPACE.length + 1);
  const [coordType = "", ...idSegments] = rest.split(":");
  const lowerCase = `${MAIL_SEND_NAMESPACE} resource ${quoted} can match a domain coordinate, so it must be lower case`;
  const shape = `${MAIL_SEND_NAMESPACE} resource ${quoted} must be ${MAIL_SEND_NAMESPACE}:<coord type>:<id>`;
  const id = idSegments.join(":");
  // A coordinate id holds no `:` and is not empty, so an id part with more
  // than one segment, or an empty one, matches no coordinate.
  if (idSegments.length > 1 || (idSegments.length === 1 && id.length === 0)) {
    return shape;
  }
  // A wildcard type segment also matches tenant, asset and principal ids, and
  // a coordinate id may hold a `.`, so its id part gets no host-name check:
  // `mail.send:*:evil.com.` can match a non-domain id.
  if (coordType.includes("*")) {
    return rest === rest.toLowerCase() ? null : lowerCase;
  }
  if (!isGrammarCoordType(MAIL_SEND_GRAMMAR, coordType)) {
    return `${MAIL_SEND_NAMESPACE} resource ${quoted} names an unknown coord type; use one of ${MAIL_SEND_GRAMMAR.coordTypes.join(", ")}`;
  }
  if (idSegments.length !== 1) return shape;
  if (coordType === "domain") {
    if (id !== id.toLowerCase()) return lowerCase;
    // A domain coordinate is a host name without a trailing dot. Test a
    // pattern with each `*` read as one letter.
    if (!HOST_NAME.test(id.replaceAll("*", "a"))) {
      return `${MAIL_SEND_NAMESPACE} resource ${quoted} names no domain coordinate; write the domain as a host name in lower case, without a trailing dot`;
    }
  }
  return null;
}

// Whether a pattern outside the namespace was written toward `mail.send` and
// matches only some send resources. Its text before the first `*` is a start
// of `mail.send:` that names at least the `mail.` family, so the author typed
// toward the namespace; a shorter text, such as the `m` of `m*:read`, or a
// pattern that starts with `*`, such as `*:prn_a`, serves other namespaces.
// A pattern that ends in `*` and matches `mail.send:` matches every send
// resource, so it is a broad grant and not a near miss, unless its text names
// the whole namespace, as `mail.send*` does: no other namespace starts with
// that text, so it is a mistyped `mail.send:*`.
function nearMailSendPattern(resource: string): boolean {
  const star = resource.indexOf("*");
  if (star < 0) return false;
  const prefix = resource.slice(0, star);
  if (!prefix.startsWith("mail.")) return false;
  if (!`${MAIL_SEND_NAMESPACE}:`.startsWith(prefix)) return false;
  if (prefix === MAIL_SEND_NAMESPACE) return true;
  return !(
    resource.endsWith("*") && matchPattern(resource, `${MAIL_SEND_NAMESPACE}:`)
  );
}

export type MailSendAuthorizerDeps = {
  db: DB["db"];
  grantStoreFor: GrantStoreFactory;
};

/**
 * Decide, for each recipient, whether the sender may send it mail: the
 * sender's `mail.send` grants (direct and role, unexpired, in its tenant)
 * against the recipient's coordinates. A recipient whose domain is a host
 * name has a `domain` coordinate; a local run or user also has its principal
 * and tenant coordinates, and a run its definition's asset. A recipient's coordinates do
 * not depend on its signing key or run state, so a deny on a recipient always
 * reaches it.
 *
 * A sender address that names no deployment with a run principal is
 * `sender_unresolved`, and no recipient is decided. The sender's principal
 * status is not read: a run deactivates its principal when it ends, and mail
 * it sent before then, held or still in flight, is decided by its grants. To
 * stop a run's sends, deny or remove its send grant.
 *
 * A recipient whose coordinates cannot be resolved (an ambiguous address, a
 * query fault) gets an `unresolved` decision and is logged; the other
 * recipients are still decided. A recipient with no coordinate at all -- not
 * a local party, and no domain that is a host name, such as an address
 * literal -- matches no grant, so it is refused.
 *
 * A run whose deployment acts for a person sends only where that person may
 * send too, and nowhere once they are no longer active.
 *
 * The send check has no consumer, so it evaluates conditions with
 * `MAIL_SEND_CONDITION_REGISTRY` and not the hub's full registry. A stored
 * grant with a condition outside it throws, and the send fails closed.
 *
 * A fault while resolving the sender, reading its grants or evaluating a
 * grant rejects the returned promise. The caller refuses every recipient
 * then.
 */
export function createMailSendAuthorizer(
  deps: MailSendAuthorizerDeps,
): MailSendAuthorizer {
  return async ({ sender, recipients }) => {
    const resolved = await resolveSender(deps.db, sender);
    if (!resolved.ok) return resolved;

    const grantStore = deps.grantStoreFor(deps.db);
    const senderGrants = await grantStore.collectGrants(
      resolved.principalId,
      resolved.tenantId,
    );
    const origin = await readRunDeploymentOrigin(deps.db, resolved.principalId);
    // Whoever runs a registered sidecar can send anything as a run on it, and
    // deploy a run elsewhere that sends for them.
    const actingForGrants =
      origin !== null &&
      (origin.onRegisteredSidecars || origin.actingForId !== null)
        ? await collectActingForGrants(
            deps.db,
            grantStore,
            resolved.tenantId,
            origin.actingForId,
          )
        : null;

    const decisions: MailSendDecision[] = [];
    for (const recipient of recipients) {
      let coordinates: MailSendCoordinate[];
      try {
        coordinates = await recipientCoordinates(deps.db, recipient);
      } catch (cause) {
        logger.error`Refused mail to ${recipient}: resolving its coordinates failed: ${cause instanceof Error ? cause.message : String(cause)}`;
        decisions.push({ recipient, outcome: "unresolved", allowed: false });
        continue;
      }
      let result = await evaluateMailSend({
        recipientCoordinates: coordinates,
        senderGrants,
        registry: MAIL_SEND_CONDITION_REGISTRY,
      });
      if (result.allowed && actingForGrants !== null) {
        const bound = await evaluateMailSend({
          recipientCoordinates: coordinates,
          senderGrants: actingForGrants,
          registry: MAIL_SEND_CONDITION_REGISTRY,
        });
        if (!bound.allowed) result = bound;
      }
      decisions.push({ recipient, outcome: "evaluated", ...result });
    }
    return { ok: true, decisions };
  };
}

async function resolveSender(
  db: DB["db"],
  sender: MailSendSender,
): Promise<
  | { ok: true; principalId: string; tenantId: string }
  | { ok: false; reason: "sender_unresolved" }
> {
  if (sender.kind === "principal") {
    return {
      ok: true,
      principalId: sender.principalId,
      tenantId: sender.tenantId,
    };
  }

  const party = await resolveLocalMailParty(db, sender.address);
  if (party === null || party.kind !== "run") {
    return { ok: false, reason: "sender_unresolved" };
  }
  // Deploy creates the run principal, so it exists before the first trigger.
  const [row] = await db
    .select({ id: principal.id })
    .from(principal)
    .where(
      and(
        eq(principal.id, party.principalId),
        eq(principal.tenantId, party.tenantId),
      ),
    )
    .limit(1);
  if (row === undefined) return { ok: false, reason: "sender_unresolved" };
  return { ok: true, principalId: party.principalId, tenantId: party.tenantId };
}

async function recipientCoordinates(
  db: DB["db"],
  recipient: string,
): Promise<MailSendCoordinate[]> {
  const coordinates: MailSendCoordinate[] = [];
  const domain = mailAddressDomain(recipient);
  if (domain !== null) coordinates.push({ coordType: "domain", id: domain });
  const party = await resolveLocalMailParty(db, recipient);
  if (party !== null) coordinates.push(...partyCoordinates(party));
  return coordinates;
}

function partyCoordinates(party: LocalMailParty): MailSendCoordinate[] {
  const coordinates: MailSendCoordinate[] = [
    { coordType: "principal", id: party.principalId },
    { coordType: "tenant", id: party.tenantId },
  ];
  if (party.kind === "run" && party.assetId !== null) {
    coordinates.push({ coordType: "asset", id: party.assetId });
  }
  return coordinates;
}
