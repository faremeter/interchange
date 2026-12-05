import { type } from "arktype";

import {
  coordResource,
  defineCoordGrammar,
  isGrammarCoordType,
  isNamespaceResource,
  isValidCoordId,
  parseCoordResource,
  type Coordinate,
} from "./authz";

export const MAIL_ACCEPT_NAMESPACE = "mail.accept";

/**
 * Whether a grant resource lies inside the `mail.accept` namespace. This is
 * exactly the set of grants the inbound admission gate evaluates.
 */
export function isMailAcceptNamespaceResource(resource: string): boolean {
  return isNamespaceResource(MAIL_ACCEPT_NAMESPACE, resource);
}

/**
 * A per-workflow relational accept-rule set: the author's declaration of which
 * senders a deployment accepts inbound mail from, keyed by the sender's relation
 * to the deployment. The relational toggles admit a sender the deployment stands
 * in that relation to:
 *
 * - `invoker` -- the deployment's deployer, its invoker of record: the
 *   principal that deployed it, a user or another run. It names the same
 *   principal whoever triggers the run, so mail from any other sender needs
 *   another rule.
 * - `self` -- a deployment of any definition backed by the same workflow
 *   asset. One asset backs many definitions (one per wire hash), so this
 *   trusts every definition the asset backs, not only other versions of this
 *   one. The rule stays valid when the definition's content changes.
 * - `tenant` -- any principal in the same tenant: its users and its
 *   deployments.
 * - `correspondent` -- the reply from a party the deployment mailed.
 *
 * `principals` and `assets` name explicit senders by id: a principal id the
 * deployment accepts regardless of relation, and a workflow asset id whose
 * deployments the author accepts. An asset id admits a deployment of every
 * definition that the asset backs. Both id kinds are global, so an explicit id
 * can name a sender in another tenant.
 *
 * Enforcement: `invoker`, `self`, `tenant`, and the explicit
 * `principals`/`assets` are resolved at launch into `mail.accept` grant
 * rows; `correspondent` is minted at the send instant when the deployment mails
 * a party, so that party's reply is admitted. Every relation the schema accepts
 * is enforced by the inbound admission gate -- there is no declarable-but-inert
 * relation.
 *
 * The object is SPARSE: every key is optional, and an omitted key is NOT a
 * default of any kind here. Each relation is opt-in: an absent toggle resolves
 * OFF in the shared accept-rule resolver, so a definition accepts nothing on the
 * relational axis unless it declares a relation. Keeping the field sparse means
 * the content hash covers only what the author actually declared, so a
 * definition that omits the field hashes identically to one authored before the
 * field existed. Undeclared keys are rejected so a typo such as `invokr` or
 * `principal` fails at the wire boundary rather than riding through as an inert
 * unknown key.
 */
export const MailAccept = type({
  "invoker?": "boolean",
  "self?": "boolean",
  "tenant?": "boolean",
  "correspondent?": "boolean",
  "principals?": "string[]",
  "assets?": "string[]",
})
  .onUndeclaredKey("reject")
  // A raw wire definition reaches this schema without passing through
  // `defineWorkflow`, so an authored id that violates the coordinate grammar is
  // untrusted input that must be rejected here rather than throwing later in the
  // capability walk. Reject an explicit `principals`/`assets` id that could
  // not compose into a `mail.accept:<type>:<id>` resource.
  .narrow((accept, ctx) => {
    for (const key of ["principals", "assets"] as const) {
      const ids = accept[key];
      if (ids === undefined) continue;
      for (const id of ids) {
        if (!isValidCoordId(id)) {
          return ctx.mustBe(
            `a non-empty ${key} id without ":" or "*" (received ${JSON.stringify(id)})`,
          );
        }
      }
    }
    return true;
  });
export type MailAccept = typeof MailAccept.infer;

/**
 * The relational keys of `MailAccept`: every boolean toggle the schema
 * declares. Derived from the schema, so a relation added to it is a relation
 * here, and the shared resolver fails the type check until it handles it.
 */
export type MailAcceptRelation = {
  [K in keyof MailAccept]-?: NonNullable<MailAccept[K]> extends boolean
    ? K
    : never;
}[keyof MailAccept];

export const MAIL_ACCEPT_ACTION = "accept";

/**
 * In `mail.accept` an `asset` coordinate names a workflow asset, not one
 * workflow definition. One asset backs many definitions (one per wire hash),
 * so a grant on an asset trusts every definition that the asset backs. The
 * grant stays valid when a definition's content changes.
 */
export const MAIL_ACCEPT_GRAMMAR = defineCoordGrammar({
  namespace: MAIL_ACCEPT_NAMESPACE,
  action: MAIL_ACCEPT_ACTION,
  coordTypes: ["tenant", "asset", "principal"],
});

/** The coordinate types the hub resolves for a local principal. */
export type MailAcceptCoordType =
  (typeof MAIL_ACCEPT_GRAMMAR.coordTypes)[number];

export type MailAcceptCoordinate = Coordinate<MailAcceptCoordType>;

export function isMailAcceptCoordType(
  value: string,
): value is MailAcceptCoordType {
  return isGrammarCoordType(MAIL_ACCEPT_GRAMMAR, value);
}

export function mailAcceptResource(
  coordType: MailAcceptCoordType,
  id: string,
): string {
  return coordResource(MAIL_ACCEPT_GRAMMAR, coordType, id);
}

export function parseMailAcceptResource(
  resource: string,
): MailAcceptCoordinate | null {
  return parseCoordResource(MAIL_ACCEPT_GRAMMAR, resource);
}

/*
 * The RELATIONAL `mail.accept:<relation>` approval markers.
 *
 * A relation names one class of counterparty that a `mail.accept` policy may
 * approve at deploy time: the workflow invoker, the workflow itself, the
 * tenant, or an established correspondent. The deploy-time
 * marker string is OPAQUE: the approval gate compares it by exact set
 * membership and nothing parses it. Only the concrete coordinate grammar
 * above (`mail.accept:<coord-type>:<id>`) is parsed and matched at run
 * time. For relations, this module therefore provides a formatter (relation
 * to marker string), the relation enum, and the shared default resolver — but
 * no relation parser and no relation predicate, because nothing consumes
 * them.
 *
 * The relation token space is unambiguous against the concrete-coordinate
 * space: a concrete coordinate has three segments with a
 * `MailAcceptCoordType` in segment two, while a relation token has two
 * segments with a relation word in segment two. Segment count is the
 * disambiguator; `tenant` is a member of both sets, so the two never overlap
 * only because the segment counts differ.
 */

// Keyed by every relation the `MailAccept` schema declares, so a relation added
// to the schema fails the type check here until the resolver lists it.
const MAIL_ACCEPT_RELATIONS: Record<MailAcceptRelation, MailAcceptRelation> = {
  invoker: "invoker",
  self: "self",
  tenant: "tenant",
  correspondent: "correspondent",
};

export function mailAcceptRelationToken(relation: MailAcceptRelation): string {
  return `${MAIL_ACCEPT_NAMESPACE}:${relation}`;
}

/**
 * The single authoritative home for the relational enablement rule. Callers
 * must never re-derive it: a relation is enabled only when authored `true`. A
 * wholly absent authored value yields the empty set -- a definition accepts
 * nothing on the relational axis unless it opts in, matching the admission
 * gate's default-deny.
 */
export function resolveMailAcceptRelations(
  authored: MailAccept | undefined,
): Set<MailAcceptRelation> {
  const enabled = new Set<MailAcceptRelation>();
  for (const relation of Object.values(MAIL_ACCEPT_RELATIONS)) {
    if (authored?.[relation] === true) enabled.add(relation);
  }
  return enabled;
}
