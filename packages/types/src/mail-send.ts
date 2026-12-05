import {
  coordResource,
  defineCoordGrammar,
  isNamespaceResource,
  type Coordinate,
} from "./authz";

export const MAIL_SEND_NAMESPACE = "mail.send";

/**
 * Whether a grant resource lies inside the `mail.send` namespace. This is
 * exactly the set of grants the outbound send gate evaluates.
 */
export function isMailSendNamespaceResource(resource: string): boolean {
  return isNamespaceResource(MAIL_SEND_NAMESPACE, resource);
}

export const MAIL_SEND_ACTION = "send";

/**
 * `mail.send` adds a `domain` coordinate below the local coordinates. Every
 * recipient address whose domain is a host name has one, so such a recipient
 * that the hub cannot resolve to a local principal is still named by its
 * domain.
 */
export const MAIL_SEND_GRAMMAR = defineCoordGrammar({
  namespace: MAIL_SEND_NAMESPACE,
  action: MAIL_SEND_ACTION,
  coordTypes: ["domain", "tenant", "asset", "principal"],
});

export type MailSendCoordType = (typeof MAIL_SEND_GRAMMAR.coordTypes)[number];

export type MailSendCoordinate = Coordinate<MailSendCoordType>;

export function mailSendResource(
  coordType: MailSendCoordType,
  id: string,
): string {
  return coordResource(MAIL_SEND_GRAMMAR, coordType, id);
}
