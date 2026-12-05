import { describe, test, expect } from "bun:test";
import { type } from "arktype";

import {
  MAIL_ACCEPT_ACTION,
  MAIL_ACCEPT_NAMESPACE,
  MailAccept,
  isMailAcceptCoordType,
  isMailAcceptNamespaceResource,
  mailAcceptRelationToken,
  mailAcceptResource,
  parseMailAcceptResource,
  resolveMailAcceptRelations,
  type MailAcceptRelation,
} from "./mail-accept";

describe("MailAccept validator", () => {
  test("accepts well-formed explicit ids and relational toggles", () => {
    const result = MailAccept({
      invoker: true,
      principals: ["prn_alice", "prn_bob"],
      assets: ["ast_report"],
    });
    expect(result instanceof type.errors).toBe(false);
  });

  test("accepts an empty policy", () => {
    expect(MailAccept({}) instanceof type.errors).toBe(false);
  });

  test("rejects an empty principals id at the boundary", () => {
    expect(MailAccept({ principals: [""] }) instanceof type.errors).toBe(true);
  });

  test("rejects a principals id containing a colon", () => {
    expect(MailAccept({ principals: ["prn:bad"] }) instanceof type.errors).toBe(
      true,
    );
  });

  test("rejects an assets id containing a colon", () => {
    expect(MailAccept({ assets: ["ast:bad"] }) instanceof type.errors).toBe(
      true,
    );
  });

  test("rejects a wildcard principals or assets id", () => {
    expect(MailAccept({ principals: ["*"] }) instanceof type.errors).toBe(true);
    expect(MailAccept({ principals: ["prn_*"] }) instanceof type.errors).toBe(
      true,
    );
    expect(MailAccept({ assets: ["*"] }) instanceof type.errors).toBe(true);
  });

  test("rejects an undeclared key", () => {
    expect(MailAccept({ parrent: true }) instanceof type.errors).toBe(true);
  });
});

describe("isMailAcceptNamespaceResource", () => {
  test("holds for the bare namespace and every mail.accept resource", () => {
    expect(isMailAcceptNamespaceResource("mail.accept")).toBe(true);
    expect(isMailAcceptNamespaceResource("mail.accept:*")).toBe(true);
    expect(isMailAcceptNamespaceResource("mail.accept:principal:prn_a")).toBe(
      true,
    );
  });

  test("does not hold for broader or look-alike resources", () => {
    expect(isMailAcceptNamespaceResource("*")).toBe(false);
    expect(isMailAcceptNamespaceResource("mail.*")).toBe(false);
    expect(isMailAcceptNamespaceResource("mail.accept*")).toBe(false);
    expect(isMailAcceptNamespaceResource("mail.acceptor:x")).toBe(false);
  });
});

describe("constants", () => {
  test("namespace and action are the fixed grammar tokens", () => {
    expect(MAIL_ACCEPT_NAMESPACE).toBe("mail.accept");
    expect(MAIL_ACCEPT_ACTION).toBe("accept");
  });
});

describe("mailAcceptResource", () => {
  test("builds the exact resource for each coord type", () => {
    expect(mailAcceptResource("principal", "agt_abc")).toBe(
      "mail.accept:principal:agt_abc",
    );
    expect(mailAcceptResource("asset", "ast_123")).toBe(
      "mail.accept:asset:ast_123",
    );
    expect(mailAcceptResource("tenant", "ten_xyz")).toBe(
      "mail.accept:tenant:ten_xyz",
    );
  });

  test("throws on an empty id", () => {
    expect(() => mailAcceptResource("principal", "")).toThrow();
  });

  test("throws on an id containing a colon", () => {
    expect(() => mailAcceptResource("principal", "agt:abc")).toThrow();
  });

  test("throws on an id containing a wildcard", () => {
    expect(() => mailAcceptResource("principal", "*")).toThrow();
    expect(() => mailAcceptResource("asset", "ast_*")).toThrow();
  });
});

describe("parseMailAcceptResource", () => {
  test("round-trips a built resource for each coord type", () => {
    const cases: {
      coordType: "principal" | "asset" | "tenant";
      id: string;
    }[] = [
      { coordType: "principal", id: "agt_abc" },
      { coordType: "asset", id: "ast_123" },
      { coordType: "tenant", id: "ten_xyz" },
    ];

    for (const { coordType, id } of cases) {
      const resource = mailAcceptResource(coordType, id);
      expect(parseMailAcceptResource(resource)).toEqual({ coordType, id });
    }
  });

  test("returns null for a non-mail.accept resource", () => {
    expect(parseMailAcceptResource("agent:agt_abc")).toBeNull();
    expect(parseMailAcceptResource("mail.other:principal:agt_abc")).toBeNull();
  });

  test("returns null for an unknown coord type", () => {
    expect(parseMailAcceptResource("mail.accept:role:agt_abc")).toBeNull();
  });

  test("returns null for the wrong segment count", () => {
    expect(parseMailAcceptResource("mail.accept:principal")).toBeNull();
    expect(parseMailAcceptResource("mail.accept:principal:agt:abc")).toBeNull();
    expect(parseMailAcceptResource("mail.accept")).toBeNull();
  });

  test("returns null for an empty id", () => {
    expect(parseMailAcceptResource("mail.accept:principal:")).toBeNull();
  });

  test("returns null for an id that is a wildcard pattern", () => {
    expect(parseMailAcceptResource("mail.accept:principal:*")).toBeNull();
    expect(parseMailAcceptResource("mail.accept:tenant:tnt_*")).toBeNull();
  });
});

describe("isMailAcceptCoordType", () => {
  test("accepts the three coord types", () => {
    expect(isMailAcceptCoordType("principal")).toBe(true);
    expect(isMailAcceptCoordType("asset")).toBe(true);
    expect(isMailAcceptCoordType("tenant")).toBe(true);
  });

  test("rejects anything else", () => {
    expect(isMailAcceptCoordType("role")).toBe(false);
    expect(isMailAcceptCoordType("")).toBe(false);
    expect(isMailAcceptCoordType("Principal")).toBe(false);
    expect(isMailAcceptCoordType("hasOwnProperty")).toBe(false);
  });
});

describe("mailAcceptRelationToken", () => {
  test("builds the exact marker for each relation", () => {
    const cases: { relation: MailAcceptRelation; token: string }[] = [
      { relation: "invoker", token: "mail.accept:invoker" },
      { relation: "self", token: "mail.accept:self" },
      { relation: "tenant", token: "mail.accept:tenant" },
      { relation: "correspondent", token: "mail.accept:correspondent" },
    ];

    for (const { relation, token } of cases) {
      expect(mailAcceptRelationToken(relation)).toBe(token);
    }
  });
});

describe("resolveMailAcceptRelations", () => {
  test("yields the empty set when the authored value is absent", () => {
    // Every relation is opt-in: an absent policy accepts nothing on the
    // relational axis, matching the admission gate's default-deny.
    expect(resolveMailAcceptRelations(undefined)).toEqual(
      new Set<MailAcceptRelation>(),
    );
    expect(resolveMailAcceptRelations({})).toEqual(
      new Set<MailAcceptRelation>(),
    );
  });

  test("enables only the relations authored true", () => {
    expect(resolveMailAcceptRelations({ invoker: true })).toEqual(
      new Set<MailAcceptRelation>(["invoker"]),
    );
    expect(
      resolveMailAcceptRelations({ tenant: true, correspondent: true }),
    ).toEqual(new Set<MailAcceptRelation>(["tenant", "correspondent"]));
  });

  test("an explicit false is the same as absent (off)", () => {
    expect(resolveMailAcceptRelations({ invoker: false })).toEqual(
      new Set<MailAcceptRelation>(),
    );
  });

  test("enables all relations when every relation is authored true", () => {
    expect(
      resolveMailAcceptRelations({
        invoker: true,
        self: true,
        tenant: true,
        correspondent: true,
      }),
    ).toEqual(
      new Set<MailAcceptRelation>([
        "invoker",
        "self",
        "tenant",
        "correspondent",
      ]),
    );
  });
});
