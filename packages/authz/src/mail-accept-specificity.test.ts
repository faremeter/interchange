import { describe, test, expect } from "bun:test";

import { evaluateGrants } from "./evaluate";
import type { GrantRule } from "./types";

// These tests pin the grant-evaluation behavior for `mail.accept` coordinate
// resources against the unchanged comparator. The comparator sorts by a flat
// character-count specificity and breaks ties by effect priority
// (deny > ask > allow). No coordinate-specific retune exists; the ordering the
// design requires for these shapes is emergent from that existing behavior.
// These tests lock it in so a future comparator change cannot silently regress
// it. Each test queries one coordinate resource. Grants on two different coord
// types never both match one such query, because the coord type is an anchored
// literal segment; a namespace-wide grant such as `mail.accept:*` does match
// every coord type. How results combine across a sender's coordinates is
// decided by the admission evaluator, not by this comparator.

function grant(
  overrides: Partial<GrantRule> &
    Pick<GrantRule, "resource" | "action" | "effect">,
): GrantRule {
  return {
    id: `grt_${Math.random().toString(36).slice(2, 10)}`,
    origin: "role",
    conditions: null,
    expiresAt: null,
    roleId: null,
    principalId: null,
    ...overrides,
  };
}

describe("mail.accept coordinate specificity", () => {
  test("floor: at equal specificity a competing ask beats allow", async () => {
    const resource = "mail.accept:principal:prn_abc";
    const grants = [
      grant({ resource, action: "accept", effect: "allow" }),
      grant({ resource, action: "accept", effect: "ask" }),
    ];

    const result = await evaluateGrants(grants, resource, "accept", {
      conditions: "pessimistic",
    });

    expect(result.effect).toBe("ask");
  });

  test("exact coordinate allow out-ranks wildcard deny of the same coord type", async () => {
    const resource = "mail.accept:principal:prn_abc";
    const wildcard = "mail.accept:principal:*";
    const grants = [
      grant({ resource: wildcard, action: "accept", effect: "deny" }),
      grant({ resource, action: "accept", effect: "allow" }),
    ];

    const result = await evaluateGrants(grants, resource, "accept", {
      conditions: "pessimistic",
    });

    expect(result.effect).toBe("allow");
    expect(result.resolvedBy?.resource).toBe(resource);
  });

  test("effect breaks ties only at equal specificity", async () => {
    const resource = "mail.accept:tenant:tnt_abc";
    const wildcard = "mail.accept:tenant:*";

    // At equal specificity, effect priority decides: deny beats allow.
    const equal = [
      grant({ resource, action: "accept", effect: "allow" }),
      grant({ resource, action: "accept", effect: "deny" }),
    ];
    expect(
      (
        await evaluateGrants(equal, resource, "accept", {
          conditions: "pessimistic",
        })
      ).effect,
    ).toBe("deny");

    // When specificity differs, it dominates: a more-specific allow beats a
    // less-specific deny. Effect never overrides a specificity difference.
    const unequal = [
      grant({ resource: wildcard, action: "accept", effect: "deny" }),
      grant({ resource, action: "accept", effect: "allow" }),
    ];
    const result = await evaluateGrants(unequal, resource, "accept", {
      conditions: "pessimistic",
    });
    expect(result.effect).toBe("allow");
    expect(result.resolvedBy?.resource).toBe(resource);
  });
});
