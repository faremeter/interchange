import { describe, test, expect } from "bun:test";

import { coordTypeTier, defineCoordGrammar, isValidCoordId } from "./authz";

const LOW_HIGH = defineCoordGrammar({
  namespace: "test.ns",
  action: "use",
  coordTypes: ["low", "high"],
});

describe("isValidCoordId", () => {
  test("accepts a non-empty id without a colon", () => {
    expect(isValidCoordId("prn_alice")).toBe(true);
  });

  test("rejects an empty id", () => {
    expect(isValidCoordId("")).toBe(false);
  });

  test("rejects an id containing a colon", () => {
    expect(isValidCoordId("prn:bad")).toBe(false);
  });

  test("rejects an id containing a wildcard", () => {
    expect(isValidCoordId("*")).toBe(false);
    expect(isValidCoordId("prn_*")).toBe(false);
  });
});

describe("coord grammar", () => {
  test("gives tier 0 to a type segment that is not a coord type", () => {
    expect(coordTypeTier(LOW_HIGH, "constructor")).toBe(0);
    expect(coordTypeTier(LOW_HIGH, "toString")).toBe(0);
    expect(coordTypeTier(LOW_HIGH, "*")).toBe(0);
    expect(coordTypeTier(LOW_HIGH, "low")).toBe(1);
    expect(coordTypeTier(LOW_HIGH, "high")).toBe(2);
  });

  test("rejects a namespace with a colon and duplicate coord types", () => {
    expect(() =>
      defineCoordGrammar({ namespace: "a:b", action: "use", coordTypes: [] }),
    ).toThrow();
    expect(() =>
      defineCoordGrammar({
        namespace: "test.ns",
        action: "use",
        coordTypes: ["low", "low"],
      }),
    ).toThrow();
  });
});
