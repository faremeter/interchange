import { describe, expect, test } from "bun:test";

import { deepStrictEqual } from "./deep-equal";

describe("deepStrictEqual", () => {
  test("compares primitives with Object.is semantics", () => {
    expect(deepStrictEqual(1, 1)).toBe(true);
    expect(deepStrictEqual(NaN, NaN)).toBe(true);
    expect(deepStrictEqual(0, -0)).toBe(false);
    expect(deepStrictEqual("a", "a")).toBe(true);
    expect(deepStrictEqual(null, null)).toBe(true);
    expect(deepStrictEqual(null, undefined)).toBe(false);
  });

  test("distinguishes present undefined key from absent key", () => {
    expect(deepStrictEqual({ a: 1, b: undefined }, { a: 1 })).toBe(false);
    expect(
      deepStrictEqual({ a: 1, b: undefined }, { a: 1, b: undefined }),
    ).toBe(true);
  });

  test("compares nested objects and arrays independent of key order", () => {
    expect(
      deepStrictEqual(
        { b: [1, { y: true, x: null }], a: "ok" },
        { a: "ok", b: [1, { x: null, y: true }] },
      ),
    ).toBe(true);
    expect(deepStrictEqual([1, 2], [1, 2, 3])).toBe(false);
    expect(deepStrictEqual([], {})).toBe(false);
  });

  test("compares Uint8Array, Date, and RegExp values", () => {
    expect(
      deepStrictEqual(new Uint8Array([1, 2, 3]), new Uint8Array([1, 2, 3])),
    ).toBe(true);
    expect(
      deepStrictEqual(new Uint8Array([1, 2, 3]), new Uint8Array([1, 2, 4])),
    ).toBe(false);
    expect(
      deepStrictEqual(
        new Date("2026-01-01T00:00:00Z"),
        new Date("2026-01-01T00:00:00Z"),
      ),
    ).toBe(true);
    expect(deepStrictEqual(/abc/gi, /abc/gi)).toBe(true);
    expect(deepStrictEqual(/abc/g, /abc/i)).toBe(false);
  });

  test("compares Map and Set entries structurally", () => {
    expect(
      deepStrictEqual(
        new Map([[{ a: 1 }, [1, 2]]]),
        new Map([[{ a: 1 }, [1, 2]]]),
      ),
    ).toBe(true);
    expect(
      deepStrictEqual(
        new Map([[{ a: 1 }, [1, 2]]]),
        new Map([[{ a: 1 }, [1, 3]]]),
      ),
    ).toBe(false);
    expect(
      deepStrictEqual(
        new Set([{ a: 1 }, { b: 2 }]),
        new Set([{ b: 2 }, { a: 1 }]),
      ),
    ).toBe(true);
    expect(
      deepStrictEqual(
        new Set([{ a: 1 }, { a: 1 }]),
        new Set([{ a: 1 }, { b: 2 }]),
      ),
    ).toBe(false);
  });

  test("compares ArrayBuffer, boxed primitives, Error, and RegExp.lastIndex", () => {
    expect(
      deepStrictEqual(
        new Uint8Array([1, 2]).buffer,
        new Uint8Array([1, 2]).buffer,
      ),
    ).toBe(true);
    expect(
      deepStrictEqual(
        new Uint8Array([1, 2]).buffer,
        new Uint8Array([1, 3]).buffer,
      ),
    ).toBe(false);

    expect(deepStrictEqual(Object(1), Object(1))).toBe(true);
    expect(deepStrictEqual(Object(1), Object(2))).toBe(false);
    expect(deepStrictEqual(Object(true), Object(false))).toBe(false);
    expect(deepStrictEqual(Object(1n), Object(2n))).toBe(false);
    expect(deepStrictEqual(Object("a"), Object("b"))).toBe(false);

    expect(deepStrictEqual(new Error("a"), new Error("a"))).toBe(true);
    expect(deepStrictEqual(new Error("a"), new Error("b"))).toBe(false);
    expect(
      deepStrictEqual(
        new Error("a", { cause: 1 }),
        new Error("a", { cause: 2 }),
      ),
    ).toBe(false);

    const r1 = /abc/g;
    const r2 = /abc/g;
    r1.lastIndex = 2;
    expect(deepStrictEqual(r1, r2)).toBe(false);
    r2.lastIndex = 2;
    expect(deepStrictEqual(r1, r2)).toBe(true);
  });

  test("checks extra own enumerable string and symbol keys on special objects", () => {
    const sym = Symbol("extra");
    expect(deepStrictEqual(Object.assign([1], { a: 1 }), [1])).toBe(false);
    expect(
      deepStrictEqual(
        Object.assign([1], { [sym]: 1 }),
        Object.assign([1], { [sym]: 2 }),
      ),
    ).toBe(false);
    expect(
      deepStrictEqual(
        Object.assign(new Date(1000), { extra: 1 }),
        new Date(1000),
      ),
    ).toBe(false);
    expect(
      deepStrictEqual(Object.assign(new Map(), { extra: 1 }), new Map()),
    ).toBe(false);

    // Non-enumerable own properties on one side must not match enumerable ones
    // on the other (comparison stays symmetric).
    const withHidden = Object.defineProperty({ b: 2 }, "a", {
      value: 1,
      enumerable: false,
    });
    expect(deepStrictEqual({ a: 1 }, withHidden)).toBe(false);
    expect(deepStrictEqual(withHidden, { a: 1 })).toBe(false);
  });

  test("handles cyclic graphs without overflowing the call stack", () => {
    const a: Record<string, unknown> = { x: 1 };
    a["self"] = a;
    const b: Record<string, unknown> = { x: 1 };
    b["self"] = b;
    const c: Record<string, unknown> = { x: 2 };
    c["self"] = c;
    expect(deepStrictEqual(a, b)).toBe(true);
    expect(deepStrictEqual(a, c)).toBe(false);

    // 1-cycle must not match a 2-cycle (matches node:util isDeepStrictEqual).
    const oneCycle: Record<string, unknown> = {};
    oneCycle["x"] = oneCycle;
    const twoCycleA: Record<string, unknown> = {};
    const twoCycleB: Record<string, unknown> = { x: twoCycleA };
    twoCycleA["x"] = twoCycleB;
    expect(deepStrictEqual(oneCycle, twoCycleA)).toBe(false);
  });

  // Comparing an array's indices again as own keys doubles the work per level.
  test("handles deeply nested arrays without exponential blowup", () => {
    let left: unknown = 1;
    let right: unknown = 1;
    for (let i = 0; i < 32; i += 1) {
      left = [left];
      right = [right];
    }
    expect(deepStrictEqual(left, right)).toBe(true);
  });

  test("ignores Symbol.toStringTag spoofing of boxed primitives", () => {
    expect(
      deepStrictEqual(
        { [Symbol.toStringTag]: "Number", a: 1 },
        { [Symbol.toStringTag]: "Number", a: 1 },
      ),
    ).toBe(true);
    expect(
      deepStrictEqual(
        { [Symbol.toStringTag]: "Number", a: 1 },
        { [Symbol.toStringTag]: "Number", a: 2 },
      ),
    ).toBe(false);
  });
});
