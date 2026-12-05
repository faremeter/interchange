import { describe, test } from "bun:test";

import type { AssertEqual, AssertReadsSource } from "./type-equality";

// The type check is the assertion: each `satisfies` line fails the build if
// the helper gives the wrong answer. The tests have no runtime check.

type Source = { a: string; b?: number };

describe("AssertEqual", () => {
  test("accepts only the same type", () => {
    true satisfies AssertEqual<{ a: string }, { a: string }>;
    false satisfies AssertEqual<{ a: string }, { a: string; b: string }>;
    false satisfies AssertEqual<{ a?: string }, { a: string }>;
    false satisfies AssertEqual<{ a: string }, { a: string | number }>;
    false satisfies AssertEqual<{ a: string }, { a: string; b?: string }>;
  });
});

describe("AssertReadsSource", () => {
  test("accepts only a reader that names no field the source lacks", () => {
    true satisfies AssertReadsSource<Source, { a: string }>;
    true satisfies AssertReadsSource<Source, { b?: number }>;
    false satisfies AssertReadsSource<Source, { c?: number }>;
    false satisfies AssertReadsSource<Source, { b: number }>;
    false satisfies AssertReadsSource<Source, { a: "x" }>;
    true satisfies AssertReadsSource<
      { k: "x"; a: string } | { k: "y"; b: string },
      { k: string }
    >;
    false satisfies AssertReadsSource<
      { k: "x"; a: string } | { k: "y"; b: string },
      { a?: string }
    >;
  });
});
