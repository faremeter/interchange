import { describe, expect, test } from "bun:test";

import { isValidRefName } from "./ref-name";

describe("isValidRefName", () => {
  test.each([
    "refs/heads/main",
    "refs/heads/feature/a-b_c",
    "refs/heads/a.b",
    "refs/tags/v1.2.3",
    "refs/heads/a@b",
    "refs/heads/main.locked",
    "refs/heads/ünïcode",
    "main",
  ])("accepts %p", (ref) => {
    expect(isValidRefName(ref)).toBe(true);
  });

  test.each([
    ["an empty name", ""],
    ["`..`", "refs/heads/a..b"],
    ["`//`", "refs//heads/main"],
    ["a leading `/`", "/refs/heads/main"],
    ["a trailing `/`", "refs/heads/main/"],
    ["a leading `.`", ".refs/heads/main"],
    ["a trailing `.`", "refs/heads/main."],
    ["a component that starts with `.`", "refs/heads/.hidden"],
    ["a component that ends with `.`", "refs/heads/a./b"],
    ["a component that ends in `.lock`", "refs/heads/main.lock/b"],
    ["a name that ends in `.lock`", "refs/heads/main.lock"],
    ["`@{`", "refs/heads/a@{1}"],
    ["a bare `@`", "@"],
    ["a space", "refs/heads/a b"],
    ["a tab", "refs/heads/a\tb"],
    ["a NUL", "refs/heads/a\u0000b"],
    ["DEL", "refs/heads/a\u007fb"],
    ["`~`", "refs/heads/a~1"],
    ["`^`", "refs/heads/a^1"],
    ["`:`", "refs/heads/a:b"],
    ["`?`", "refs/heads/a?b"],
    ["`*`", "refs/heads/a*"],
    ["`[`", "refs/heads/a[b"],
    ["`\\`", "refs/heads/a\\b"],
  ])("rejects %s", (_case, ref) => {
    expect(isValidRefName(ref)).toBe(false);
  });
});
