import { describe, expect, test } from "bun:test";
import { createHash } from "node:crypto";

import { sha256Hex } from "./hex";

function oracle(bytes: Uint8Array): string {
  return createHash("sha256").update(bytes).digest("hex");
}

describe("sha256Hex", () => {
  test("matches the known vectors as 64 lowercase hex characters", async () => {
    expect(await sha256Hex(new Uint8Array())).toBe(
      "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
    );
    expect(await sha256Hex(new TextEncoder().encode("abc"))).toBe(
      "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad",
    );
  });

  test("hashes only the bytes of a subarray view", async () => {
    const view = new TextEncoder().encode("xxhelloyy").subarray(2, 7);
    expect(await sha256Hex(view)).toBe(
      oracle(new TextEncoder().encode("hello")),
    );
  });
});
