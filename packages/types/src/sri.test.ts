import { describe, expect, test } from "bun:test";

import { sha512Integrity } from "./sri";

describe("sha512Integrity", () => {
  test("computes RFC/SRI sha512 digest matching known empty and text vectors", async () => {
    expect(await sha512Integrity(new Uint8Array(0))).toBe(
      "sha512-z4PhNX7vuL3xVChQ1m2AB9Yg5AULVxXcg/SpIdNs6c5H0NE8XYXysP+DGNKHfuwvY7kxvUdBeoGlODJ6+SfaPg==",
    );
    expect(await sha512Integrity(new TextEncoder().encode("hello"))).toBe(
      "sha512-m3HSJL1i83hdltRq0+o9czGb+8KJDKra4t/3JRlnPKcjI8PZm6XBHXx6zG4UuMXaDEZjR1wuXDre9G9zvN7AQw==",
    );
  });
});
