import { describe, expect, test } from "bun:test";

import { childOsEnv } from "./child-os-env";

describe("childOsEnv", () => {
  test("passes only PATH, HOME and TMPDIR to a child", () => {
    expect(
      childOsEnv({
        PATH: "/usr/bin",
        HOME: "/home/sidecar",
        TMPDIR: "/var/tmp",
        SIDECAR_TOKEN: "token",
        SIDECAR_CREDENTIAL_ENCRYPTION_KEY: "key",
      }),
    ).toEqual({ PATH: "/usr/bin", HOME: "/home/sidecar", TMPDIR: "/var/tmp" });
  });

  test("refuses a missing or empty PATH", () => {
    expect(() => childOsEnv({ HOME: "/home/sidecar" })).toThrow(/PATH/);
    expect(() => childOsEnv({ PATH: "" })).toThrow(/PATH/);
  });
});
