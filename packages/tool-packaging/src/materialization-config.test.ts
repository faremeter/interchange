import { describe, expect, test } from "bun:test";

import { hostPlatform, parseToolRegistries } from "./materialization-config";

const EMPTY_REGISTRY_MESSAGE =
  "SIDECAR_TOOL_REGISTRIES is set but empty — unset the variable to use the default npmjs registry";

describe("parseToolRegistries", () => {
  test("undefined returns a fresh npmjs map", () => {
    const first = parseToolRegistries(undefined);
    const second = parseToolRegistries(undefined);
    expect(first).not.toBe(second);
    expect([...first.entries()]).toEqual([
      ["npmjs", { url: "https://registry.npmjs.org" }],
    ]);
    expect([...second.entries()]).toEqual([
      ["npmjs", { url: "https://registry.npmjs.org" }],
    ]);
  });

  test("empty or whitespace throws", () => {
    expect(() => parseToolRegistries("")).toThrow(EMPTY_REGISTRY_MESSAGE);
    expect(() => parseToolRegistries("   ")).toThrow(EMPTY_REGISTRY_MESSAGE);
  });

  test("invalid JSON throws", () => {
    expect(() => parseToolRegistries("{")).toThrow(
      /^SIDECAR_TOOL_REGISTRIES is not valid JSON$/,
    );
  });

  test("schema failure names each failing entry field", () => {
    expect(() => parseToolRegistries("[{}]")).toThrow(
      /^SIDECAR_TOOL_REGISTRIES failed validation: \[0\]\.name must be a string; \[0\]\.url must be a string$/,
    );
  });

  test.each(["{}", "null", '"npmjs"', "5"])(
    "a value that is not an array names the value: %s",
    (raw) => {
      expect(() => parseToolRegistries(raw)).toThrow(
        /^SIDECAR_TOOL_REGISTRIES failed validation: the value must be an array$/,
      );
    },
  );

  test("a duplicate name throws", () => {
    const raw = JSON.stringify([
      { name: "npmjs", url: "https://registry.npmjs.org" },
      { name: "npmjs", url: "https://example.test" },
    ]);
    expect(() => parseToolRegistries(raw)).toThrow(
      'SIDECAR_TOOL_REGISTRIES has duplicate registry name "npmjs"',
    );
  });

  test("omitted auth stays omitted and a present auth is kept", () => {
    const raw = JSON.stringify([
      { name: "plain", url: "https://plain.test" },
      {
        name: "tokened",
        url: "https://tokened.test",
        auth: { token: "secret" },
      },
    ]);
    const registries = parseToolRegistries(raw);
    const plain = registries.get("plain");
    const tokened = registries.get("tokened");
    expect(plain).toEqual({ url: "https://plain.test" });
    expect(plain !== undefined && Object.hasOwn(plain, "auth")).toBe(false);
    expect(tokened).toEqual({
      url: "https://tokened.test",
      auth: { token: "secret" },
    });
  });

  test("names no rejected value, which can hold credentials", () => {
    for (const raw of [
      JSON.stringify([{ name: "npmjs", url: "http://alice:s3cret@[" }]),
      JSON.stringify([
        {
          name: "npmjs",
          url: "https://registry.example",
          auth: { basic: { user: "alice", pass: ["s3cret"] } },
        },
      ]),
      '[{"name":"npmjs","url":"https://alice:s3cret@registry.example",}]',
    ]) {
      expect(() => parseToolRegistries(raw)).toThrow(
        /^SIDECAR_TOOL_REGISTRIES (failed validation|is not valid JSON)/,
      );
      expect(() => parseToolRegistries(raw)).not.toThrow(/s3cret/);
    }
  });

  test("rejects a registry URL that is not http or https", () => {
    for (const url of ["registry.npmjs.org", "file:///srv/npm"]) {
      const raw = JSON.stringify([{ name: "npmjs", url }]);
      expect(() => parseToolRegistries(raw)).toThrow(
        /SIDECAR_TOOL_REGISTRIES failed validation: .*url must be an http or https URL/,
      );
    }
  });

  test("moves credentials written into the url into basic auth", () => {
    const raw = JSON.stringify([
      { name: "private", url: "https://alice:s%3Acret@registry.example/npm/" },
    ]);
    expect(parseToolRegistries(raw).get("private")).toEqual({
      url: "https://registry.example/npm/",
      auth: { basic: { user: "alice", pass: "s:cret" } },
    });
  });

  test("rejects credentials in both the url and auth", () => {
    const raw = JSON.stringify([
      {
        name: "private",
        url: "https://alice:secret@registry.example",
        auth: { token: "tok" },
      },
    ]);
    expect(() => parseToolRegistries(raw)).toThrow(
      /sets credentials in both its url and its auth/,
    );
  });

  test("rejects a basic-auth user that holds a colon without quoting it", () => {
    const raw = JSON.stringify([
      {
        name: "private",
        url: "https://private.test",
        auth: { basic: { user: "al:ice", pass: "s3cret" } },
      },
    ]);
    let message = "";
    try {
      parseToolRegistries(raw);
    } catch (err) {
      message = err instanceof Error ? err.message : String(err);
    }
    expect(message).toMatch(/auth\.basic\.user must be a user with no colon/);
    expect(message).not.toContain("al:ice");
    expect(message).not.toContain("s3cret");
  });

  test("rejects a url user that decodes to one holding a colon", () => {
    const raw = JSON.stringify([
      { name: "private", url: "https://al%3Aice:s3cret@registry.example" },
    ]);
    expect(() => parseToolRegistries(raw)).toThrow(
      /registry "private": .*user in its url that holds a colon/,
    );
    expect(() => parseToolRegistries(raw)).not.toThrow(/s3cret|al%3Aice/);
  });

  test("rejects url credentials with invalid percent-encoding without leaking them", () => {
    for (const url of [
      "https://al%ZZice:s3cret@registry.example",
      "https://alice:s3cr%E0%A4%A@registry.example",
    ]) {
      const raw = JSON.stringify([{ name: "private", url }]);
      let message = "";
      try {
        parseToolRegistries(raw);
      } catch (err) {
        message = err instanceof Error ? err.message : String(err);
      }
      expect(message).toMatch(
        /registry "private": .*credentials in its url that are not percent-encoded/,
      );
      expect(message).not.toContain("s3cr");
      expect(message).not.toContain("al%ZZice");
    }
  });

  test("names a registry whose url path carries a token without the token", () => {
    for (const entry of [
      {
        name: "fury",
        url: "https://bob:pw@npm.fury.io/s3cret-token/acct/",
        auth: { token: "tok" },
      },
      {
        name: "fury",
        url: "https://bob:%E0%A4%A@npm.fury.io/s3cret-token/acct/",
      },
      { name: "fury", url: "https://b%3Aob:pw@npm.fury.io/s3cret-token/acct/" },
    ]) {
      const raw = JSON.stringify([entry]);
      expect(() => parseToolRegistries(raw)).toThrow(
        /registry "fury": registry https:\/\/npm\.fury\.io\/… /,
      );
      expect(() => parseToolRegistries(raw)).not.toThrow(/s3cret/);
    }
  });

  test("rejects an empty token", () => {
    const raw = JSON.stringify([
      { name: "private", url: "https://private.test", auth: { token: "" } },
    ]);
    expect(() => parseToolRegistries(raw)).toThrow(
      /SIDECAR_TOOL_REGISTRIES failed validation: .*token/,
    );
  });

  test("rejects a token that is not a valid bearer token without quoting it", () => {
    const raw = JSON.stringify([
      {
        name: "private",
        url: "https://private.test",
        auth: { token: "npm_secret\nX-Injected: 1" },
      },
    ]);
    let message = "";
    try {
      parseToolRegistries(raw);
    } catch (err) {
      message = err instanceof Error ? err.message : String(err);
    }
    expect(message).toMatch(/auth\.token must be a bearer token/);
    expect(message).not.toContain("npm_secret");
  });

  test("accepts a token with the characters of a JWT", () => {
    const token = "eyJhbGciOiJIUzI1NiJ9.eyJzdWIiOiJ4In0.c2lnbmF0dXJl-_==";
    const raw = JSON.stringify([
      { name: "private", url: "https://private.test", auth: { token } },
    ]);
    expect(parseToolRegistries(raw).get("private")?.auth).toEqual({ token });
  });

  test("rejects an auth that names no credential", () => {
    const raw = JSON.stringify([
      { name: "private", url: "https://private.test", auth: {} },
    ]);
    expect(() => parseToolRegistries(raw)).toThrow(
      /SIDECAR_TOOL_REGISTRIES failed validation: .*auth must be an object with a token or basic credentials/,
    );
  });
});

describe("hostPlatform", () => {
  const platforms = [
    "aix",
    "android",
    "darwin",
    "freebsd",
    "haiku",
    "linux",
    "openbsd",
    "sunos",
    "win32",
    "cygwin",
    "netbsd",
  ];
  const archs = [
    "arm",
    "arm64",
    "ia32",
    "loong64",
    "mips",
    "mipsel",
    "ppc64",
    "riscv64",
    "s390x",
    "x64",
  ];

  test("a known pair is returned as os and cpu", () => {
    for (const os of platforms) {
      expect(hostPlatform(os, "x64")).toEqual({ os, cpu: "x64" });
    }
    for (const cpu of archs) {
      expect(hostPlatform("linux", cpu)).toEqual({ os: "linux", cpu });
    }
  });

  test("an unknown os or cpu throws", () => {
    expect(() => hostPlatform("plan9", "x64")).toThrow(
      'sidecar boot: process.platform "plan9" is not a recognized npm `os` token; tool-package platform filtering would be unreliable',
    );
    expect(() => hostPlatform("linux", "sparc")).toThrow(
      'sidecar boot: process.arch "sparc" is not a recognized npm `cpu` token; tool-package platform filtering would be unreliable',
    );
  });
});
