import { describe, expect, test } from "bun:test";

import {
  adapterManifestDigest,
  parseAdapterManifestEnv,
  type AdapterManifest,
} from "./adapter-manifest";

describe("parseAdapterManifestEnv", () => {
  test("treats an absent or blank value as no declaration", () => {
    expect(parseAdapterManifestEnv(undefined)).toBeUndefined();
    expect(parseAdapterManifestEnv("")).toBeUndefined();
    expect(parseAdapterManifestEnv("   ")).toBeUndefined();
  });

  test("returns an empty manifest for an empty array", () => {
    expect(parseAdapterManifestEnv("[]")).toEqual([]);
  });

  test("returns the entries of a valid manifest", () => {
    const entries = [
      { provider: "openai-responses", specifier: "./adapter", export: "make" },
    ];
    expect(parseAdapterManifestEnv(JSON.stringify(entries))).toEqual(entries);
  });

  test("rejects malformed JSON", () => {
    expect(() => parseAdapterManifestEnv("{not json")).toThrow(
      /SIDECAR_ADAPTER_MANIFEST is not valid JSON/,
    );
  });

  test("rejects a value of the wrong shape", () => {
    for (const raw of [
      '{"provider":"x"}',
      '[{"provider":1}]',
      '[{"provider":"a:b","specifier":"x","export":"y"}]',
    ]) {
      expect(() => parseAdapterManifestEnv(raw)).toThrow(
        /SIDECAR_ADAPTER_MANIFEST failed validation/,
      );
    }
  });
});

const first = {
  provider: "acme",
  specifier: "@acme/adapter",
  export: "createAcme",
};
const second = {
  provider: "zenith",
  specifier: "./zenith.js",
  export: "default",
};

describe("adapterManifestDigest", () => {
  test("is a sha256 hex digest", async () => {
    expect(await adapterManifestDigest([first])).toMatch(/^[0-9a-f]{64}$/);
  });

  test("does not depend on the key order of an entry", async () => {
    const reordered: AdapterManifest = [
      {
        export: first.export,
        specifier: first.specifier,
        provider: first.provider,
      },
    ];
    expect(await adapterManifestDigest(reordered)).toBe(
      await adapterManifestDigest([first]),
    );
  });

  test("changes with the order of the entries", async () => {
    expect(await adapterManifestDigest([first, second])).not.toBe(
      await adapterManifestDigest([second, first]),
    );
  });

  test("changes with an entry's value", async () => {
    expect(
      await adapterManifestDigest([{ ...first, export: "createOther" }]),
    ).not.toBe(await adapterManifestDigest([first]));
  });

  test("treats an absent manifest as an empty one", async () => {
    expect(await adapterManifestDigest(undefined)).toBe(
      await adapterManifestDigest([]),
    );
    expect(await adapterManifestDigest([])).not.toBe(
      await adapterManifestDigest([first]),
    );
  });
});
