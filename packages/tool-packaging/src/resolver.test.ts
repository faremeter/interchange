import { afterEach, describe, expect, spyOn, test } from "bun:test";
import ssri from "ssri";
import * as tar from "tar";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";

import {
  type Packument,
  type PackumentFetcher,
  type RegistryConfig,
  AssetRegistrySource,
  HttpRegistrySource,
  ManifestInvalidError,
  createClosureResolver,
  parsePin,
} from "./index";
import { RegistryTransportError } from "./registry-http";

const stubs: { mockRestore(): void }[] = [];

afterEach(() => {
  for (const stub of stubs.splice(0)) stub.mockRestore();
});

function packument(
  name: string,
  versions: Record<
    string,
    {
      dependencies?: Record<string, string>;
      optionalDependencies?: Record<string, string>;
      peerDependencies?: Record<string, string>;
      peerDependenciesMeta?: Record<string, { optional?: boolean }>;
      os?: string[];
      cpu?: string[];
      integrity?: string;
    }
  >,
): Packument {
  return {
    name,
    versions: Object.fromEntries(
      Object.entries(versions).map(([v, body]) => [
        v,
        {
          name,
          version: v,
          dist: {
            tarball: `https://example.test/${name}/-/${name}-${v}.tgz`,
            integrity: body.integrity ?? `sha512-${name}-${v}`,
          },
          ...(body.dependencies !== undefined
            ? { dependencies: body.dependencies }
            : {}),
          ...(body.optionalDependencies !== undefined
            ? { optionalDependencies: body.optionalDependencies }
            : {}),
          ...(body.peerDependencies !== undefined
            ? { peerDependencies: body.peerDependencies }
            : {}),
          ...(body.peerDependenciesMeta !== undefined
            ? { peerDependenciesMeta: body.peerDependenciesMeta }
            : {}),
          ...(body.os !== undefined ? { os: body.os } : {}),
          ...(body.cpu !== undefined ? { cpu: body.cpu } : {}),
        },
      ]),
    ),
  };
}

function httpSource(
  named: { name: string } & RegistryConfig,
  packuments: Record<string, Packument>,
): HttpRegistrySource {
  const fetchPackument: PackumentFetcher = async (pkgName) => {
    const p = packuments[pkgName];
    if (p === undefined) {
      throw new Error(`mock fetcher: no packument for ${pkgName}`);
    }
    return p;
  };
  const { name, ...config } = named;
  return new HttpRegistrySource({ name, config, fetchPackument });
}

describe("HttpRegistrySource default packument fetch", () => {
  async function withRegistry(
    respond: (req: Request) => Response,
    run: (url: string, seen: (string | null)[]) => Promise<void>,
  ): Promise<void> {
    const seen: (string | null)[] = [];
    const server = Bun.serve({
      // A loopback bind: a wildcard one lets another process take the port for
      // 127.0.0.1 and answer this test's requests.
      hostname: "127.0.0.1",
      port: 0,
      fetch(req) {
        seen.push(req.headers.get("authorization"));
        return respond(req);
      },
    });
    try {
      await run(`http://127.0.0.1:${String(server.port)}`, seen);
    } finally {
      await server.stop(true);
    }
  }

  test("fetches a scoped packument with the registry's credentials", async () => {
    const packument = { name: "@scope/pkg", versions: {} };
    await withRegistry(
      (req) =>
        new URL(req.url).pathname === "/@scope%2fpkg"
          ? Response.json(packument)
          : new Response("missing", { status: 404 }),
      async (url, seen) => {
        const source = new HttpRegistrySource({
          name: "r",
          config: { url, auth: { token: "tok_123" } },
        });

        expect(await source.fetchPackument("@scope/pkg")).toEqual(packument);
        expect(seen).toEqual(["Bearer tok_123"]);
      },
    );
  });

  test("rejects a non-2xx packument response with its status", async () => {
    await withRegistry(
      () => new Response("missing", { status: 404 }),
      async (url) => {
        const source = new HttpRegistrySource({ name: "r", config: { url } });

        await expect(source.fetchPackument("pkg")).rejects.toThrow(
          `registry "r" (${url}/pkg) answered HTTP 404 for the packument of pkg`,
        );
      },
    );
  });

  test("rejects a refused packument with its status when the body has already failed", async () => {
    // A real server cannot hand back a body that failed after its headers.
    const stub = spyOn(globalThis, "fetch").mockResolvedValue(
      new Response(
        new ReadableStream({
          start(controller) {
            controller.error(new Error("connection reset"));
          },
        }),
        { status: 404 },
      ),
    );
    try {
      const source = new HttpRegistrySource({
        name: "r",
        config: { url: "https://registry.example" },
      });

      await expect(source.fetchPackument("pkg")).rejects.toThrow(
        /answered HTTP 404 for the packument of pkg/,
      );
    } finally {
      stub.mockRestore();
    }
  });

  test("reports a packument body the connection cut short as a transport failure", async () => {
    // A raw socket that promises more body than it sends, then hangs up.
    const server = Bun.listen({
      hostname: "127.0.0.1",
      port: 0,
      socket: {
        data(socket) {
          socket.write(
            'HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: 100\r\n\r\n{"name":"pkg"',
          );
          socket.end();
        },
      },
    });
    try {
      const source = new HttpRegistrySource({
        name: "r",
        config: { url: `http://127.0.0.1:${String(server.port)}` },
      });

      await expect(source.fetchPackument("pkg")).rejects.toBeInstanceOf(
        RegistryTransportError,
      );
    } finally {
      server.stop(true);
    }
  });

  test("aborts a stalled packument fetch on its timeout as a transport failure", async () => {
    const seenMs: number[] = [];
    const realTimeout = AbortSignal.timeout.bind(AbortSignal);
    const stub = spyOn(AbortSignal, "timeout").mockImplementation((ms) => {
      seenMs.push(ms);
      return realTimeout(25);
    });
    const server = Bun.listen({
      hostname: "127.0.0.1",
      port: 0,
      socket: {
        data() {
          // Hold the socket open without answering until the request times out.
        },
      },
    });
    try {
      const source = new HttpRegistrySource({
        name: "r",
        config: { url: `http://127.0.0.1:${String(server.port)}` },
      });

      const failure = await source
        .fetchPackument("pkg")
        .catch((cause: unknown) => cause);
      expect(failure).toBeInstanceOf(RegistryTransportError);
      expect(String(failure)).toContain(
        'fetching the packument of pkg from registry "r"',
      );
      expect(seenMs).toEqual([5 * 60 * 1000]);
    } finally {
      stub.mockRestore();
      server.stop(true);
    }
  });

  test("rejects a packument body that is not JSON as the registry's answer", async () => {
    await withRegistry(
      () => new Response("not json {"),
      async (url) => {
        const source = new HttpRegistrySource({ name: "r", config: { url } });

        // A structural failure: not a RegistryTransportError. The parser's
        // message can quote the body, so it is neither shown nor chained.
        const failure: unknown = await source
          .fetchPackument("pkg")
          .catch((cause: unknown) => cause);
        if (!(failure instanceof Error)) throw new Error("expected an Error");
        expect(failure.name).toBe("Error");
        expect(failure.message).toBe(
          `registry "r" (${url}/pkg) returned a packument for pkg that is not JSON`,
        );
        expect(failure.cause).toBeUndefined();
      },
    );
  });

  test("names the registry and the package when a redirected request fails off the registry", async () => {
    await withRegistry(
      () =>
        new Response(null, { status: 302, headers: { location: "file:///x" } }),
      async (mirror) => {
        await withRegistry(
          () =>
            new Response(null, {
              status: 302,
              headers: { location: `${mirror}/mirrored/pkg` },
            }),
          async (url) => {
            const source = new HttpRegistrySource({
              name: "r",
              config: { url },
            });

            const failure: unknown = await source
              .fetchPackument("pkg")
              .catch((cause: unknown) => cause);

            // The request's own error names only the mirror by then.
            expect(failure).toBeInstanceOf(RegistryTransportError);
            expect(String(failure)).toContain(
              `fetching the packument of pkg from registry "r": registry request to ${mirror}/… redirected to a URL that is not an http or https URL`,
            );
          },
        );
      },
    );
  });

  test("names the registry and the package when its auth cannot be sent", async () => {
    const source = new HttpRegistrySource({
      name: 'team "qa"',
      config: {
        url: "https://registry.example",
        auth: { token: "not a token" },
      },
    });

    const failure: unknown = await source
      .fetchPackument("pkg")
      .catch((cause: unknown) => cause);

    // Refused before any request, so not a transport failure.
    if (!(failure instanceof Error)) throw new Error("expected an Error");
    expect(failure).not.toBeInstanceOf(RegistryTransportError);
    expect(failure.message).toBe(
      'fetching the packument of pkg from registry "team \\"qa\\"": registry https://registry.example has a token that is not a valid bearer token',
    );
  });

  test("names the URL that answered, after a redirect off the registry", async () => {
    await withRegistry(
      () => new Response("gone", { status: 404 }),
      async (mirror) => {
        await withRegistry(
          () =>
            new Response(null, {
              status: 302,
              headers: { location: `${mirror}/mirrored/pkg` },
            }),
          async (url) => {
            const source = new HttpRegistrySource({
              name: "r",
              config: { url },
            });

            await expect(source.fetchPackument("pkg")).rejects.toThrow(
              `registry "r" (${mirror}/…) answered HTTP 404`,
            );
          },
        );
      },
    );
  });

  test("tells two registries apart by name when both redirect to one mirror", async () => {
    await withRegistry(
      () => new Response("denied", { status: 403 }),
      async (mirror) => {
        const toMirror = () =>
          new Response(null, {
            status: 302,
            headers: { location: `${mirror}/pkg` },
          });
        await withRegistry(toMirror, async (first) => {
          await withRegistry(toMirror, async (second) => {
            const failures = await Promise.all(
              [
                new HttpRegistrySource({
                  name: "team-a",
                  config: { url: first },
                }),
                new HttpRegistrySource({
                  name: "team-b",
                  config: { url: second },
                }),
              ].map((source) =>
                source.fetchPackument("pkg").catch((cause: unknown) => cause),
              ),
            );

            expect(failures.map(String)).toEqual([
              `PackumentStatusError: registry "team-a" (${mirror}/…) answered HTTP 403 for the packument of pkg`,
              `PackumentStatusError: registry "team-b" (${mirror}/…) answered HTTP 403 for the packument of pkg`,
            ]);
          });
        });
      },
    );
  });

  test("names a registry whose url path carries a token without the token", async () => {
    await withRegistry(
      () => new Response("missing", { status: 404 }),
      async (url) => {
        const source = new HttpRegistrySource({
          name: "r",
          config: { url: `${url}/s3cret-token/acct/` },
        });

        const error = await source
          .fetchPackument("pkg")
          .catch((err: unknown) => err);

        expect(String(error)).toContain(
          `registry "r" (${url}/…/pkg) answered HTTP 404`,
        );
        expect(String(error)).not.toContain("s3cret");
      },
    );
  });

  test("rejects a packument whose versions are an array", async () => {
    await withRegistry(
      () => Response.json({ name: "pkg", versions: [] }),
      async (url) => {
        const source = new HttpRegistrySource({ name: "r", config: { url } });

        await expect(source.fetchPackument("pkg")).rejects.toThrow(
          /no versions object/,
        );
      },
    );
  });

  test("rejects a packument with no versions object", async () => {
    await withRegistry(
      () => Response.json({ name: "pkg" }),
      async (url) => {
        const source = new HttpRegistrySource({ name: "r", config: { url } });

        await expect(source.fetchPackument("pkg")).rejects.toThrow(
          /no versions object/,
        );
      },
    );
  });

  test("names a packument body that stopped, with credentials, by its codes alone", async () => {
    const spy = spyOn(globalThis, "fetch").mockImplementation(
      Object.assign(
        () =>
          Promise.resolve(
            new Response(
              new ReadableStream({
                start(controller) {
                  controller.error(new Error("stream broke near s3cret"));
                },
              }),
            ),
          ),
        { preconnect: fetch.preconnect },
      ),
    );
    try {
      const source = new HttpRegistrySource({
        name: "r",
        config: { url: "https://registry.example", auth: { token: "s3cret" } },
      });

      const error = await source
        .fetchPackument("pkg")
        .catch((err: unknown) => err);

      expect(String(error)).toContain("stopped sending the packument of pkg");
      expect(String(error)).not.toContain("s3cret");
    } finally {
      spy.mockRestore();
    }
  });

  test("rejects a packument with no name", async () => {
    await withRegistry(
      () => Response.json({ versions: {} }),
      async (url) => {
        const source = new HttpRegistrySource({ name: "r", config: { url } });

        await expect(source.fetchPackument("pkg")).rejects.toThrow(/no name/);
      },
    );
  });
});

describe("resolveClosure", () => {
  test("resolves a single pin with no transitive deps", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      { "tools-leaf": packument("tools-leaf", { "1.0.0": {} }) },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "tools-leaf", version: "1.0.0" },
    ]);
    expect(manifest.entries).toHaveLength(1);
    expect(manifest.entries[0]).toMatchObject({
      name: "tools-leaf",
      version: "1.0.0",
      source: {
        kind: "registry",
        registry: "npmjs",
        integrity: "sha512-tools-leaf-1.0.0",
      },
      tarballUrl: "https://example.test/tools-leaf/-/tools-leaf-1.0.0.tgz",
    });
    expect(manifest.topLevel).toEqual([
      { name: "tools-leaf", version: "1.0.0" },
    ]);
  });

  test("walks transitive dependencies", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        "tools-with-deps": packument("tools-with-deps", {
          "1.0.0": { dependencies: { "left-pad": "^1.3.0" } },
        }),
        "left-pad": packument("left-pad", { "1.3.0": {} }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "tools-with-deps", version: "1.0.0" },
    ]);
    const names = manifest.entries.map((e) => e.name).sort();
    expect(names).toEqual(["left-pad", "tools-with-deps"]);
  });

  test("dedups multiple paths to the same package@version", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        a: packument("a", { "1.0.0": { dependencies: { shared: "1.0.0" } } }),
        b: packument("b", { "1.0.0": { dependencies: { shared: "1.0.0" } } }),
        shared: packument("shared", { "1.0.0": {} }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "a", version: "1.0.0" },
      { name: "b", version: "1.0.0" },
    ]);
    const sharedEntries = manifest.entries.filter((e) => e.name === "shared");
    expect(sharedEntries).toHaveLength(1);
  });

  test("includes optionalDependencies with os/cpu metadata", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        watcher: packument("watcher", {
          "1.0.0": {
            optionalDependencies: {
              "watcher-darwin": "1.0.0",
              "watcher-linux": "1.0.0",
            },
          },
        }),
        "watcher-darwin": packument("watcher-darwin", {
          "1.0.0": { os: ["darwin"] },
        }),
        "watcher-linux": packument("watcher-linux", {
          "1.0.0": { os: ["linux"] },
        }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "watcher", version: "1.0.0" },
    ]);
    const darwin = manifest.entries.find((e) => e.name === "watcher-darwin");
    const linux = manifest.entries.find((e) => e.name === "watcher-linux");
    expect(darwin?.os).toEqual(["darwin"]);
    expect(linux?.os).toEqual(["linux"]);
  });

  test("throws if a packument entry lacks dist.integrity", async () => {
    const src = new HttpRegistrySource({
      name: "npmjs",
      config: { url: "https://r.test" },
      fetchPackument: async () => ({
        name: "broken",
        versions: {
          "1.0.0": {
            name: "broken",
            version: "1.0.0",
            dist: { tarball: "https://example.test/broken-1.0.0.tgz" },
          },
        },
      }),
    });
    const resolver = createClosureResolver({
      source: src,
    });
    await expect(
      resolver.resolveClosure([{ name: "broken", version: "1.0.0" }]),
    ).rejects.toThrow(/no dist.integrity/);
  });
});

describe("resolveClosure peer-dependency validation", () => {
  test("satisfied peers are accepted", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        "react-tools": packument("react-tools", {
          "1.0.0": {
            dependencies: { react: "^17.0.0" },
            peerDependencies: { react: "^17.0.0" },
          },
        }),
        react: packument("react", { "17.0.2": {} }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "react-tools", version: "1.0.0" },
    ]);
    const reactEntry = manifest.entries.find((e) => e.name === "react");
    expect(reactEntry?.version).toBe("17.0.2");
  });

  test("unsatisfied peers throw ManifestInvalidError", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        "react-tools": packument("react-tools", {
          "1.0.0": { peerDependencies: { react: "^17.0.0" } },
        }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    await expect(
      resolver.resolveClosure([{ name: "react-tools", version: "1.0.0" }]),
    ).rejects.toBeInstanceOf(ManifestInvalidError);
  });

  test("an unsatisfied peer flagged optional is accepted", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        "react-tools": packument("react-tools", {
          "1.0.0": {
            peerDependencies: { react: "^17.0.0" },
            peerDependenciesMeta: { react: { optional: true } },
          },
        }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "react-tools", version: "1.0.0" },
    ]);
    expect(
      manifest.entries.find((e) => e.name === "react-tools")?.version,
    ).toBe("1.0.0");
  });

  test("an optional peer does not excuse a sibling mandatory peer", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        "react-tools": packument("react-tools", {
          "1.0.0": {
            peerDependencies: { react: "^17.0.0", vue: "^3.0.0" },
            peerDependenciesMeta: { react: { optional: true } },
          },
        }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    await expect(
      resolver.resolveClosure([{ name: "react-tools", version: "1.0.0" }]),
    ).rejects.toBeInstanceOf(ManifestInvalidError);
  });

  test("ManifestInvalidError carries violation details", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        "react-tools": packument("react-tools", {
          "1.0.0": { peerDependencies: { react: "^17.0.0" } },
        }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    let caught: unknown;
    try {
      await resolver.resolveClosure([
        { name: "react-tools", version: "1.0.0" },
      ]);
    } catch (err) {
      caught = err;
    }
    if (!(caught instanceof ManifestInvalidError)) {
      throw new Error("expected ManifestInvalidError, got something else");
    }
    expect(caught.violations).toHaveLength(1);
    expect(caught.violations[0]).toMatchObject({
      dependent: { name: "react-tools", version: "1.0.0" },
      peer: { name: "react", range: "^17.0.0" },
      satisfiedBy: null,
    });
  });
});

describe("resolveClosure top-level versions", () => {
  test("topLevel carries the resolved concrete version, not the pin's range", async () => {
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name !== "@intx/widget") throw new Error(`no packument: ${name}`);
        return {
          name: "@intx/widget",
          versions: {
            "1.2.3": {
              name: "@intx/widget",
              version: "1.2.3",
              dist: {
                tarball: "https://r.test/widget-1.2.3.tgz",
                integrity: "sha512-AAAA",
              },
            },
          },
        };
      },
    });
    const resolver = createClosureResolver({
      source: src,
    });

    const manifest = await resolver.resolveClosure([
      { name: "@intx/widget", version: "^1.0.0" },
    ]);

    expect(manifest.topLevel).toEqual([
      { name: "@intx/widget", version: "1.2.3" },
    ]);
    expect(manifest.entries[0]?.version).toBe("1.2.3");
    const topLevelKeys = new Set(
      manifest.topLevel.map((p) => `${p.name}@${p.version}`),
    );
    const entryKeys = manifest.entries.map((e) => `${e.name}@${e.version}`);
    for (const key of entryKeys) {
      expect(topLevelKeys.has(key)).toBe(true);
    }
  });

  test("top-level pin's resolved version wins over a transitive that shares its name", async () => {
    // The BFS walk records each top-level pin's resolved version on
    // first arrival. The invariant the resolver depends on is that a
    // top-level pin's resolution lands in `topLevelResolved` BEFORE
    // any transitive dep walker reaches the same name — otherwise a
    // transitive that satisfies a wider range would silently overwrite
    // the top-level pin's chosen version, and the manifest's
    // `topLevel` list would reference a version the operator did not
    // pin. The property is enforced by seeding the queue with all pins
    // before any fan-out and by FIFO queue semantics; a future
    // refactor that swaps the queue for a priority list or interleaves
    // seed-vs-transitive would silently invert first-arrival, and
    // wrong-version manifest entries would pass type checking and the
    // apply pipeline. Lock the property with a test so the regression
    // surfaces as a failing assertion, not a 3am page.
    //
    // Fixture: pin `shared@^1.0.0` (resolves to 1.2.0) and pin
    // `other@^1.0.0` whose transitive dep `shared@^1.5.0` would
    // resolve to 1.6.0 if it arrived first. The manifest's
    // `topLevel` must carry shared@1.2.0 (the top-level pin's
    // resolution), regardless of which BFS walker reaches `shared`
    // first internally.
    const fetchPackument: PackumentFetcher = async (name) => {
      if (name === "shared") {
        return {
          name: "shared",
          versions: {
            "1.2.0": {
              name: "shared",
              version: "1.2.0",
              dist: {
                tarball: "https://r.test/shared-1.2.0.tgz",
                integrity: "sha512-AAAA",
              },
            },
            "1.6.0": {
              name: "shared",
              version: "1.6.0",
              dist: {
                tarball: "https://r.test/shared-1.6.0.tgz",
                integrity: "sha512-BBBB",
              },
            },
          },
        };
      }
      if (name === "other") {
        return {
          name: "other",
          versions: {
            "1.0.0": {
              name: "other",
              version: "1.0.0",
              dist: {
                tarball: "https://r.test/other-1.0.0.tgz",
                integrity: "sha512-CCCC",
              },
              dependencies: { shared: "^1.5.0" },
            },
          },
        };
      }
      throw new Error(`no packument: ${name}`);
    };
    const resolver = createClosureResolver({
      source: new HttpRegistrySource({
        name: "r",
        config: { url: "https://r.test" },
        fetchPackument,
      }),
    });

    // Pin `shared` to the narrow `~1.2.0` range (>=1.2.0, <1.3.0) so
    // the top-level resolution is forced to 1.2.0. `other`'s
    // transitive depends on `shared@^1.0.0`, which alone would let
    // version selection choose 1.6.0 — but the first-arrival
    // invariant must use the top-level's 1.2.0 (still satisfies
    // ^1.0.0) instead of overwriting the top-level slot with 1.6.0.
    const manifest = await resolver.resolveClosure([
      { name: "shared", version: "~1.2.0" },
      { name: "other", version: "^1.0.0" },
    ]);

    // The top-level pin's resolved version is 1.2.0; the transitive's
    // wider range (^1.0.0) is satisfied by 1.2.0 so no second
    // `shared` entry is minted, and the top-level slot is unchanged.
    expect(manifest.topLevel).toContainEqual({
      name: "shared",
      version: "1.2.0",
    });
    expect(manifest.topLevel).not.toContainEqual({
      name: "shared",
      version: "1.6.0",
    });
  });
});

describe("resolveClosure duplicate-pin gate", () => {
  test("rejects two pins with the same name but different ranges", async () => {
    const src = httpSource(
      { name: "npmjs", url: "https://r.test" },
      {
        foo: packument("foo", {
          "1.5.0": {},
          "2.0.0": {},
        }),
      },
    );
    const resolver = createClosureResolver({
      source: src,
    });
    await expect(
      resolver.resolveClosure([
        { name: "foo", version: "^1" },
        { name: "foo", version: "^2" },
      ]),
    ).rejects.toThrow(ManifestInvalidError);
  });
});

describe("resolveClosure optionalDependencies", () => {
  test("optionalDependencies missing from the registry are skipped, not failed", async () => {
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name === "root-pkg") {
          return {
            name: "root-pkg",
            versions: {
              "1.0.0": {
                name: "root-pkg",
                version: "1.0.0",
                dist: {
                  tarball: "https://r.test/root.tgz",
                  integrity: "sha512-AAAA",
                },
                optionalDependencies: { "missing-from-registry": "^1.0.0" },
              },
            },
          };
        }
        throw new Error(`no packument: ${name}`);
      },
    });
    const resolver = createClosureResolver({
      source: src,
    });

    const manifest = await resolver.resolveClosure([
      { name: "root-pkg", version: "1.0.0" },
    ]);
    expect(manifest.entries).toHaveLength(1);
    expect(manifest.entries[0]?.name).toBe("root-pkg");
  });

  // A registry whose `broken` package serves a version with no dist, read
  // through the default packument fetch.
  function sourceWithBrokenVersion(
    dependencyField: string,
    broken: unknown = {
      name: "broken",
      versions: { "1.0.0": { name: "broken", version: "1.0.0" } },
    },
  ): HttpRegistrySource {
    const served: Record<string, unknown> = {
      "/root-pkg": {
        name: "root-pkg",
        versions: {
          "1.0.0": {
            name: "root-pkg",
            version: "1.0.0",
            dist: {
              tarball: "https://r.test/root.tgz",
              integrity: "sha512-AAAA",
            },
            [dependencyField]: { broken: "^1.0.0" },
          },
        },
      },
      "/broken": broken,
    };
    const answer = (input: string | URL | Request): Promise<Response> => {
      const url = new URL(input instanceof Request ? input.url : input);
      const body = served[url.pathname];
      return Promise.resolve(
        body === undefined
          ? new Response("missing", { status: 404 })
          : Response.json(body),
      );
    };
    stubs.push(
      spyOn(globalThis, "fetch").mockImplementation(
        Object.assign(answer, { preconnect: fetch.preconnect }),
      ),
    );
    return new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
    });
  }

  test("resolves a version served without a tarball URL, leaving the canonical one", async () => {
    const source = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": {
            name,
            version: "1.0.0",
            dist: { integrity: "sha512-AAAA" },
          },
        },
      }),
    });

    const manifest = await createClosureResolver({ source }).resolveClosure([
      { name: "bare", version: "1.0.0" },
    ]);

    expect(manifest.entries.map((entry) => entry.name)).toEqual(["bare"]);
    expect(manifest.entries[0]?.tarballUrl).toBeUndefined();
  });

  test("reads an empty dependencies array and a null peer meta entry as npm does", async () => {
    const source = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": {
            name,
            version: "1.0.0",
            dist: { integrity: "sha512-AAAA" },
            dependencies: [],
            peerDependenciesMeta: { react: null },
          },
        },
      }),
    });

    const manifest = await createClosureResolver({ source }).resolveClosure([
      { name: "legacy", version: "1.0.0" },
    ]);

    expect(manifest.entries.map((entry) => entry.name)).toEqual(["legacy"]);
  });

  function withPeerMeta(peerDependenciesMeta: unknown): HttpRegistrySource {
    return new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": {
            name,
            version: "1.0.0",
            dist: { integrity: "sha512-AAAA" },
            peerDependencies: { react: "^17.0.0" },
            peerDependenciesMeta,
          },
        },
      }),
    });
  }

  test.each([
    ["an array", []],
    ["a string", "react"],
    ["a null entry", { react: null }],
    ["an entry that is not an object", { react: "optional" }],
    ["a falsy optional", { react: { optional: 0 } }],
  ])(
    "reads a peer meta that is %s as marking nothing, as npm does",
    async (_label, peerDependenciesMeta) => {
      // The unmet peer is required, so the walk fails on the peer rather
      // than on a malformed version.
      await expect(
        createClosureResolver({
          source: withPeerMeta(peerDependenciesMeta),
        }).resolveClosure([{ name: "legacy", version: "1.0.0" }]),
      ).rejects.toBeInstanceOf(ManifestInvalidError);
    },
  );

  test("reads a truthy optional in a peer meta entry as optional, as npm does", async () => {
    const manifest = await createClosureResolver({
      source: withPeerMeta({ react: { optional: "true" } }),
    }).resolveClosure([{ name: "legacy", version: "1.0.0" }]);

    expect(manifest.entries.map((entry) => entry.name)).toEqual(["legacy"]);
  });

  test("refuses a dependency name that is not a package name, before any request", async () => {
    const requested: string[] = [];
    const source = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        requested.push(name);
        return {
          name,
          versions: {
            "1.0.0": {
              name,
              version: "1.0.0",
              dist: { integrity: "sha512-AAAA" },
              dependencies: { "/10.0.0.5:8443/admin": "*" },
            },
          },
        };
      },
    });

    await expect(
      createClosureResolver({ source }).resolveClosure([
        { name: "legacy", version: "1.0.0" },
      ]),
    ).rejects.toThrow(
      'dependency name "/10.0.0.5:8443/admin" is not a legal npm package name',
    );
    expect(requested).toEqual(["legacy"]);
  });

  test("reads a null dist.tarball as absent", async () => {
    const source = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": {
            name,
            version: "1.0.0",
            dist: { tarball: null, integrity: "sha512-AAAA" },
          },
        },
      }),
    });

    const manifest = await createClosureResolver({ source }).resolveClosure([
      { name: "legacy", version: "1.0.0" },
    ]);

    expect(manifest.entries[0]?.tarballUrl).toBeUndefined();
  });

  test.each([
    [
      "names another package",
      { name: "other", version: "1.0.0" },
      /names itself "other"/,
    ],
    [
      "carries no semver version",
      { name: "legacy", version: "one" },
      /version "one" is not semver/,
    ],
  ])("refuses a picked version that %s", async (_case, fields, message) => {
    const source = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": { ...fields, dist: { integrity: "sha512-AAAA" } },
        },
      }),
    });

    await expect(
      createClosureResolver({ source }).resolveClosure([
        { name: "legacy", version: "1.0.0" },
      ]),
    ).rejects.toThrow(message);
  });

  test("reads a null dependencies field as no dependencies", async () => {
    const source = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": {
            name,
            version: "1.0.0",
            dist: { integrity: "sha512-AAAA" },
            dependencies: null,
          },
        },
      }),
    });

    const manifest = await createClosureResolver({ source }).resolveClosure([
      { name: "legacy", version: "1.0.0" },
    ]);

    expect(manifest.entries.map((entry) => entry.name)).toEqual(["legacy"]);
  });

  test("an optional dependency served without dist is skipped, not failed", async () => {
    const resolver = createClosureResolver({
      source: sourceWithBrokenVersion("optionalDependencies"),
    });

    const manifest = await resolver.resolveClosure([
      { name: "root-pkg", version: "1.0.0" },
    ]);
    expect(manifest.entries.map((e) => e.name)).toEqual(["root-pkg"]);
  });

  test("a dependency served without dist aborts the walk with its name", async () => {
    const resolver = createClosureResolver({
      source: sourceWithBrokenVersion("dependencies"),
    });

    await expect(
      resolver.resolveClosure([{ name: "root-pkg", version: "1.0.0" }]),
    ).rejects.toThrow(/malformed version of broken for \^1\.0\.0: dist/);
  });

  // A tarball URL the sidecar's fetch refuses must not be frozen into a
  // closure: the probe would fail on it, and the frame would carry it.
  function sourceWithTarball(
    edge: "dependencies" | "optionalDependencies",
    tarball: string,
  ): HttpRegistrySource {
    return httpSource(
      { name: "r", url: "https://r.test" },
      {
        "root-pkg": packument("root-pkg", {
          "1.0.0": { [edge]: { dep: "^1.0.0" } },
        }),
        dep: {
          name: "dep",
          versions: {
            "1.0.0": {
              name: "dep",
              version: "1.0.0",
              dist: { tarball, integrity: "sha512-dep" },
            },
          },
        },
      },
    );
  }

  test.each([
    "https://bob:s3cret@cdn.test/dep-1.0.0.tgz",
    "ftp://cdn.test/dep-1.0.0.tgz",
    "blob:https://bob:s3cret@cdn.test/id",
    "https://[cdn.test/dep-1.0.0.tgz",
  ])(
    "an optional dependency served from the unfetchable %s is skipped",
    async (tarball) => {
      const resolver = createClosureResolver({
        source: sourceWithTarball("optionalDependencies", tarball),
      });

      const manifest = await resolver.resolveClosure([
        { name: "root-pkg", version: "1.0.0" },
      ]);

      expect(manifest.entries.map((e) => e.name)).toEqual(["root-pkg"]);
    },
  );

  test("a dependency served from a tarball URL with credentials aborts the walk, without naming them", async () => {
    const resolver = createClosureResolver({
      source: sourceWithTarball(
        "dependencies",
        "https://bob:s3cret@cdn.test/dep-1.0.0.tgz",
      ),
    });

    const error = await resolver
      .resolveClosure([{ name: "root-pkg", version: "1.0.0" }])
      .catch((err: unknown) => err);

    expect(String(error)).toContain(
      'registry "r" serves dep@1.0.0 from a tarball URL that cannot be fetched',
    );
    expect(String(error)).toContain("carries credentials in its URL");
    expect(String(error)).not.toContain("s3cret");
  });

  test("a dependency served from a URL that nests credentials under another scheme aborts the walk, without naming them", async () => {
    const resolver = createClosureResolver({
      source: sourceWithTarball(
        "dependencies",
        "blob:https://bob:s3cret@cdn.test/id",
      ),
    });

    const error = await resolver
      .resolveClosure([{ name: "root-pkg", version: "1.0.0" }])
      .catch((err: unknown) => err);

    expect(String(error)).toContain(
      'registry "r" serves dep@1.0.0 from a tarball URL that cannot be fetched',
    );
    expect(String(error)).not.toContain("s3cret");
    expect(String(error)).not.toContain("bob");
  });

  test("a packument whose dist-tag is not a version aborts the walk with its name", async () => {
    const resolver = createClosureResolver({
      source: sourceWithBrokenVersion("dependencies", {
        name: "broken",
        "dist-tags": { latest: { version: "1.0.0" } },
        versions: { "1.0.0": { name: "broken", version: "1.0.0" } },
      }),
    });

    await expect(
      resolver.resolveClosure([{ name: "root-pkg", version: "1.0.0" }]),
    ).rejects.toThrow(
      /malformed packument of broken: .*dist-tags.*latest must be a string/,
    );
  });

  test("a malformed version fails only the requests that read it", async () => {
    const resolver = createClosureResolver({
      source: sourceWithBrokenVersion("dependencies", {
        name: "broken",
        "dist-tags": { latest: { version: "2.0.0" } },
        versions: {
          "1.0.0": {
            name: "broken",
            version: "1.0.0",
            dist: {
              tarball: "https://r.test/broken.tgz",
              integrity: "sha512-BBBB",
            },
          },
          "2.0.0": null,
        },
      }),
    });

    const manifest = await resolver.resolveClosure([
      { name: "broken", version: "1.0.0" },
    ]);

    expect(manifest.entries.map((entry) => entry.version)).toEqual(["1.0.0"]);
  });

  test("a packument with a null version aborts the walk with its name", async () => {
    const resolver = createClosureResolver({
      source: sourceWithBrokenVersion("dependencies", {
        name: "broken",
        versions: {
          "1.0.0": null,
          "1.0.1": { name: "broken", version: "1.0.1" },
        },
      }),
    });

    await expect(
      resolver.resolveClosure([{ name: "root-pkg", version: "1.0.0" }]),
    ).rejects.toThrow(/malformed packument of broken: versions\["1\.0\.0"\]/);
  });

  test("missing non-optional dependency still aborts the closure walk", async () => {
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name === "root-pkg") {
          return {
            name: "root-pkg",
            versions: {
              "1.0.0": {
                name: "root-pkg",
                version: "1.0.0",
                dist: {
                  tarball: "https://r.test/root.tgz",
                  integrity: "sha512-AAAA",
                },
                dependencies: { "missing-from-registry": "^1.0.0" },
              },
            },
          };
        }
        throw new Error(`no packument: ${name}`);
      },
    });
    const resolver = createClosureResolver({
      source: src,
    });

    let caught: unknown;
    try {
      await resolver.resolveClosure([{ name: "root-pkg", version: "1.0.0" }]);
    } catch (err) {
      caught = err;
    }
    expect(caught).toBeInstanceOf(Error);
    expect(String(caught)).toMatch(/missing-from-registry/);
  });

  test("a failure inside an optional subtree drops the whole subtree", async () => {
    // root-pkg has an optional dep `opt-parent` whose own hard dep
    // `opt-child-missing` is not in the registry. The whole optional
    // subtree (parent + would-be child) must be absent from the
    // resulting manifest; root-pkg survives.
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name === "root-pkg") {
          return {
            name: "root-pkg",
            versions: {
              "1.0.0": {
                name: "root-pkg",
                version: "1.0.0",
                dist: {
                  tarball: "https://r.test/root.tgz",
                  integrity: "sha512-AAAA",
                },
                optionalDependencies: { "opt-parent": "^1.0.0" },
              },
            },
          };
        }
        if (name === "opt-parent") {
          return {
            name: "opt-parent",
            versions: {
              "1.0.0": {
                name: "opt-parent",
                version: "1.0.0",
                dist: {
                  tarball: "https://r.test/opt-parent.tgz",
                  integrity: "sha512-BBBB",
                },
                dependencies: { "opt-child-missing": "^1.0.0" },
              },
            },
          };
        }
        throw new Error(`no packument: ${name}`);
      },
    });
    const resolver = createClosureResolver({
      source: src,
    });

    const manifest = await resolver.resolveClosure([
      { name: "root-pkg", version: "1.0.0" },
    ]);
    const names = manifest.entries.map((e) => e.name).sort();
    expect(names).toEqual(["root-pkg"]);
  });

  test("a dep first seen in a poisoned subtree still lands in a sibling subtree", async () => {
    // root has two optional subtrees A and B that both depend on
    // `shared@1`. Subtree A also depends on `missing` (unresolvable),
    // which poisons A. The walker visits A's `shared` edge before B's
    // due to BFS declaration order, so without a subtree-aware dedup
    // the second arrival of `shared` from B is dropped and B silently
    // loses its hard dependency when A's stash is discarded.
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name === "root") {
          return packument("root", {
            "1.0.0": {
              optionalDependencies: {
                "a-parent": "^1.0.0",
                "b-parent": "^1.0.0",
              },
            },
          });
        }
        if (name === "a-parent") {
          return packument("a-parent", {
            "1.0.0": {
              dependencies: { shared: "^1.0.0", missing: "^1.0.0" },
            },
          });
        }
        if (name === "b-parent") {
          return packument("b-parent", {
            "1.0.0": { dependencies: { shared: "^1.0.0" } },
          });
        }
        if (name === "shared") {
          return packument("shared", { "1.0.0": {} });
        }
        throw new Error(`no packument: ${name}`);
      },
    });
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "root", version: "1.0.0" },
    ]);
    const names = manifest.entries.map((e) => e.name).sort();
    expect(names).toContain("root");
    expect(names).toContain("b-parent");
    expect(names).toContain("shared");
    expect(names).not.toContain("a-parent");
  });

  test("poisoning an outer optional subtree cascades to nested optional descendants", async () => {
    // root depends on A (regular). A opens optional OuterOpt.
    // OuterOpt opens optional InnerOpt (nested under OuterOpt's
    // subtree) and depends-on hard OuterHard, whose packument is
    // missing — poisoning OuterOpt's subtree. InnerOpt's own subtree
    // would otherwise complete cleanly and merge its entries into the
    // top-level closure, leaving InnerOpt and InnerDep as orphans
    // whose only requirer chain runs through the dropped OuterOpt.
    // The cascade must drop InnerOpt's subtree too.
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name === "A") {
          return packument("A", {
            "1.0.0": { optionalDependencies: { OuterOpt: "^1.0.0" } },
          });
        }
        if (name === "OuterOpt") {
          return packument("OuterOpt", {
            "1.0.0": {
              optionalDependencies: { InnerOpt: "^1.0.0" },
              dependencies: { OuterHard: "^1.0.0" },
            },
          });
        }
        if (name === "InnerOpt") {
          return packument("InnerOpt", {
            "1.0.0": { dependencies: { InnerDep: "^1.0.0" } },
          });
        }
        if (name === "InnerDep") {
          return packument("InnerDep", { "1.0.0": {} });
        }
        throw new Error(`no packument: ${name}`);
      },
    });
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "A", version: "1.0.0" },
    ]);
    const names = manifest.entries.map((e) => e.name).sort();
    expect(names).toContain("A");
    expect(names).not.toContain("OuterOpt");
    expect(names).not.toContain("OuterHard");
    expect(names).not.toContain("InnerOpt");
    expect(names).not.toContain("InnerDep");
  });
});

describe("AssetRegistrySource", () => {
  // Build tarballs in a scratch dir, then expose them via an in-memory
  // readBlob / listBlobs pair so the source sees the same byte stream
  // it would get from the asset service in production.
  async function buildAssetFixture(
    pkgs: readonly {
      name: string;
      version: string;
      pkgJsonExtras?: Record<string, unknown>;
    }[],
  ): Promise<{
    readBlob: (path: string) => Promise<Uint8Array>;
    listBlobs: (dir: string) => Promise<string[]>;
    tarballNames: string[];
  }> {
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), "asset-reg-src-"));
    const tarballNames: string[] = [];
    const byPath = new Map<string, Uint8Array>();
    for (const pkg of pkgs) {
      const stagingDir = path.join(
        dir,
        `${pkg.name.replace("/", "_")}-${pkg.version}`,
      );
      const pkgDir = path.join(stagingDir, "package");
      await fs.mkdir(pkgDir, { recursive: true });
      await fs.writeFile(
        path.join(pkgDir, "package.json"),
        JSON.stringify({
          name: pkg.name,
          version: pkg.version,
          ...(pkg.pkgJsonExtras ?? {}),
        }),
      );
      const tarballPath = path.join(stagingDir, "out.tgz");
      await tar.create(
        {
          cwd: stagingDir,
          gzip: true,
          file: tarballPath,
        },
        ["package"],
      );
      const bytes = await fs.readFile(tarballPath);
      const basename = pkg.name.startsWith("@")
        ? pkg.name.split("/")[1]
        : pkg.name;
      const filename = `${String(basename)}-${pkg.version}.tgz`;
      tarballNames.push(filename);
      byPath.set(`tarballs/${filename}`, bytes);
    }
    return {
      readBlob: async (p) => {
        const b = byPath.get(p);
        if (b === undefined) throw new Error(`no blob at ${p}`);
        return b;
      },
      listBlobs: async (d) => {
        if (d !== "tarballs") throw new Error(`unexpected list dir: ${d}`);
        return Array.from(byPath.keys()).map((p) =>
          p.slice("tarballs/".length),
        );
      },
      tarballNames,
    };
  }

  test("emits an asset-tagged entry for every pin sourced from the asset", async () => {
    const fixture = await buildAssetFixture([
      { name: "tools-alpha", version: "1.0.0" },
    ]);
    const src = new AssetRegistrySource({
      name: "tool-registry",
      assetId: "asset_tool_registry",
      readBlob: fixture.readBlob,
      listBlobs: fixture.listBlobs,
    });
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "tools-alpha", version: "1.0.0" },
    ]);
    expect(manifest.entries).toHaveLength(1);
    const entry = manifest.entries[0];
    expect(entry?.source).toEqual({
      kind: "asset",
      assetId: "asset_tool_registry",
      package: {
        format: "tarball",
        path: `tarballs/${fixture.tarballNames[0]}`,
        integrity: expect.stringMatching(/^sha512-/),
      },
    });
    expect(entry?.tarballUrl).toBeUndefined();
  });

  test("computes per-tarball SRI from bytes — divergent contents yield divergent integrities", async () => {
    const fixture = await buildAssetFixture([
      { name: "p", version: "1.0.0" },
      { name: "q", version: "1.0.0" },
    ]);
    const src = new AssetRegistrySource({
      name: "wb",
      assetId: "asset_x",
      readBlob: fixture.readBlob,
      listBlobs: fixture.listBlobs,
    });
    const resolver = createClosureResolver({
      source: src,
    });
    const manifest = await resolver.resolveClosure([
      { name: "p", version: "1.0.0" },
      { name: "q", version: "1.0.0" },
    ]);
    const integrities = manifest.entries.map((e) => {
      if (e.source.kind !== "asset" || e.source.package.format !== "tarball") {
        throw new Error(`expected an asset tarball entry for ${e.name}`);
      }
      return e.source.package.integrity;
    });
    expect(new Set(integrities).size).toBe(integrities.length);
    for (const integrity of integrities) {
      expect(integrity).toMatch(/^sha512-/);
    }
    // Cross-check: re-derive SRI from the on-disk bytes.
    for (const entry of manifest.entries) {
      if (entry.source.kind !== "asset") {
        throw new Error(`expected asset entry, got ${entry.source.kind}`);
      }
      if (entry.source.package.format !== "tarball") {
        throw new Error(
          `expected tarball package, got ${entry.source.package.format}`,
        );
      }
      const bytes = await fixture.readBlob(entry.source.package.path);
      const expected = ssri
        .fromData(bytes, { algorithms: ["sha512"] })
        .toString();
      expect(entry.source.package.integrity).toBe(expected);
    }
  });

  test("reads a null dependencies field as no dependencies, as over HTTP", async () => {
    const fixture = await buildAssetFixture([
      {
        name: "legacy",
        version: "1.0.0",
        pkgJsonExtras: { dependencies: null },
      },
    ]);
    const src = new AssetRegistrySource({
      name: "wb",
      assetId: "asset_x",
      readBlob: fixture.readBlob,
      listBlobs: fixture.listBlobs,
    });

    const manifest = await createClosureResolver({
      source: src,
    }).resolveClosure([{ name: "legacy", version: "1.0.0" }]);

    expect(manifest.entries.map((entry) => entry.name)).toEqual(["legacy"]);
  });

  test("reads every null field the walk reads as absent", async () => {
    const fixture = await buildAssetFixture([
      {
        name: "legacy",
        version: "1.0.0",
        pkgJsonExtras: {
          peerDependencies: null,
          peerDependenciesMeta: null,
          os: null,
          cpu: null,
        },
      },
    ]);
    const src = new AssetRegistrySource({
      name: "wb",
      assetId: "asset_x",
      readBlob: fixture.readBlob,
      listBlobs: fixture.listBlobs,
    });

    const manifest = await createClosureResolver({
      source: src,
    }).resolveClosure([{ name: "legacy", version: "1.0.0" }]);

    expect(manifest.entries.map((entry) => entry.name)).toEqual(["legacy"]);
  });

  test("reads an os or cpu written as one string as that one platform", async () => {
    const fixture = await buildAssetFixture([
      {
        name: "native",
        version: "1.0.0",
        pkgJsonExtras: { os: "linux", cpu: "x64" },
      },
    ]);
    const src = new AssetRegistrySource({
      name: "wb",
      assetId: "asset_x",
      readBlob: fixture.readBlob,
      listBlobs: fixture.listBlobs,
    });

    const manifest = await createClosureResolver({
      source: src,
    }).resolveClosure([{ name: "native", version: "1.0.0" }]);

    expect(manifest.entries[0]).toMatchObject({
      name: "native",
      os: ["linux"],
      cpu: ["x64"],
    });
  });

  test("refuses a picked version whose dependencies are an array, as over HTTP", async () => {
    const fixture = await buildAssetFixture([
      {
        name: "broken",
        version: "1.0.0",
        pkgJsonExtras: { dependencies: ["x"] },
      },
      { name: "fine", version: "1.0.0" },
    ]);
    const src = new AssetRegistrySource({
      name: "wb",
      assetId: "asset_x",
      readBlob: fixture.readBlob,
      listBlobs: fixture.listBlobs,
    });
    const resolver = createClosureResolver({ source: src });

    await expect(
      resolver.resolveClosure([{ name: "broken", version: "1.0.0" }]),
    ).rejects.toThrow(/malformed version of broken for 1\.0\.0: dependencies/);
    // Only a walk that picks the malformed version fails.
    const manifest = await resolver.resolveClosure([
      { name: "fine", version: "1.0.0" },
    ]);
    expect(manifest.entries.map((entry) => entry.name)).toEqual(["fine"]);
  });

  test("rejects the closure when a tarball's package.json fails validation", async () => {
    // Construct a tarball whose package.json is missing the required
    // `name` field; AssetRegistrySource must surface this via
    // ManifestInvalidError instead of silently skipping the tarball.
    const dir = await fs.mkdtemp(path.join(os.tmpdir(), "asset-reg-bad-"));
    const stagingDir = path.join(dir, "broken");
    const pkgDir = path.join(stagingDir, "package");
    await fs.mkdir(pkgDir, { recursive: true });
    await fs.writeFile(
      path.join(pkgDir, "package.json"),
      JSON.stringify({ version: "1.0.0" }),
    );
    const tarballPath = path.join(stagingDir, "out.tgz");
    await tar.create({ cwd: stagingDir, gzip: true, file: tarballPath }, [
      "package",
    ]);
    const bytes = await fs.readFile(tarballPath);
    const byPath = new Map<string, Uint8Array>([
      ["tarballs/broken-1.0.0.tgz", bytes],
    ]);
    const src = new AssetRegistrySource({
      name: "broken",
      assetId: "asset_broken",
      readBlob: async (p) => {
        const b = byPath.get(p);
        if (b === undefined) throw new Error(`no blob at ${p}`);
        return b;
      },
      listBlobs: async () =>
        Array.from(byPath.keys()).map((p) => p.slice("tarballs/".length)),
    });
    const resolver = createClosureResolver({
      source: src,
    });
    await expect(
      resolver.resolveClosure([{ name: "anything", version: "1.0.0" }]),
    ).rejects.toBeInstanceOf(ManifestInvalidError);
  });
});

describe("parsePin", () => {
  test("parses a scoped name with caret range", () => {
    expect(parsePin("@intx/tools-mail@^1.2.0")).toEqual({
      name: "@intx/tools-mail",
      version: "^1.2.0",
    });
  });

  test("parses a bare name with exact version", () => {
    expect(parsePin("left-pad@1.3.0")).toEqual({
      name: "left-pad",
      version: "1.3.0",
    });
  });

  test("throws on an invalid range", () => {
    expect(() => parsePin("foo@not-a-range")).toThrow(/invalid version range/);
  });

  test("rejects a mixed-case package name", () => {
    // npm itself forbids uppercase in package names; the sidecar
    // matches entries by their lowercase packument name, so a
    // mixed-case pin would silently fall off the matcher's key set.
    expect(() => parsePin("@INTX/tools-mail@1.0.0")).toThrow(
      /pin name must be lowercase/,
    );
  });

  test("defaults a bare package name or trailing @ to *", () => {
    expect(parsePin("left-pad")).toEqual({ name: "left-pad", version: "*" });
    expect(parsePin("@intx/tools-mail")).toEqual({
      name: "@intx/tools-mail",
      version: "*",
    });
    expect(parsePin("left-pad@")).toEqual({ name: "left-pad", version: "*" });
  });

  test("rejects empty, whitespace, path-like, and URL pin specs", () => {
    expect(() => parsePin("")).toThrow(/unparseable pin spec/);
    expect(() => parsePin(" left-pad@1.0.0")).toThrow(/unparseable pin spec/);
    expect(() => parsePin("./local-pkg")).toThrow(/unparseable pin spec/);
    expect(() => parsePin("file:../pkg")).toThrow(/unparseable pin spec/);
    expect(() => parsePin("https://example.com/a.tgz")).toThrow(
      /unparseable pin spec/,
    );
  });
});

describe("resolveClosure version selection", () => {
  test("matches npm version-picking rules for build metadata and prerelease latest", async () => {
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => {
        if (name === "with-build") {
          return {
            name,
            versions: {
              "1.0.0+build.1": {
                name,
                version: "1.0.0+build.1",
                dist: {
                  tarball: "https://r.test/with-build-1.0.0.tgz",
                  integrity: "sha512-AAAA",
                },
              },
            },
          };
        }
        return {
          name,
          "dist-tags": { latest: "2.0.0-alpha.1" },
          versions: {
            "2.0.0-alpha.1": {
              name,
              version: "2.0.0-alpha.1",
              dist: {
                tarball: "https://r.test/pre-2.0.0-alpha.1.tgz",
                integrity: "sha512-BBBB",
              },
            },
          },
        };
      },
    });
    const resolver = createClosureResolver({ source: src });

    const manifest = await resolver.resolveClosure([
      { name: "with-build", version: "1.0.0+build.1" },
      { name: "pre-only", version: "*" },
    ]);
    expect(manifest.topLevel).toEqual([
      { name: "with-build", version: "1.0.0+build.1" },
      { name: "pre-only", version: "2.0.0-alpha.1" },
    ]);

    // An exact pin without build metadata must not match `1.0.0+build.1`.
    await expect(
      resolver.resolveClosure([{ name: "with-build", version: "1.0.0" }]),
    ).rejects.toThrow(/No matching version found for with-build@1\.0\.0/);

    // Non-`*` ranges such as `x` and `>=0.0.0` must not pick a prerelease `latest`.
    await expect(
      resolver.resolveClosure([{ name: "pre-only", version: "x" }]),
    ).rejects.toThrow(/No matching version found for pre-only@x/);
    await expect(
      resolver.resolveClosure([{ name: "pre-only", version: ">=0.0.0" }]),
    ).rejects.toThrow(/No matching version found for pre-only@>=0\.0\.0/);
  });

  test("rejects a packument entry whose manifest.version disagrees with its versions key", async () => {
    const src = new HttpRegistrySource({
      name: "r",
      config: { url: "https://r.test" },
      fetchPackument: async (name) => ({
        name,
        versions: {
          "1.0.0": {
            name,
            version: "9.9.9",
            dist: {
              tarball: "https://r.test/spoof-1.0.0.tgz",
              integrity: "sha512-CCCC",
            },
          },
        },
      }),
    });
    const resolver = createClosureResolver({ source: src });

    await expect(
      resolver.resolveClosure([{ name: "spoof", version: "^1.0.0" }]),
    ).rejects.toThrow(
      /under key "1\.0\.0" whose manifest declares version "9\.9\.9"/,
    );
  });
});
