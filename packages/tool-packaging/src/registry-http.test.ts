import { afterEach, describe, expect, spyOn, test } from "bun:test";

import {
  assertFetchableTarget,
  describeRegistryURL,
  failureCodes,
  hasRegistryCredentials,
  registryFetch,
  RegistryTransportError,
} from "./registry-http";

type Seen = { path: string; authorization: string | null };
type Sent = { url: URL; authorization: string | null };

const servers: { stop(force?: boolean): Promise<void> | void }[] = [];

afterEach(async () => {
  for (const server of servers.splice(0)) await server.stop(true);
});

function serve(handler: (req: Request) => Response): {
  url: string;
  seen: Seen[];
} {
  const seen: Seen[] = [];
  const server = Bun.serve({
    // A loopback bind: a wildcard one lets another process take the port for
    // 127.0.0.1 and answer this test's requests.
    hostname: "127.0.0.1",
    port: 0,
    fetch(req) {
      seen.push({
        path: new URL(req.url).pathname,
        authorization: req.headers.get("authorization"),
      });
      return handler(req);
    },
  });
  servers.push(server);
  return { url: `http://127.0.0.1:${String(server.port)}`, seen };
}

// A body whose stream has already failed, as after a reset right after the
// headers: cancelling it rejects.
function failedBody(): ReadableStream<Uint8Array> {
  return new ReadableStream({
    start(controller) {
      controller.error(new Error("connection reset"));
    },
  });
}

// Answer each request with `respond` instead of the network, for origins a
// test cannot serve, such as https ones.
function stubFetch(respond: (url: URL) => Response): Sent[] {
  const requested: Sent[] = [];
  const answer = (
    input: string | URL | Request,
    init?: RequestInit,
  ): Promise<Response> => {
    const url = new URL(input instanceof Request ? input.url : input);
    requested.push({
      url,
      authorization: new Headers(init?.headers).get("authorization"),
    });
    return Promise.resolve(respond(url));
  };
  const spy = spyOn(globalThis, "fetch").mockImplementation(
    Object.assign(answer, { preconnect: fetch.preconnect }),
  );
  stubs.push(spy);
  return requested;
}

const stubs: { mockRestore(): void }[] = [];

afterEach(() => {
  for (const stub of stubs.splice(0)) stub.mockRestore();
});

describe("registryFetch", () => {
  test("sends a bearer token to the registry", async () => {
    const registry = serve(() => Response.json({}));

    const { sentCredentials } = await registryFetch(
      { url: registry.url, auth: { token: "tok_123" } },
      "/pkg",
    );

    expect(registry.seen).toEqual([
      { path: "/pkg", authorization: "Bearer tok_123" },
    ]);
    expect(sentCredentials).toBe(true);
  });

  test("sends basic auth built from the plaintext password", async () => {
    const registry = serve(() => Response.json({}));

    await registryFetch(
      {
        url: registry.url,
        auth: { basic: { user: "alice", pass: "s3cret" } },
      },
      "/pkg",
    );

    expect(registry.seen[0]?.authorization).toBe(
      `Basic ${Buffer.from("alice:s3cret").toString("base64")}`,
    );
  });

  test("sends basic auth as UTF-8, with the colons a password holds", async () => {
    const requested = stubFetch(() => Response.json({}));

    await registryFetch(
      {
        url: "https://registry.example",
        auth: { basic: { user: "jürgen", pass: "pä:ss" } },
      },
      "/pkg",
    );

    expect(requested[0]?.authorization).toBe(
      `Basic ${Buffer.from("jürgen:pä:ss").toString("base64")}`,
    );
  });

  test.each([
    [
      "percent-encoded",
      "https://us%40er:p%C3%A4ss+1%2B2@registry.example/npm/",
      "us@er:päss+1+2",
    ],
    [
      "typed as raw non-ASCII",
      "https://alice:pässwort@registry.example/npm/",
      "alice:pässwort",
    ],
  ])(
    "sends url credentials %s as basic auth in UTF-8",
    async (_label, url, credentials) => {
      const requested = stubFetch(() => Response.json({}));

      await registryFetch({ url }, "/pkg");

      expect(requested).toEqual([
        {
          url: new URL("https://registry.example/npm/pkg"),
          authorization: `Basic ${Buffer.from(credentials).toString("base64")}`,
        },
      ]);
    },
  );

  test("joins a path onto a registry URL that has its own path", async () => {
    const registry = serve(() => Response.json({}));

    await registryFetch({ url: `${registry.url}/npm/` }, "/@scope%2fpkg");

    expect(registry.seen.map((s) => s.path)).toEqual(["/npm/@scope%2fpkg"]);
  });

  test("joins a path onto a registry URL's path, before its query", async () => {
    const requested = stubFetch(() => Response.json({}));

    await registryFetch(
      { url: " https://registry.example/npm//?x=1 " },
      "/pkg",
    );

    expect(requested.map((sent) => sent.url.href)).toEqual([
      "https://registry.example/npm/pkg?x=1",
    ]);
  });

  test("keeps a relative target's query, after the registry URL's own", async () => {
    const requested = stubFetch(() => Response.json({}));

    await registryFetch(
      { url: "https://registry.example/npm/" },
      "pkg/-/pkg-1.0.0.tgz?X-Amz-Signature=s%2Fig#fragment",
    );
    await registryFetch(
      { url: "https://registry.example/npm/?x=1" },
      "/pkg/-/pkg-1.0.0.tgz?sig=abc",
    );

    expect(requested.map((sent) => sent.url.href)).toEqual([
      "https://registry.example/npm/pkg/-/pkg-1.0.0.tgz?X-Amz-Signature=s%2Fig",
      "https://registry.example/npm/pkg/-/pkg-1.0.0.tgz?x=1&sig=abc",
    ]);
  });

  test("names a failed relative signed URL by its origin alone", async () => {
    const registry = serve(() => Response.json({}));
    await servers.pop()?.stop(true);

    const error = await registryFetch(
      { url: registry.url },
      "/pkg.tgz?X-Amz-Signature=s3cret",
    ).catch((err: unknown) => err);

    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain(`request to ${registry.url}/… failed`);
    expect(String(error)).not.toContain("s3cret");
  });

  test("joins a registry path onto the registry even when it starts with //", async () => {
    const requested = stubFetch(() => Response.json({}));

    await registryFetch(
      { url: "https://registry.example/npm/" },
      { path: "//10.0.0.5:8443/admin" },
    );

    expect(requested.map((sent) => sent.url.href)).toEqual([
      "https://registry.example/npm/10.0.0.5:8443/admin",
    ]);
  });

  test("returns a non-2xx response instead of throwing", async () => {
    const registry = serve(() => new Response("nope", { status: 404 }));

    const { response } = await registryFetch({ url: registry.url }, "/missing");

    expect(response.status).toBe(404);
  });

  test("follows a redirect and keeps the credentials on the registry's origin", async () => {
    const cdn = serve(() => new Response("tarball"));
    const registry = serve((req) =>
      new URL(req.url).pathname === "/pkg/-/pkg-1.0.0.tgz"
        ? Response.redirect(`${cdn.url}/blob`, 302)
        : new Response("unexpected", { status: 500 }),
    );

    const { response, url, sentCredentials } = await registryFetch(
      { url: registry.url, auth: { token: "tok_123" } },
      `${registry.url}/pkg/-/pkg-1.0.0.tgz`,
    );

    expect(await response.text()).toBe("tarball");
    expect(registry.seen[0]?.authorization).toBe("Bearer tok_123");
    expect(cdn.seen).toEqual([{ path: "/blob", authorization: null }]);
    expect(url.href).toBe(`${cdn.url}/blob`);
    expect(sentCredentials).toBe(false);
  });

  test("sends no credentials to a tarball on another origin", async () => {
    const cdn = serve(() => new Response("tarball"));

    await registryFetch(
      { url: "https://registry.invalid", auth: { token: "tok_123" } },
      `${cdn.url}/blob`,
    );

    expect(cdn.seen[0]?.authorization).toBeNull();
  });

  test.each([
    ["an explicit default port", "https://registry.example:443/pkg.tgz"],
    ["an uppercase host", "https://REGISTRY.example/pkg.tgz"],
  ])(
    "sends credentials to a tarball on the registry's origin written with %s",
    async (_label, tarball) => {
      const requested = stubFetch(() => new Response("tarball"));

      const { sentCredentials } = await registryFetch(
        { url: "https://registry.example/npm/", auth: { token: "tok_123" } },
        tarball,
      );

      expect(requested.map((sent) => sent.authorization)).toEqual([
        "Bearer tok_123",
      ]);
      expect(sentCredentials).toBe(true);
    },
  );

  test.each([
    ["a trailing-dot host", "https://registry.example./pkg.tgz"],
    ["another port", "https://registry.example:8443/pkg.tgz"],
    ["the http scheme", "http://registry.example/pkg.tgz"],
    ["a subdomain", "https://cdn.registry.example/pkg.tgz"],
  ])("sends no credentials to a tarball on %s", async (_label, tarball) => {
    const requested = stubFetch(() => new Response("tarball"));

    const { sentCredentials } = await registryFetch(
      { url: "https://registry.example/npm/", auth: { token: "tok_123" } },
      tarball,
    );

    expect(requested.map((sent) => sent.authorization)).toEqual([null]);
    expect(sentCredentials).toBe(false);
  });

  test("refuses a redirect that leaves http and https", async () => {
    const registry = serve(() => Response.redirect("file:///etc/passwd", 302));

    const error = await registryFetch(
      { url: registry.url },
      { path: "/pkg" },
    ).catch((err: unknown) => err);

    // The request is named, so the refusal says which package's redirect it
    // was; the target is not.
    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain(
      `registry request to ${registry.url}/pkg redirected to a URL that is not an http or https URL`,
    );
    expect(String(error)).not.toContain("passwd");
  });

  test("refuses a redirect from https to http", async () => {
    const requested = stubFetch(
      () =>
        new Response(null, {
          status: 302,
          headers: { location: "http://registry.example/pkg" },
        }),
    );

    await expect(
      registryFetch({ url: "https://registry.example" }, "/pkg"),
    ).rejects.toThrow(/redirected from https to http:\/\/registry\.example\/…/);
    expect(requested.map((sent) => sent.url.href)).toEqual([
      "https://registry.example/pkg",
    ]);
  });

  test("follows a redirect from http to https", async () => {
    stubFetch((url) =>
      url.protocol === "http:"
        ? new Response(null, {
            status: 301,
            headers: { location: "https://registry.example/pkg" },
          })
        : Response.json({}),
    );

    const { response, url } = await registryFetch(
      { url: "http://registry.example" },
      "/pkg",
    );

    expect(response.status).toBe(200);
    expect(url.href).toBe("https://registry.example/pkg");
  });

  test("reports a redirect to a malformed location as a transport failure", async () => {
    const registry = serve(
      () =>
        new Response(null, { status: 302, headers: { location: "http://[" } }),
    );

    await expect(
      registryFetch({ url: registry.url }, "/pkg"),
    ).rejects.toBeInstanceOf(RegistryTransportError);
  });

  test("follows a redirect whose body has already failed", async () => {
    stubFetch((url) =>
      url.pathname === "/pkg"
        ? new Response(failedBody(), {
            status: 302,
            headers: { location: "/moved" },
          })
        : Response.json({}),
    );

    const { response } = await registryFetch(
      { url: "https://registry.example" },
      "/pkg",
    );

    expect(response.status).toBe(200);
  });

  test("resolves a scheme-relative target against the registry and reports it as requested", async () => {
    stubFetch(() => Response.json({}));

    const { requested } = await registryFetch(
      { url: "https://registry.example/npm/" },
      " //cdn.example/pkg.tgz",
    );

    expect(requested.href).toBe("https://cdn.example/pkg.tgz");
  });

  test("sends credentials written into an injected registry url as basic auth", async () => {
    const registry = serve(() => Response.json({}));
    const config = {
      url: registry.url.replace("http://", "http://alice:s%3Acret@"),
    };

    const { requested, sentCredentials } = await registryFetch(config, "/pkg");

    expect(registry.seen).toEqual([
      {
        path: "/pkg",
        authorization: `Basic ${Buffer.from("alice:s:cret").toString("base64")}`,
      },
    ]);
    expect(requested.username).toBe("");
    expect(sentCredentials).toBe(true);
    expect(hasRegistryCredentials(config)).toBe(true);
  });

  test("refuses a target url that carries credentials, without naming them", async () => {
    const cdn = serve(() => new Response("tarball"));

    const error = await registryFetch(
      { url: "https://registry.invalid" },
      cdn.url.replace("http://", "http://bob:s3cret@") + "/blob",
    ).catch((err: unknown) => err);

    expect(String(error)).toMatch(/carries credentials in its URL/);
    expect(String(error)).toMatch(/registry's auth/);
    expect(String(error)).not.toContain("s3cret");
    expect(cdn.seen).toEqual([]);
  });

  test.each(["http://bob:s3cret@[", "//bob:s3cret@["])(
    "names no part of %p when it is not a url, in the error or its causes",
    async (target) => {
      const error = await registryFetch(
        { url: "https://registry.invalid" },
        target,
      ).catch((err: unknown) => err);

      expect(error).toBeInstanceOf(RegistryTransportError);
      expect(String(error)).not.toContain("s3cret");
      // A parser error can carry the URL it was given, as Node's `input`.
      expect(error instanceof Error ? error.cause : error).toBeUndefined();
    },
  );

  test("reports an unreachable registry as a transport failure", async () => {
    const registry = serve(() => Response.json({}));
    await servers.pop()?.stop(true);

    await expect(
      registryFetch({ url: registry.url }, "/pkg"),
    ).rejects.toBeInstanceOf(RegistryTransportError);
  });

  test("names a failed signed URL by its origin alone, and keeps no cause", async () => {
    const registry = serve(() => Response.json({}));
    await servers.pop()?.stop(true);

    const error = await registryFetch(
      { url: registry.url },
      `${registry.url}/pkg.tgz?X-Amz-Signature=s3cret`,
    ).catch((err: unknown) => err);

    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain(`request to ${registry.url}/… failed`);
    expect(String(error)).not.toContain("s3cret");
    // Bun's fetch error holds the whole request URL in its `path`.
    expect(error instanceof Error ? error.cause : error).toBeUndefined();
  });

  test("names a redirect's target by its origin alone", async () => {
    stubFetch(
      () =>
        new Response(null, {
          status: 302,
          headers: { location: "http://cdn.example/pkg.tgz?sig=s3cret" },
        }),
    );

    const error = await registryFetch(
      { url: "https://registry.example" },
      "/pkg",
    ).catch((err: unknown) => err);

    expect(String(error)).toContain("to http://cdn.example/…");
    expect(String(error)).not.toContain("s3cret");
  });

  test("refuses a token that is not a bearer token before it sends anything", async () => {
    const requested = stubFetch(() => Response.json({}));

    const error = await registryFetch(
      {
        url: "https://registry.example",
        auth: { token: "npm_s3cret\nX-Injected: 1" },
      },
      "/pkg",
    ).catch((err: unknown) => err);

    expect(String(error)).toMatch(/has a token that is not a valid bearer/);
    expect(String(error)).not.toContain("s3cret");
    expect(requested).toEqual([]);
  });

  test("names a failed request that carried credentials by its codes alone", async () => {
    stubFetch(() => {
      throw new TypeError("refused header Bearer s3cret", {
        cause: Object.assign(new Error("connect ECONNREFUSED s3cret"), {
          code: "ECONNREFUSED",
        }),
      });
    });

    const error = await registryFetch(
      { url: "https://registry.example", auth: { token: "s3cret" } },
      "/pkg",
    ).catch((err: unknown) => err);

    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain("failed: TypeError: ECONNREFUSED");
    expect(String(error)).not.toContain("s3cret");
  });

  test("names a failed signed URL by its codes alone", async () => {
    stubFetch(() => {
      throw new TypeError("could not reach pkg.tgz?sig=s3cret");
    });

    const error = await registryFetch(
      { url: "https://registry.example" },
      "https://cdn.example/pkg.tgz?sig=s3cret",
    ).catch((err: unknown) => err);

    expect(String(error)).toContain("failed: TypeError");
    expect(String(error)).not.toContain("s3cret");
  });

  test("sends no basic auth for a user that holds a colon", async () => {
    const requested = stubFetch(() => Response.json({}));

    const error = await registryFetch(
      {
        url: "https://registry.example",
        auth: { basic: { user: "al:ice", pass: "s3cret" } },
      },
      "/pkg",
    ).catch((err: unknown) => err);

    expect(String(error)).toMatch(/basic-auth user that holds a colon/);
    expect(String(error)).not.toContain("al:ice");
    expect(String(error)).not.toContain("s3cret");
    expect(requested).toEqual([]);
  });

  test("refuses a url user that decodes to one holding a colon", async () => {
    const requested = stubFetch(() => Response.json({}));

    const error = await registryFetch(
      { url: "https://al%3Aice:s3cret@registry.example" },
      "/pkg",
    ).catch((err: unknown) => err);

    expect(String(error)).toMatch(/user in its url that holds a colon/);
    expect(String(error)).not.toContain("al%3Aice");
    expect(String(error)).not.toContain("al:ice");
    expect(String(error)).not.toContain("s3cret");
    expect(requested).toEqual([]);
  });

  test("names a failed request by the codes of its causes, not their messages", async () => {
    stubFetch(() => {
      throw new TypeError("fetch failed for /pkg-s3cret", {
        cause: Object.assign(new Error("getaddrinfo ENOTFOUND"), {
          code: "ENOTFOUND",
        }),
      });
    });

    const error = await registryFetch(
      { url: "https://registry.example" },
      { path: "/pkg" },
    ).catch((err: unknown) => err);

    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain(
      "registry request to https://registry.example/pkg failed: TypeError: ENOTFOUND",
    );
    expect(String(error)).not.toContain("s3cret");
  });

  // `blob:` nests a whole URL in its path, and `user:pass@host` parses as a
  // URL whose scheme is the user.
  test.each([
    "blob:https://bob:s3cret@cdn.example/id",
    "bob:s3cret@cdn.example/pkg.tgz",
  ])("names no part of the non-http target %p", async (target) => {
    const requested = stubFetch(() => new Response("tarball"));

    const error = await registryFetch(
      { url: "https://registry.example" },
      target,
    ).catch((err: unknown) => err);

    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain("is not an http or https URL");
    expect(String(error)).not.toContain("s3cret");
    expect(String(error)).not.toContain("bob");
    expect(requested).toEqual([]);
  });

  test("checks a target as the request resolves it when the registry URL holds credentials", async () => {
    const registry = { url: "https://bob:s3cret@registry.example/private/" };
    const requested = stubFetch(() => new Response("tarball"));

    // A same-scheme reference with one slash resolves against the registry
    // URL, whose own credentials are not the target's.
    expect(() => {
      assertFetchableTarget(registry, "https:/dep.tgz");
    }).not.toThrow();
    await registryFetch(registry, "https:/dep.tgz");

    expect(requested.map((sent) => sent.url.href)).toEqual([
      "https://registry.example/dep.tgz",
    ]);
  });
});

// Gemfury's npm registry URL carries the token as its first path segment.
describe("a registry whose URL path carries a token", () => {
  const TOKENED = "https://npm.fury.io/s3cret-token/acct/";

  test("names a failed request without the token, by its codes alone", async () => {
    stubFetch(() => {
      throw new TypeError(
        "could not reach https://npm.fury.io/s3cret-token/acct/pkg",
      );
    });

    const error = await registryFetch({ url: TOKENED }, { path: "/pkg" }).catch(
      (err: unknown) => err,
    );

    expect(error).toBeInstanceOf(RegistryTransportError);
    expect(String(error)).toContain(
      "registry request to https://npm.fury.io/…/pkg failed: TypeError",
    );
    expect(String(error)).not.toContain("s3cret");
  });

  test.each([
    "http://npm-proxy.fury.io/s3cret-token/acct/pkg",
    "http://artifacts.fury.io/download/s3cret-token/pkg",
    "http://artifacts.fury.io/download/pkg-s3cret-token.tgz",
  ])(
    "names a redirect from https to %s by its origin alone",
    async (location) => {
      stubFetch(
        () => new Response(null, { status: 302, headers: { location } }),
      );

      const error = await registryFetch(
        { url: TOKENED },
        { path: "/pkg" },
      ).catch((err: unknown) => err);

      expect(String(error)).toContain(
        `https://npm.fury.io/…/pkg redirected from https to ${new URL(location).origin}/…`,
      );
      expect(String(error)).not.toContain("s3cret");
    },
  );

  test("names a failed request to a redirect's target by its origin and codes alone", async () => {
    stubFetch((url) => {
      if (url.host === "npm.fury.io") {
        return new Response(null, {
          status: 302,
          headers: {
            location: "https://artifacts.fury.io/download/s3cret-token/pkg",
          },
        });
      }
      throw new TypeError(`could not reach ${url.href}`);
    });

    const error = await registryFetch({ url: TOKENED }, { path: "/pkg" }).catch(
      (err: unknown) => err,
    );

    expect(String(error)).toContain(
      "registry request to https://artifacts.fury.io/… failed: TypeError",
    );
    expect(String(error)).not.toContain("s3cret");
  });

  test("names the URL that answered after a redirect by its origin alone", async () => {
    stubFetch((url) =>
      url.host === "npm.fury.io"
        ? new Response(null, {
            status: 302,
            headers: {
              location: "https://artifacts.fury.io/download/s3cret-token/pkg",
            },
          })
        : Response.json({}),
    );

    const served = await registryFetch({ url: TOKENED }, { path: "/pkg" });

    expect(served.answered).toBe("https://artifacts.fury.io/…");
  });

  test("does not show the path of a tarball URL the registry served", async () => {
    stubFetch(() => {
      throw new TypeError("unreachable");
    });

    for (const target of [
      "https://npm.fury.io/s3cret-token/acct/pkg/-/pkg-1.0.0.tgz",
      "/-/s3cret-token/pkg-1.0.0.tgz",
    ]) {
      const error = await registryFetch({ url: TOKENED }, target).catch(
        (err: unknown) => err,
      );

      expect(String(error)).toContain(
        "registry request to https://npm.fury.io/… failed: TypeError",
      );
      expect(String(error)).not.toContain("s3cret");
    }
  });

  test("names a redirect loop without the token", async () => {
    stubFetch(
      (url) =>
        new Response(null, { status: 302, headers: { location: url.href } }),
    );

    const error = await registryFetch({ url: TOKENED }, "/pkg").catch(
      (err: unknown) => err,
    );

    expect(String(error)).toMatch(/redirected more than \d+ times/);
    expect(String(error)).not.toContain("s3cret");
  });

  test("names the registry without the token when its auth is refused", async () => {
    const requested = stubFetch(() => Response.json({}));

    for (const auth of [
      { token: "not a token" },
      { basic: { user: "al:ice", pass: "pw" } },
    ]) {
      const error = await registryFetch({ url: TOKENED, auth }, "/pkg").catch(
        (err: unknown) => err,
      );

      expect(String(error)).toContain("registry https://npm.fury.io/… has a");
      expect(String(error)).not.toContain("s3cret");
    }
    expect(requested).toEqual([]);
  });

  test("names the registry without the token when its url credentials are refused", async () => {
    for (const registry of [
      {
        url: "https://bob:pw@npm.fury.io/s3cret-token/acct/",
        auth: { token: "tok" },
      },
      { url: "https://bob:%E0%A4%A@npm.fury.io/s3cret-token/acct/" },
      { url: "https://b%3Aob:pw@npm.fury.io/s3cret-token/acct/" },
    ]) {
      const error = await registryFetch(registry, "/pkg").catch(
        (err: unknown) => err,
      );

      expect(String(error)).toMatch(
        /registry https:\/\/npm\.fury\.io\/… (has|sets) /,
      );
      expect(String(error)).not.toContain("s3cret");
    }
  });

  test("names a failed body read without the token, by its codes alone", () => {
    const described = failureCodes(
      new Error("stream from npm.fury.io/s3cret-token/acct/pkg reset"),
    );

    expect(described).toBe("Error");
  });

  test("shows no path of a URL on another host either", () => {
    expect(
      describeRegistryURL({ url: TOKENED }, "https://cdn.example/pkg.tgz?x=1"),
    ).toBe("https://cdn.example/…");
  });

  test("a registry with no path of its own shows no path of a URL it serves either", () => {
    expect(
      describeRegistryURL(
        { url: "https://registry.example/" },
        "https://bob:pw@cdn.example/s3cret-token/pkg.tgz?sig=1#frag",
      ),
    ).toBe("https://cdn.example/…");
  });

  test("rejects empty or whitespace string targets", async () => {
    const requested = stubFetch(() => Response.json({}));
    for (const empty of ["", "   "]) {
      expect(() =>
        assertFetchableTarget({ url: "https://registry.example/" }, empty),
      ).toThrow(RegistryTransportError);
      await expect(
        registryFetch({ url: "https://registry.example/" }, empty),
      ).rejects.toBeInstanceOf(RegistryTransportError);
    }
    expect(requested).toEqual([]);
  });

  test("does not re-attach credentials if a cross-origin redirect bounces back to the registry origin", async () => {
    const other = serve(
      () =>
        new Response(null, {
          status: 302,
          headers: { location: `${registry.url}/secret` },
        }),
    );
    const registry = serve((req) => {
      if (new URL(req.url).pathname === "/pkg") {
        return new Response(null, {
          status: 302,
          headers: { location: `${other.url}/bounce` },
        });
      }
      return Response.json({ ok: true });
    });

    const served = await registryFetch(
      { url: registry.url, auth: { token: "tok" } },
      { path: "/pkg" },
    );
    expect(served.sentCredentials).toBe(false);
    expect(registry.seen).toEqual([
      { path: "/pkg", authorization: "Bearer tok" },
      { path: "/secret", authorization: null },
    ]);
    expect(other.seen).toEqual([{ path: "/bounce", authorization: null }]);
  });
});
