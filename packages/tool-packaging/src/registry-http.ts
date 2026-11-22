// Requests to a configured npm registry over the platform `fetch`. Redirects
// are followed by hand, so this needs a `fetch` that exposes a manual
// redirect's status and Location, as Bun, Node and workerd do and a browser
// does not.

import { base64Encode } from "@intx/types/base64";
import { hasCode } from "@intx/types/has-code";

import type { RegistryConfig } from "./resolver";

const MAX_REDIRECTS = 20;
const REDIRECT_STATUSES = new Set([301, 302, 303, 307, 308]);

/**
 * No HTTP response the request can use came back from the registry: none
 * arrived, or one redirected where the request cannot follow. It carries no
 * cause and none of its message: a runtime's fetch error can hold the
 * request URL, query and all, and a header value, so only the error codes
 * down its cause chain are kept.
 */
export class RegistryTransportError extends Error {
  constructor(message: string) {
    super(message);
    this.name = "RegistryTransportError";
  }
}

// Whether the registry URL has a path of its own, which can carry a token,
// as Gemfury's does.
function hasOwnPath(registry: RegistryConfig): boolean {
  try {
    return new URL(registry.url).pathname.replace(/\/+/g, "") !== "";
  } catch {
    return false;
  }
}

// What an error shows of a URL. Only what the caller wrote is shown: the
// origin, and `joined`, the `RegistryPath` the request was made for, behind
// `…` when the registry URL has a path of its own. `joined` is null for a
// URL whose path came from the registry -- a packument's tarball URL, a
// redirect's Location -- which can hold a credential anywhere, so such a
// path is shown as `…` and a URL that is not http or https not at all.
function describeURL(
  registry: RegistryConfig,
  url: URL,
  joined: string | null,
): string {
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    return "a URL that is not http or https";
  }
  const origin = `${url.protocol}//${url.host}`;
  if (joined === null) return url.pathname === "/" ? origin : `${origin}/…`;
  const base = hasOwnPath(registry) ? `${origin}/…` : origin;
  return joined === "" ? base : `${base}/${joined}`;
}

/**
 * `url` as an error about a request to `registry` names it: by its origin,
 * with any path shown as `…`. The path, query and userinfo of a URL the
 * registry is configured with, serves or redirects to can each hold a
 * credential.
 */
export function describeRegistryURL(
  registry: RegistryConfig,
  url: URL | string,
): string {
  let parsed: URL;
  try {
    parsed = typeof url === "string" ? new URL(url) : url;
  } catch {
    return "a URL that does not parse";
  }
  return describeURL(registry, parsed, null);
}

// A request carries credentials only through `auth`, to the registry's own
// origin: userinfo left in a URL would go wherever the URL points, and into
// the errors that name it. A URL that does not parse cannot be stripped of
// it, so neither the error nor a chained cause names that URL.
function requestURL(href: string, base?: URL | string): URL {
  let url: URL;
  try {
    url = new URL(href, base);
  } catch {
    throw new RegistryTransportError(
      "a registry request URL does not parse, so it is not shown",
    );
  }
  // The scheme is not shown either: `user:pass@host` parses as one.
  if (url.protocol !== "https:" && url.protocol !== "http:") {
    throw new RegistryTransportError(
      "a registry request URL is not an http or https URL, so it is not shown",
    );
  }
  url.username = "";
  url.password = "";
  return url;
}

/** The final response of a registry request and how it was made. */
export interface RegistryResponse {
  readonly response: Response;
  /** What was requested, before redirects. */
  readonly requested: URL;
  /** Where `response` came from, after redirects. */
  readonly url: URL;
  /** Whether the registry's credentials rode on the final request. */
  readonly sentCredentials: boolean;
  /** `url` as an error names it. */
  readonly answered: string;
}

// RFC 6750's token68.
const BEARER_TOKEN = /^[A-Za-z0-9\-._~+/]+=*$/;

/**
 * Whether `token` can go in a request as a bearer token. A token is sent as
 * is, and a runtime's fetch quotes a header value it refuses in its error,
 * so no other token is ever sent.
 */
export function isBearerToken(token: string): boolean {
  return BEARER_TOKEN.test(token);
}

/**
 * Whether `user` can go in a basic-auth credential. RFC 7617 splits the
 * credential at its first colon, so a user holding one would reach the
 * registry as a different user and password.
 */
export function isBasicAuthUser(user: string): boolean {
  return !user.includes(":");
}

function authorization(registry: RegistryConfig): string | undefined {
  const basic = registry.auth?.basic;
  if (basic !== undefined) {
    if (!isBasicAuthUser(basic.user)) {
      throw new Error(
        `registry ${describeRegistryURL(registry, registry.url)} has a basic-auth user that holds a colon, which basic auth cannot carry`,
      );
    }
    const credentials = new TextEncoder().encode(`${basic.user}:${basic.pass}`);
    return `Basic ${base64Encode(credentials)}`;
  }
  const token = registry.auth?.token;
  if (token === undefined) return undefined;
  if (!isBearerToken(token)) {
    throw new Error(
      `registry ${describeRegistryURL(registry, registry.url)} has a token that is not a valid bearer token`,
    );
  }
  return `Bearer ${token}`;
}

/** Whether a request to `registry` carries credentials to its origin. */
export function hasRegistryCredentials(registry: RegistryConfig): boolean {
  const { auth } = withURLCredentialsInAuth(registry);
  return auth?.basic !== undefined || auth?.token !== undefined;
}

/**
 * The codes, or else the names, down a failure's cause chain. A failed
 * request or body read is described by these alone: what a runtime puts in
 * such a failure's message is not known not to hold the request URL or a
 * header value.
 */
export function failureCodes(cause: unknown): string {
  const codes: string[] = [];
  let current: unknown = cause;
  for (let depth = 0; current instanceof Error && depth < 4; depth++) {
    codes.push(hasCode(current) ? String(current.code) : current.name);
    current = current.cause;
  }
  return codes.length === 0 ? "unknown error" : codes.join(": ");
}

/**
 * `registry` with credentials written into its URL as `user:pass@host`
 * moved into `auth.basic`. fetch sends such credentials on its own, so left
 * in the URL they would not be the ones requests are known to carry.
 *
 * @throws when the URL holds credentials and `auth` does too, when they are
 *   not percent-encoded, or when the user decodes to one holding a colon
 */
export function withURLCredentialsInAuth(
  registry: RegistryConfig,
): RegistryConfig {
  let url: URL;
  try {
    url = new URL(registry.url);
  } catch {
    return registry;
  }
  const { username, password } = url;
  if (username === "" && password === "") return registry;
  url.username = "";
  url.password = "";
  if (registry.auth !== undefined) {
    throw new Error(
      `registry ${describeRegistryURL(registry, url)} sets credentials in both its url and its auth`,
    );
  }
  let basic: { user: string; pass: string };
  try {
    basic = {
      user: decodeURIComponent(username),
      pass: decodeURIComponent(password),
    };
  } catch (cause) {
    throw new Error(
      `registry ${describeRegistryURL(registry, url)} has credentials in its url that are not percent-encoded`,
      { cause },
    );
  }
  if (!isBasicAuthUser(basic.user)) {
    throw new Error(
      `registry ${describeRegistryURL(registry, url)} has a user in its url that holds a colon, which basic auth cannot carry`,
    );
  }
  return { url: url.href, auth: { basic } };
}

/**
 * Drop a response body that will not be read. Cancelling a stream that
 * already failed rejects, and that failure is not what the caller reports.
 */
export async function discardBody(res: Response): Promise<void> {
  await res.body?.cancel().catch(() => undefined);
}

/**
 * A path joined onto the registry URL, never read as a URL of its own. The
 * caller builds it, so an error about the request shows it.
 */
export interface RegistryPath {
  readonly path: string;
}

// A request's first URL. `joined` is the `RegistryPath` the caller built,
// and null for a string target, which can be a packument's tarball URL.
interface RequestTarget {
  readonly url: URL;
  readonly joined: string | null;
}

// A URL or scheme-relative target resolves against the registry URL; a path
// is joined onto the registry URL's own path, and a query it carries, as a
// signed tarball URL's does, follows the registry URL's own query. A target
// that carries credentials, as a packument's tarball URL can, is refused
// rather than sent without them: they would only ever be sent as the
// registry's auth.
function requestTarget(
  registry: RegistryConfig,
  target: string | RegistryPath,
): RequestTarget {
  if (typeof target !== "string") return joinedTarget(registry, target.path);
  const trimmed = target.trim();
  if (trimmed === "") {
    throw new RegistryTransportError(
      `registry request target for ${describeRegistryURL(registry, requestURL(registry.url))} is empty`,
    );
  }
  if (/^([a-z][a-z0-9+.-]*:|\/\/)/i.test(trimmed)) {
    // The base carries no userinfo, so the only credentials found below are
    // the target's own, whether or not the registry URL was written with
    // some.
    const base = requestURL(registry.url);
    const url = requestURL(trimmed, base);
    const written = new URL(trimmed, base);
    if (written.username !== "" || written.password !== "") {
      throw new Error(
        `registry request to ${describeURL(registry, url, null)} carries credentials in its URL, which are never sent; set them as the registry's auth`,
      );
    }
    return { url, joined: null };
  }
  return { url: joinedTarget(registry, trimmed).url, joined: null };
}

function joinedTarget(registry: RegistryConfig, target: string): RequestTarget {
  const url = requestURL(registry.url);
  const [pathAndQuery = ""] = target.split("#", 1);
  const queryAt = pathAndQuery.indexOf("?");
  const path = queryAt === -1 ? pathAndQuery : pathAndQuery.slice(0, queryAt);
  const query = queryAt === -1 ? "" : pathAndQuery.slice(queryAt + 1);
  const joined = path.replace(/^\/+/, "");
  url.pathname = `${url.pathname.replace(/\/+$/, "")}/${joined}`;
  if (query !== "") {
    const own = url.search.slice(1);
    url.search = own === "" ? query : `${own}&${query}`;
  }
  return { url, joined };
}

/**
 * Refuse a tarball `target` no request to `registry` would be made for: one
 * that is not an http or https URL, does not parse, or carries credentials.
 * A resolver calls this on the tarball URL a registry serves, so it freezes
 * only URLs `registryFetch` will fetch.
 *
 * @throws as `registryFetch` does for such a target
 */
export function assertFetchableTarget(
  registry: RegistryConfig,
  target: string,
): void {
  requestTarget(registry, target);
}

/**
 * GET `target` from `registry` and return the final response, whatever its
 * status. A path is joined onto the registry URL; an absolute URL is used as
 * given, and a `RegistryPath` is always joined, whatever it starts with.
 * Credentials written into the registry URL move into its auth here, so a
 * caller passes the registry as configured. Redirects are followed here rather than by `fetch` so the
 * registry's credentials only ever reach the registry's own origin. A
 * redirect status with no Location is the final response.
 *
 * @throws RegistryTransportError when the registry URL or `target` does not
 *   parse or is not an http or https URL, when a string `target` is empty,
 *   when no response arrives, including when `signal` aborts the request,
 *   when a redirect's Location is not an http or https URL or goes from https
 *   to http, or when the request redirects more than 20 times; an Error when
 *   an absolute `target` carries credentials, or when the registry's
 *   credentials cannot be sent: its URL holds credentials and `auth` does
 *   too, its URL's credentials are not percent-encoded, its basic-auth user
 *   holds a colon, or its token is not a valid bearer token
 */
export async function registryFetch(
  given: RegistryConfig,
  target: string | RegistryPath,
  signal?: AbortSignal,
): Promise<RegistryResponse> {
  const registry = withURLCredentialsInAuth(given);
  const registryOrigin = requestURL(registry.url).origin;
  const credentials = authorization(registry);
  const first = requestTarget(registry, target);
  const requested = first.url;
  let url = requested;
  let joined = first.joined;
  // Once a request leaves the registry's origin, never re-attach credentials
  // even if a later redirect bounces back to the registry origin.
  let canSendCredentials = credentials !== undefined;
  for (let redirects = 0; ; redirects++) {
    if (url.origin !== registryOrigin) {
      canSendCredentials = false;
    }
    const sentCredentials = canSendCredentials;
    const headers: Record<string, string> =
      sentCredentials && credentials !== undefined
        ? { authorization: credentials }
        : {};
    let res: Response;
    try {
      res = await fetch(url, {
        headers,
        redirect: "manual",
        ...(signal === undefined ? {} : { signal }),
      });
    } catch (cause) {
      throw new RegistryTransportError(
        `registry request to ${describeURL(registry, url, joined)} failed: ${failureCodes(cause)}`,
      );
    }
    const location = res.headers.get("location");
    if (!REDIRECT_STATUSES.has(res.status) || location === null) {
      return {
        response: res,
        requested,
        url,
        sentCredentials,
        answered: describeURL(registry, url, joined),
      };
    }
    await discardBody(res);
    if (redirects === MAX_REDIRECTS) {
      throw new RegistryTransportError(
        `registry request to ${describeURL(registry, url, joined)} redirected more than ${String(MAX_REDIRECTS)} times`,
      );
    }
    let next: URL;
    try {
      next = requestURL(location, url);
    } catch {
      throw new RegistryTransportError(
        `registry request to ${describeURL(registry, url, joined)} redirected to a URL that is not an http or https URL, so it is not shown`,
      );
    }
    // A packument carries no integrity of its own, so a plaintext hop could
    // swap both the tarball it names and the integrity that tarball is
    // checked against.
    if (url.protocol === "https:" && next.protocol === "http:") {
      throw new RegistryTransportError(
        `registry request to ${describeURL(registry, url, joined)} redirected from https to ${describeURL(registry, next, null)}`,
      );
    }
    url = next;
    // A Location is the answering host's, not the path the caller built.
    joined = null;
  }
}
