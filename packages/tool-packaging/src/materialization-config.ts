// Registry-map and host-platform boundary for tool-package apply.
//
// `parseToolRegistries` owns the `SIDECAR_TOOL_REGISTRIES` rules,
// including the unset-versus-empty distinction. `hostPlatform` owns
// the npm `os`/`cpu` allowlists. Callers pass the raw env string and
// the process platform and arch; neither function reads the process.

import { type } from "arktype";

import type { HostPlatform } from "./store-layout";
import {
  isBasicAuthUser,
  isBearerToken,
  withURLCredentialsInAuth,
} from "./registry-http";
import type { RegistryConfig } from "./resolver";

// Boundary validator for the SIDECAR_TOOL_REGISTRIES env var. The
// env-wire shape carries `name` alongside the registry config so an
// operator can author the JSON as a flat array; the boundary collapses
// the array into a Map keyed by name before handing it to materialization.
const RegistryConfigEnvEntry = type({
  name: "string",
  url: type("string").narrow(
    (url, ctx) => isHTTPURL(url) || ctx.mustBe("an http or https URL"),
  ),
  // An auth that names no credential would send the registry none, and one
  // whose token or user no request would send fails here, at boot.
  "auth?": type({
    "token?": type("string").narrow(
      (token, ctx) =>
        isBearerToken(token) ||
        ctx.mustBe("a bearer token: letters, digits and -._~+/, then any ="),
    ),
    "basic?": type({
      user: type("string").narrow(
        (user, ctx) =>
          isBasicAuthUser(user) ||
          ctx.mustBe("a user with no colon, which basic auth cannot carry"),
      ),
      pass: "string",
    }),
  }).narrow(
    (auth, ctx) =>
      auth.token !== undefined ||
      auth.basic !== undefined ||
      ctx.mustBe("an object with a token or basic credentials"),
  ),
});
const RegistryConfigEnvArray = RegistryConfigEnvEntry.array();

function isHTTPURL(raw: string): boolean {
  try {
    const { protocol } = new URL(raw);
    return protocol === "https:" || protocol === "http:";
  } catch {
    return false;
  }
}

export function parseToolRegistries(
  raw: string | undefined,
): ReadonlyMap<string, RegistryConfig> {
  if (raw === undefined) {
    return new Map([["npmjs", { url: "https://registry.npmjs.org" }]]);
  }
  // Distinguish unset from empty. An operator setting the var to an
  // empty string almost always indicates misconfig (CI secret
  // expansion failed, a templater dropped the value). Falling through
  // to the npmjs default at that point silently routes tool packages
  // through public npm, which is precisely the misroute a custom
  // registry pin was meant to prevent. Surface the gap loudly; the
  // recovery is `unset SIDECAR_TOOL_REGISTRIES`, not `=""`.
  if (raw.trim() === "") {
    throw new Error(
      "SIDECAR_TOOL_REGISTRIES is set but empty — unset the variable to use the default npmjs registry",
    );
  }
  // The variable holds registry credentials, so its errors name where it is
  // wrong and never what it holds: a parser's message can quote the input,
  // and a validator's summary quotes each rejected value.
  let parsed: unknown;
  try {
    parsed = JSON.parse(raw);
  } catch {
    throw new Error("SIDECAR_TOOL_REGISTRIES is not valid JSON");
  }
  const validated = RegistryConfigEnvArray(parsed);
  if (validated instanceof type.errors) {
    const problems = validated
      .map(
        (error) =>
          `${error.path.length === 0 ? "the value" : error.propString} must be ${error.expected}`,
      )
      .join("; ");
    throw new Error(`SIDECAR_TOOL_REGISTRIES failed validation: ${problems}`);
  }
  const out = new Map<string, RegistryConfig>();
  for (const entry of validated) {
    if (out.has(entry.name)) {
      throw new Error(
        `SIDECAR_TOOL_REGISTRIES has duplicate registry name ${JSON.stringify(entry.name)}`,
      );
    }
    out.set(entry.name, registryConfigOf(entry));
  }
  return out;
}

// Credentials written into the URL move into `auth` here too, so a
// registry that sets them twice fails at boot rather than on first use.
function registryConfigOf(
  entry: typeof RegistryConfigEnvEntry.infer,
): RegistryConfig {
  try {
    return withURLCredentialsInAuth({
      url: entry.url,
      ...(entry.auth !== undefined ? { auth: entry.auth } : {}),
    });
  } catch (cause) {
    throw new Error(
      `SIDECAR_TOOL_REGISTRIES registry ${JSON.stringify(entry.name)}: ${cause instanceof Error ? cause.message : String(cause)}`,
      { cause },
    );
  }
}

// npm's `os` token namespace, mirrored from Node's `process.platform`
// enum. Any value outside this set means the host is running a Node
// build materialization's platform filter would silently mis-route — a
// pinned package whose `os` list excludes the host would not be
// excluded if `process.platform` is a token npm has never heard of.
// Validate at the boundary so an unknown platform fails the boot
// instead of producing a quiet, host-shaped mis-resolution at apply
// time.
//
// UPGRADE TAX: Node periodically adds platforms (and Bun ships
// extensions of its own). A Node/Bun major bump that lands a new
// `process.platform` value will fail boot until this allowlist is
// refreshed against the upstream enum. Sidecar operators upgrading
// the runtime should expect this as part of the cutover, not as a
// surprise regression.
const KNOWN_PROCESS_PLATFORMS = new Set<string>([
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
]);

// npm's `cpu` token namespace, mirrored from Node's `process.arch`
// enum. Same rationale as KNOWN_PROCESS_PLATFORMS — an unknown arch
// would mis-route materialization's filter without surfacing the gap.
// Same upgrade tax applies: Node has added `loong64` and `riscv64`
// in recent releases, and future arch additions will need to be
// added here when the sidecar is rebuilt against them.
const KNOWN_PROCESS_ARCHS = new Set<string>([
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
]);

function assertKnownHostPlatform(platform: string): void {
  if (!KNOWN_PROCESS_PLATFORMS.has(platform)) {
    throw new Error(
      `sidecar boot: process.platform ${JSON.stringify(platform)} is not a recognized npm \`os\` token; tool-package platform filtering would be unreliable`,
    );
  }
}

function assertKnownHostArch(arch: string): void {
  if (!KNOWN_PROCESS_ARCHS.has(arch)) {
    throw new Error(
      `sidecar boot: process.arch ${JSON.stringify(arch)} is not a recognized npm \`cpu\` token; tool-package platform filtering would be unreliable`,
    );
  }
}

/**
 * Resolve the host platform token pair materialization filters manifest
 * entries against, asserting each token is one npm recognizes before
 * returning it.
 */
export function hostPlatform(platform: string, arch: string): HostPlatform {
  assertKnownHostPlatform(platform);
  assertKnownHostArch(arch);
  return { os: platform, cpu: arch };
}
