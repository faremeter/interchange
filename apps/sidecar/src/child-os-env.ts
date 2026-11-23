// The OS handles a child the sidecar launches takes from the sidecar's own
// env: PATH so its `#!/usr/bin/env bun` shebang finds `bun`, HOME for a
// writable home, and TMPDIR so temp files land on the host's temp root. Only
// these cross, so no sidecar secret reaches the child through them. PATH is
// required, since no child starts without it.
export function childOsEnv(
  sidecarEnv: Readonly<Record<string, string | undefined>>,
): Record<string, string> {
  const path = sidecarEnv.PATH;
  if (path === undefined || path === "") {
    throw new Error("PATH environment variable is required");
  }
  const env: Record<string, string> = { PATH: path };
  for (const key of ["HOME", "TMPDIR"]) {
    const value = sidecarEnv[key];
    if (value !== undefined) env[key] = value;
  }
  return env;
}
