import path from "node:path";
import { fileURLToPath } from "node:url";

const REPO_ROOT = path.resolve(
  path.dirname(fileURLToPath(import.meta.url)),
  "../../..",
);

/** What the Hub hands a machine to start a sidecar with. */
export interface SidecarIdentity {
  readonly sidecarId: string;
  readonly token: string;
  readonly hubWebSocketUrl: string;
  readonly adapterManifest?: readonly unknown[];
}

/**
 * The command, directory and environment that start a sidecar of this
 * checkout. It runs under Bun with the source conditions whichever runtime
 * spawns it.
 */
export function sidecarLaunch(
  sidecar: SidecarIdentity,
  dataDir: string,
): {
  readonly command: string;
  readonly args: string[];
  readonly cwd: string;
  readonly env: NodeJS.ProcessEnv;
} {
  return {
    command: "bun",
    args: ["run", "--conditions=intx-src", "apps/sidecar/src/index.ts"],
    cwd: REPO_ROOT,
    env: {
      ...process.env,
      HUB_WS_URL: sidecar.hubWebSocketUrl,
      SIDECAR_ID: sidecar.sidecarId,
      SIDECAR_TOKEN: sidecar.token,
      SIDECAR_DATA_DIR: dataDir,
      SIDECAR_CREDENTIAL_ENCRYPTION_KEY:
        "00112233445566778899aabbccddeeff00112233445566778899aabbccddeeff",
      // Set even when empty, so an ambient manifest in process.env does not
      // leak into a sidecar the Hub did not configure.
      SIDECAR_ADAPTER_MANIFEST: JSON.stringify(sidecar.adapterManifest ?? []),
    },
  };
}
