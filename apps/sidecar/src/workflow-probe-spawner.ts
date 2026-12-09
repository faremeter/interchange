// The sidecar's probe child spawner: Bun-backed, over this package's
// `bin/workflow-probe-child`, with the OS handles of `childOsEnv` added to
// the executor's fresh env (no `process.env` spread).

import { fileURLToPath } from "node:url";

import { createBunProbeChildSpawner } from "@intx/workflow-host/bun";
import type { ProbeChildSpawner } from "@intx/workflow-host/probe";

import { childOsEnv } from "./child-os-env";

const spawnProbeChild = createBunProbeChildSpawner(
  fileURLToPath(import.meta.resolve("../bin/workflow-probe-child")),
);

export const defaultProbeChildSpawner: ProbeChildSpawner = ({ env }) =>
  spawnProbeChild({ env: { ...childOsEnv(process.env), ...env } });
