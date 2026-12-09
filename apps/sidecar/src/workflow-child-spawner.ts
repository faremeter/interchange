// The sidecar's workflow child spawner: Bun-backed, over this package's
// `bin/workflow-child`.

import { fileURLToPath } from "node:url";

import type { SubprocessSpawner } from "@intx/workflow-host/spawn";
import { createBunSubprocessSpawner } from "@intx/workflow-host/bun";

const SIDECAR_WORKFLOW_CHILD_BINARY = fileURLToPath(
  import.meta.resolve("../bin/workflow-child"),
);

export const defaultSubprocessSpawner: SubprocessSpawner =
  createBunSubprocessSpawner(SIDECAR_WORKFLOW_CHILD_BINARY);
