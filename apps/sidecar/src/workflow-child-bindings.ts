// Composition edge for the workflow child.
//
// Closes the child factory over the Node storage runtime and the grant cap,
// and re-exports the substrate-config key list the binary forwards. The
// binary imports this module and the workflow-host child entry.

import { mkdir } from "node:fs/promises";

import {
  collectDeclaredCredentialConsumers,
  collectDeclaredResources,
  filterGrantsToDeclaredResources,
} from "@intx/workflow-deploy/child-grants";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import {
  SIDECAR_SUBSTRATE_CONFIG_KEYS,
  createSidecarSubstrateFactory,
  removeTree,
} from "@intx/workflow-host/child";

export { SIDECAR_SUBSTRATE_CONFIG_KEYS };

export const createSubstrate = createSidecarSubstrateFactory({
  runtime: createNodeStorageRuntime(),
  prepareWorkspace: async (workdir) => {
    await mkdir(workdir, { recursive: true });
  },
  removeHostTree: removeTree,
  collectDeclaredResources,
  collectDeclaredCredentialConsumers,
  filterGrantsToDeclaredResources,
});
