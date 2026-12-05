import { mkdir } from "node:fs/promises";

import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

import { removeTree } from "../deploy/remove-tree";
import type { SubstrateFactory } from "./boot-child";
import { createSidecarSubstrateFactory } from "./substrate-factory";

/** The sidecar child's substrate factory over the Node filesystem. */
export function createNodeSidecarSubstrateFactory(): SubstrateFactory {
  return createSidecarSubstrateFactory({
    runtime: createNodeStorageRuntime(),
    hostWorkspaces: {
      prepare: async (workdir) => {
        await mkdir(workdir, { recursive: true });
      },
      remove: removeTree,
    },
  });
}
