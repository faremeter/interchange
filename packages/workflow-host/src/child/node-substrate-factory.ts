import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

import type { SubstrateFactory } from "./boot-child";
import { createSidecarSubstrateFactory } from "./substrate-factory";

/** The sidecar child's substrate factory over the Node filesystem. */
export function createNodeSidecarSubstrateFactory(): SubstrateFactory {
  return createSidecarSubstrateFactory({ runtime: createNodeStorageRuntime() });
}
