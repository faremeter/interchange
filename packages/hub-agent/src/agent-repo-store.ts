// Per-agent on-disk directory layout.
//
// Owns the removal of an agent's directory. Key custody lives in
// AgentKeyStore alongside this store; both share the directory-layout
// helpers in agent-paths.

import { getLogger } from "@intx/log";
import {
  flushRuntime,
  normalizeRuntime,
  type StorageRuntime,
} from "@intx/storage-isogit";

import { agentDir } from "./agent-paths";

const logger = getLogger(["interchange", "hub-agent", "repo-store"]);

export type AgentRepoStore = {
  /**
   * Resolve the directory for an agent, as a path in the store's
   * runtime. Exposed for integration tests that need to assert against
   * disk state without depending on the (intentionally opaque) directory
   * naming scheme.
   */
  getAgentDir(address: string): string;
  remove(address: string): Promise<void>;
};

export function createAgentRepoStore(config: {
  /** Filesystem the agent directories live in. */
  runtime: StorageRuntime;
  dataDir: string;
}): AgentRepoStore {
  const { dataDir } = config;
  const runtime = normalizeRuntime(config.runtime);

  function getAgentDir(address: string): string {
    return agentDir(runtime.path, dataDir, address);
  }

  async function remove(address: string): Promise<void> {
    await runtime.fs.remove(getAgentDir(address), {
      recursive: true,
      force: true,
    });
    await runtime.syncRemovedPath(getAgentDir(address));
    await flushRuntime(runtime);
    logger.info`Deleted agent directory for ${address}`;
  }

  return {
    getAgentDir,
    remove,
  };
}
