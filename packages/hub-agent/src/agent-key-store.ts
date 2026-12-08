// Per-agent Ed25519 key custody.
//
// Persists key pairs as raw 32-byte binary files on disk and produces
// them on demand. Keypair generation and public-key derivation are
// host-supplied so the package does not pin a particular crypto backend.

import {
  flushRuntime,
  normalizeRuntime,
  syncPath,
  type StorageRuntime,
} from "@intx/storage-isogit";
import type { KeyPair } from "@intx/types/key-pair";

import {
  agentDir,
  keysDir,
  privateKeyPath,
  publicKeyPath,
} from "./agent-paths";
import { loadOrMintKeyPair } from "./key-pair-files";

export type AgentKeyStoreDeps = {
  /** Filesystem the keys live in. */
  runtime: StorageRuntime;
  /**
   * A directory the host made durable, as `makeDurableRoot` does: a mint
   * syncs what it creates under it, not the entry that names it.
   */
  dataDir: string;
  generateKeyPair: () => Promise<KeyPair>;
  /** The public key a 32-byte private key seed signs for. */
  derivePublicKey: (privateKey: Uint8Array) => Promise<Uint8Array>;
};

export type AgentKeyStore = {
  /**
   * Load the existing keypair for an agent, or mint and persist a new
   * one. The `isNew` flag is true when the keypair was just generated.
   */
  loadOrGenerateKey(
    address: string,
  ): Promise<{ keyPair: KeyPair; isNew: boolean }>;
};

export function createAgentKeyStore(deps: AgentKeyStoreDeps): AgentKeyStore {
  const { dataDir, generateKeyPair, derivePublicKey } = deps;
  const runtime = normalizeRuntime(deps.runtime);
  const { path } = runtime;

  // The directories above an agent's keys directory that a mint creates.
  async function syncKeyAncestors(address: string): Promise<void> {
    await syncPath(runtime, agentDir(path, dataDir, address));
    await syncPath(runtime, dataDir);
  }

  async function loadOrGenerateKey(
    address: string,
  ): Promise<{ keyPair: KeyPair; isNew: boolean }> {
    const result = await loadOrMintKeyPair({
      runtime: deps.runtime,
      dir: keysDir(path, dataDir, address),
      privateKeyPath: privateKeyPath(path, dataDir, address),
      publicKeyPath: publicKeyPath(path, dataDir, address),
      label: `"${address}"`,
      generateKeyPair,
      derivePublicKey,
    });
    await syncKeyAncestors(address);
    await flushRuntime(runtime);
    return result;
  }

  return {
    loadOrGenerateKey,
  };
}
