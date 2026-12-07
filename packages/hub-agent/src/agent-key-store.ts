// Per-agent Ed25519 key custody.
//
// Persists key pairs as raw 32-byte binary files on disk and produces
// them on demand. Keypair generation is host-supplied so the package does
// not pin a particular crypto backend.

import {
  normalizeRuntime,
  type StorageRuntime,
  type StorageFileSystem,
} from "@intx/storage-isogit";
import { hasCode } from "@intx/types/has-code";
import type { KeyPair } from "@intx/types/key-pair";

import { keysDir, privateKeyPath, publicKeyPath } from "./agent-paths";

export type AgentKeyStoreDeps = {
  /** Filesystem the keys live in. */
  runtime: StorageRuntime;
  dataDir: string;
  generateKeyPair: () => Promise<KeyPair>;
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
  const { dataDir, generateKeyPair } = deps;
  const { fs, path } = normalizeRuntime(deps.runtime);

  async function loadKeyFromDisk(address: string): Promise<KeyPair | null> {
    const privPath = privateKeyPath(path, dataDir, address);
    const pubPath = publicKeyPath(path, dataDir, address);

    const [privExists, pubExists] = await Promise.all([
      fileExists(fs, privPath),
      fileExists(fs, pubPath),
    ]);

    if (privExists !== pubExists) {
      const missing = privExists ? "public" : "private";
      throw new Error(
        `Corrupt key pair for "${address}": ${missing} key file is missing`,
      );
    }

    if (!privExists) return null;

    const [privateKey, publicKey] = await Promise.all([
      fs.readFile(privPath),
      fs.readFile(pubPath),
    ]);
    const keyPair: KeyPair = {
      privateKey: new Uint8Array(privateKey),
      publicKey: new Uint8Array(publicKey),
    };
    return keyPair;
  }

  async function loadOrGenerateKey(
    address: string,
  ): Promise<{ keyPair: KeyPair; isNew: boolean }> {
    const fromDisk = await loadKeyFromDisk(address);
    if (fromDisk !== null) return { keyPair: fromDisk, isNew: false };

    const keyPair = await generateKeyPair();
    await fs.mkdir(keysDir(path, dataDir, address), { recursive: true });
    await Promise.all([
      fs.writeFile(privateKeyPath(path, dataDir, address), keyPair.privateKey, {
        mode: 0o600,
      }),
      fs.writeFile(publicKeyPath(path, dataDir, address), keyPair.publicKey),
    ]);
    return { keyPair, isNew: true };
  }

  return {
    loadOrGenerateKey,
  };
}

async function fileExists(
  fs: StorageFileSystem,
  filePath: string,
): Promise<boolean> {
  try {
    await fs.access(filePath);
    return true;
  } catch (err: unknown) {
    if (hasCode(err) && err.code === "ENOENT") return false;
    // Any other failure mode (EACCES, EBUSY, EIO, …) must surface so a
    // restart does not silently mint a fresh key over an existing one
    // when the existence check is denied or transiently failing.
    throw err;
  }
}
