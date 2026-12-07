// Per-agent Ed25519 key custody.
//
// Persists key pairs as raw 32-byte binary files on disk and produces
// them on demand. Keypair generation and public-key derivation are
// host-supplied so the package does not pin a particular crypto backend.

import {
  flushRuntime,
  normalizeRuntime,
  syncPath,
  writeFileAtomicDurable,
  type StorageRuntime,
  type StorageFileSystem,
} from "@intx/storage-isogit";
import { hasCode } from "@intx/types/has-code";
import type { KeyPair } from "@intx/types/key-pair";

import {
  agentDir,
  keysDir,
  privateKeyPath,
  publicKeyPath,
} from "./agent-paths";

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
  const { fs, path } = runtime;

  async function loadKeyFromDisk(address: string): Promise<KeyPair | null> {
    const privPath = privateKeyPath(path, dataDir, address);
    const pubPath = publicKeyPath(path, dataDir, address);

    const [privExists, pubExists] = await Promise.all([
      fileExists(fs, privPath),
      fileExists(fs, pubPath),
    ]);

    if (pubExists && !privExists) {
      throw new Error(
        `Corrupt key pair for "${address}": private key file is missing`,
      );
    }
    if (privExists && !pubExists) {
      // The public half follows from the seed, so the pair is completed
      // rather than replaced: whether a mint never wrote it or a registered
      // pair lost it, the seed is this agent's identity.
      const privateKey = new Uint8Array(await fs.readFile(privPath));
      let publicKey: Uint8Array;
      try {
        publicKey = await derivePublicKey(privateKey);
      } catch (cause) {
        throw new Error(
          `Corrupt key pair for "${address}": private key at ${privPath} is not a valid seed`,
          { cause },
        );
      }
      // The public file marks a whole pair, so the seed it completes is
      // made durable first, with the directory entry that names it.
      await syncPath(runtime, privPath);
      await syncPath(runtime, keysDir(path, dataDir, address));
      await flushRuntime(runtime);
      await writeFileAtomicDurable(runtime, pubPath, publicKey, {
        mode: 0o644,
      });
      return { privateKey, publicKey };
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

  // The directories above an agent's keys directory that a mint creates.
  async function syncKeyAncestors(address: string): Promise<void> {
    await syncPath(runtime, agentDir(path, dataDir, address));
    await syncPath(runtime, dataDir);
  }

  async function loadOrGenerateKey(
    address: string,
  ): Promise<{ keyPair: KeyPair; isNew: boolean }> {
    const fromDisk = await loadKeyFromDisk(address);
    if (fromDisk !== null) {
      // A mint whose sync failed still leaves its pair here, and the caller
      // may register a found key with the Hub, so it is synced first.
      await syncPath(runtime, privateKeyPath(path, dataDir, address));
      await syncPath(runtime, publicKeyPath(path, dataDir, address));
      await syncPath(runtime, keysDir(path, dataDir, address));
      await syncKeyAncestors(address);
      await flushRuntime(runtime);
      return { keyPair: fromDisk, isNew: false };
    }

    const keyPair = await generateKeyPair();
    const agentKeysDir = keysDir(path, dataDir, address);
    await fs.mkdir(agentKeysDir, { recursive: true });
    // The caller registers a new key with the Hub, so the pair must survive
    // a power loss before it is returned: each file is replaced atomically
    // and synced, and so are the directories created to hold them. The
    // public file goes last, so a pair is whole once it is there.
    await writeFileAtomicDurable(
      runtime,
      privateKeyPath(path, dataDir, address),
      keyPair.privateKey,
      { mode: 0o600 },
    );
    await writeFileAtomicDurable(
      runtime,
      publicKeyPath(path, dataDir, address),
      keyPair.publicKey,
      { mode: 0o644 },
    );
    await syncKeyAncestors(address);
    await flushRuntime(runtime);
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
