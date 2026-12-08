import { derivePublicKeyBytes, generateKeyPair } from "@intx/crypto";
import { loadOrMintKeyPair } from "@intx/hub-agent";
import {
  flushRuntime,
  normalizeRuntime,
  syncPath,
  type StorageRuntime,
} from "@intx/storage-isogit";
import type { KeyPair } from "@intx/types/key-pair";

const SIGNING_DIR_NAME = ".sidecar-signing";

/**
 * Load the sidecar's Ed25519 signing keypair from its data dir, minting a
 * fresh one on first boot. The seed is the identity of the whole sidecar
 * process: the supervisor, the repository substrate and every workflow
 * child sign with it. A pair the seed cannot vouch for stops the boot.
 */
export async function loadOrMintSidecarKeypair(
  storage: StorageRuntime,
  dataDir: string,
): Promise<KeyPair> {
  const runtime = normalizeRuntime(storage);
  const signingDir = runtime.path.join(dataDir, SIGNING_DIR_NAME);
  const { keyPair } = await loadOrMintKeyPair({
    runtime: storage,
    dir: signingDir,
    privateKeyPath: runtime.path.join(signingDir, "ed25519.private"),
    publicKeyPath: runtime.path.join(signingDir, "ed25519.public"),
    label: "the sidecar signing key",
    recoveryHint: `restore the matching seed, or remove ${signingDir} to mint a fresh identity`,
    generateKeyPair,
    derivePublicKey: derivePublicKeyBytes,
  });
  // A mint creates the signing dir, so the entry that names it is synced.
  await syncPath(runtime, dataDir);
  await flushRuntime(runtime);
  return keyPair;
}
