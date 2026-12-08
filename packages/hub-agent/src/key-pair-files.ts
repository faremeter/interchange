// Load-or-mint for an Ed25519 key pair kept as two raw 32-byte files.
//
// The seed in the private file is the identity; the public file marks a
// whole pair and must match the key the seed derives. Key generation and
// public-key derivation are host-supplied so the package does not pin a
// particular crypto backend.

import {
  pathExists,
  syncPath,
  flushRuntime,
  writeFileAtomicDurable,
  normalizeRuntime,
  type StorageRuntime,
} from "@intx/storage-isogit";
import { deepStrictEqual } from "@intx/types/deep-equal";
import type { KeyPair } from "@intx/types/key-pair";

export type KeyPairFiles = {
  /** Filesystem the files live in. */
  runtime: StorageRuntime;
  /** The directory that holds both files. A mint creates it. */
  dir: string;
  privateKeyPath: string;
  publicKeyPath: string;
  /** Names the pair in errors, after "Corrupt key pair for ". */
  label: string;
  /** Appended to every corrupt-pair error, to tell an operator what to do. */
  recoveryHint?: string;
  generateKeyPair: () => Promise<KeyPair>;
  /** The public key a 32-byte private key seed signs for. */
  derivePublicKey: (privateKey: Uint8Array) => Promise<Uint8Array>;
};

/**
 * Load the pair at `files`, or mint and persist a new one. `isNew` is true
 * when the pair was just generated.
 *
 * The files and `dir` are synced before this resolves. The directories
 * above `dir` are not: the caller syncs the ones a mint can create, then
 * flushes the runtime.
 */
export async function loadOrMintKeyPair(
  files: KeyPairFiles,
): Promise<{ keyPair: KeyPair; isNew: boolean }> {
  const { dir, privateKeyPath, publicKeyPath } = files;
  const runtime = normalizeRuntime(files.runtime);
  const { fs } = runtime;

  function corrupt(detail: string, cause?: unknown): Error {
    const hint =
      files.recoveryHint === undefined ? "" : `; ${files.recoveryHint}`;
    return new Error(
      `Corrupt key pair for ${files.label}: ${detail}${hint}`,
      cause === undefined ? undefined : { cause },
    );
  }

  const [privExists, pubExists] = await Promise.all([
    pathExists(runtime, privateKeyPath),
    pathExists(runtime, publicKeyPath),
  ]);
  if (pubExists && !privExists) {
    throw corrupt("private key file is missing");
  }

  if (privExists) {
    const privateKey = new Uint8Array(await fs.readFile(privateKeyPath));
    let publicKey: Uint8Array;
    try {
      // A plain copy, so the comparison below sees bytes, not the
      // deriver's array subclass (a Node `Buffer`, for one).
      publicKey = new Uint8Array(await files.derivePublicKey(privateKey));
    } catch (cause) {
      throw corrupt(
        `private key at ${privateKeyPath} is not a valid seed`,
        cause,
      );
    }

    if (!pubExists) {
      // The public half follows from the seed, so the pair is completed
      // rather than replaced: whether a mint never wrote it or a registered
      // pair lost it, the seed is the identity. The public file marks a
      // whole pair, so the seed it completes is made durable first, with
      // the directory entry that names it.
      await syncPath(runtime, privateKeyPath);
      await syncPath(runtime, dir);
      await flushRuntime(runtime);
      await writeFileAtomicDurable(runtime, publicKeyPath, publicKey, {
        mode: 0o644,
      });
      return { keyPair: { privateKey, publicKey }, isNew: false };
    }

    // A stored public key the seed does not derive would be advertised
    // while every signature made with the seed fails to verify.
    const stored = new Uint8Array(await fs.readFile(publicKeyPath));
    if (!deepStrictEqual(stored, publicKey)) {
      throw corrupt(
        `public key at ${publicKeyPath} does not match the key derived from ${privateKeyPath}`,
      );
    }
    // A mint whose sync failed still leaves its pair here, and the caller
    // may register a found key, so it is synced first.
    await syncPath(runtime, privateKeyPath);
    await syncPath(runtime, publicKeyPath);
    await syncPath(runtime, dir);
    return { keyPair: { privateKey, publicKey }, isNew: false };
  }

  const keyPair = await files.generateKeyPair();
  await fs.mkdir(dir, { recursive: true });
  // The caller may register a new key, so the pair must survive a power
  // loss before it is returned: each file is replaced atomically and
  // synced. The public file goes last, so a pair is whole once it is there.
  await writeFileAtomicDurable(runtime, privateKeyPath, keyPair.privateKey, {
    mode: 0o600,
  });
  await writeFileAtomicDurable(runtime, publicKeyPath, keyPair.publicKey, {
    mode: 0o644,
  });
  return { keyPair, isNew: true };
}
