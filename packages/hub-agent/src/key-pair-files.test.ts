import { afterEach, describe, expect, test } from "bun:test";
import fs from "node:fs/promises";
import os from "node:os";
import path from "node:path";
import { derivePublicKeyBytes, generateKeyPair } from "@intx/crypto";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

import { loadOrMintKeyPair, type KeyPairFiles } from "./key-pair-files";

const tempDirs: string[] = [];

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

async function filesIn(
  overrides: Partial<KeyPairFiles> = {},
): Promise<KeyPairFiles> {
  const root = await fs.mkdtemp(path.join(os.tmpdir(), "key-pair-files-"));
  tempDirs.push(root);
  const dir = path.join(root, "keys");
  return {
    runtime: createNodeStorageRuntime(),
    dir,
    privateKeyPath: path.join(dir, "private"),
    publicKeyPath: path.join(dir, "public"),
    label: "the test key",
    generateKeyPair,
    derivePublicKey: derivePublicKeyBytes,
    ...overrides,
  };
}

describe("loadOrMintKeyPair", () => {
  test("mints a pair, then loads the same pair", async () => {
    const files = await filesIn();

    const minted = await loadOrMintKeyPair(files);
    const loaded = await loadOrMintKeyPair(files);

    expect(minted.isNew).toBe(true);
    expect(loaded).toEqual({ keyPair: minted.keyPair, isNew: false });
    expect(minted.keyPair.publicKey).toEqual(
      new Uint8Array(await fs.readFile(files.publicKeyPath)),
    );
  });

  test("writes the private key readable only by its owner", async () => {
    const files = await filesIn();

    await loadOrMintKeyPair(files);

    const mode = (await fs.stat(files.privateKeyPath)).mode & 0o777;
    expect(mode).toBe(0o600);
  });

  test("completes a pair whose public key is missing", async () => {
    const files = await filesIn();
    const minted = await loadOrMintKeyPair(files);
    await fs.rm(files.publicKeyPath);

    const completed = await loadOrMintKeyPair(files);

    expect(completed).toEqual({ keyPair: minted.keyPair, isNew: false });
    expect(minted.keyPair.publicKey).toEqual(
      new Uint8Array(await fs.readFile(files.publicKeyPath)),
    );
  });

  test("loads a pair when the deriver returns a Buffer", async () => {
    const files = await filesIn({
      derivePublicKey: async (seed) =>
        Buffer.from(await derivePublicKeyBytes(seed)),
    });
    const minted = await loadOrMintKeyPair(files);

    const loaded = await loadOrMintKeyPair(files);

    expect(loaded).toEqual({ keyPair: minted.keyPair, isNew: false });
  });

  test("rejects a public key with no private key", async () => {
    const files = await filesIn();
    await loadOrMintKeyPair(files);
    await fs.rm(files.privateKeyPath);

    await expect(loadOrMintKeyPair(files)).rejects.toThrow(
      "Corrupt key pair for the test key: private key file is missing",
    );
  });

  test("rejects a public key that does not match the seed", async () => {
    const files = await filesIn();
    await loadOrMintKeyPair(files);
    const other = await generateKeyPair();
    await fs.writeFile(files.publicKeyPath, other.publicKey);

    await expect(loadOrMintKeyPair(files)).rejects.toThrow(
      `Corrupt key pair for the test key: public key at ${files.publicKeyPath} does not match the key derived from ${files.privateKeyPath}`,
    );
  });

  test("rejects a private key that is not a seed, even with a public key", async () => {
    const files = await filesIn();
    await loadOrMintKeyPair(files);
    await fs.writeFile(files.privateKeyPath, new Uint8Array(5));

    const error = await loadOrMintKeyPair(files).catch((err: unknown) => err);

    expect(String(error)).toContain(
      `Corrupt key pair for the test key: private key at ${files.privateKeyPath} is not a valid seed`,
    );
    expect(error instanceof Error ? String(error.cause) : "").toContain(
      "must be 32 bytes",
    );
  });

  test("ends every corrupt-pair error with the recovery hint", async () => {
    const files = await filesIn({ recoveryHint: "remove the keys to reset" });
    await loadOrMintKeyPair(files);
    await fs.rm(files.privateKeyPath);

    await expect(loadOrMintKeyPair(files)).rejects.toThrow(
      "private key file is missing; remove the keys to reset",
    );
  });
});
