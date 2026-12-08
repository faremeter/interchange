import { describe, test, expect, afterEach } from "bun:test";
import fs from "node:fs/promises";
import path from "node:path";
import os from "node:os";
import { derivePublicKeyBytes, generateKeyPair } from "@intx/crypto";
import type { KeyPair } from "@intx/types/key-pair";
import {
  createNodeStorageRuntime,
  syncPathDurable,
  writeFileSynced,
} from "@intx/storage-isogit/node";

import { createAgentKeyStore } from "./agent-key-store";

const tempDirs: string[] = [];

async function tempDir(): Promise<string> {
  const d = await fs.mkdtemp(path.join(os.tmpdir(), "agent-key-store-test-"));
  tempDirs.push(d);
  return d;
}

afterEach(async () => {
  const dirs = tempDirs.splice(0);
  await Promise.all(
    dirs.map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

function makeKeyPair(seed: number): KeyPair {
  const privateKey = new Uint8Array(32);
  const publicKey = new Uint8Array(32);
  for (let i = 0; i < 32; i++) {
    privateKey[i] = (seed + i) & 0xff;
    publicKey[i] = (seed * 2 + i) & 0xff;
  }
  return { privateKey, publicKey };
}

// The public half `makeKeyPair` pairs with a private key it made.
function derivePublicKey(privateKey: Uint8Array): Promise<Uint8Array> {
  return Promise.resolve(makeKeyPair(privateKey[0] ?? 0).publicKey);
}

describe("AgentKeyStore — load-or-generate", () => {
  test("first call mints and persists a new keypair", async () => {
    const dataDir = await tempDir();
    let calls = 0;
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair: async () => {
        calls++;
        return makeKeyPair(7);
      },
      derivePublicKey,
    });

    const result = await store.loadOrGenerateKey("agent@local");
    expect(result.isNew).toBe(true);
    expect(calls).toBe(1);
    expect(result.keyPair.privateKey).toEqual(makeKeyPair(7).privateKey);

    const privPath = path.join(dataDir, "agent_at_local", "keys", "id_ed25519");
    const onDisk = await fs.readFile(privPath);
    expect(onDisk.length).toBe(32);
  });

  test("writes the private key readable only by its owner", async () => {
    const dataDir = await tempDir();
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair: async () => makeKeyPair(9),
      derivePublicKey,
    });

    await store.loadOrGenerateKey("agent@local");

    const privPath = path.join(dataDir, "agent_at_local", "keys", "id_ed25519");
    expect((await fs.stat(privPath)).mode & 0o777).toBe(0o600);
  });

  test("syncs a new pair and the directories holding it before returning it", async () => {
    const dataDir = await tempDir();
    const synced: string[] = [];
    const node = createNodeStorageRuntime();
    const store = createAgentKeyStore({
      runtime: {
        ...node,
        writeFileDurable: async (target, data, options) => {
          await writeFileSynced(target, data, options);
          synced.push(target);
        },
        sync: async (target) => {
          await syncPathDurable(target);
          synced.push(target);
        },
      },
      dataDir,
      generateKeyPair: async () => makeKeyPair(3),
      derivePublicKey,
    });

    await store.loadOrGenerateKey("agent@local");

    const agentDir = path.join(dataDir, "agent_at_local");
    const keysDir = path.join(agentDir, "keys");
    const privPath = path.join(keysDir, "id_ed25519");
    const privAt = synced.findIndex((p) => p.startsWith(`${privPath}.tmp.`));
    const pubAt = synced.findIndex((p) => p.startsWith(`${privPath}.pub.tmp.`));
    // The private key is durable before the public one, whose presence
    // marks a whole pair, and the directories holding the keys go last.
    expect(privAt).toBeGreaterThanOrEqual(0);
    expect(synced.indexOf(keysDir)).toBeGreaterThan(privAt);
    expect(pubAt).toBeGreaterThan(synced.indexOf(keysDir));
    expect(synced.lastIndexOf(keysDir)).toBeGreaterThan(pubAt);
    expect(synced.slice(-2)).toEqual([agentDir, dataDir]);
  });

  test("a new pair whose directory cannot be synced is not returned", async () => {
    const dataDir = await tempDir();
    const node = createNodeStorageRuntime();
    const store = createAgentKeyStore({
      runtime: {
        ...node,
        sync: async (target) => {
          if (target === dataDir) throw new Error("sync failed");
          await syncPathDurable(target);
        },
      },
      dataDir,
      generateKeyPair: async () => makeKeyPair(4),
      derivePublicKey,
    });

    await expect(store.loadOrGenerateKey("agent@local")).rejects.toThrow(
      "sync failed",
    );
  });

  test("syncs a pair it finds before returning it", async () => {
    const dataDir = await tempDir();
    let failSync = true;
    const synced: string[] = [];
    const node = createNodeStorageRuntime();
    const store = createAgentKeyStore({
      runtime: {
        ...node,
        sync: async (target) => {
          if (failSync && target === dataDir) throw new Error("sync failed");
          await syncPathDurable(target);
          synced.push(target);
        },
      },
      dataDir,
      generateKeyPair: async () => makeKeyPair(5),
      derivePublicKey,
    });
    await expect(store.loadOrGenerateKey("agent@local")).rejects.toThrow(
      "sync failed",
    );
    failSync = false;
    synced.length = 0;

    const found = await store.loadOrGenerateKey("agent@local");

    expect(found.isNew).toBe(false);
    const agentDir = path.join(dataDir, "agent_at_local");
    const keysDir = path.join(agentDir, "keys");
    expect(synced).toEqual(
      expect.arrayContaining([
        path.join(keysDir, "id_ed25519"),
        path.join(keysDir, "id_ed25519.pub"),
        keysDir,
        agentDir,
        dataDir,
      ]),
    );
  });

  test("second call loads the persisted keypair without regenerating", async () => {
    const dataDir = await tempDir();
    let calls = 0;
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair: async () => {
        calls++;
        return makeKeyPair(42);
      },
      derivePublicKey,
    });

    const first = await store.loadOrGenerateKey("agent@local");
    const second = await store.loadOrGenerateKey("agent@local");

    expect(first.isNew).toBe(true);
    expect(second.isNew).toBe(false);
    expect(calls).toBe(1);
    expect(second.keyPair.publicKey).toEqual(first.keyPair.publicKey);
    expect(second.keyPair.privateKey).toEqual(first.keyPair.privateKey);
  });

  test("a public key with no private key is a corrupt pair", async () => {
    const dataDir = await tempDir();
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair: async () => makeKeyPair(1),
      derivePublicKey,
    });
    await store.loadOrGenerateKey("agent@local");

    await fs.rm(path.join(dataDir, "agent_at_local", "keys", "id_ed25519"));

    await expect(store.loadOrGenerateKey("agent@local")).rejects.toThrow(
      /Corrupt key pair for "agent@local": private key file is missing/,
    );
  });

  test("a mint whose private key failed to land is retried with a new pair", async () => {
    const dataDir = await tempDir();
    const keysDir = path.join(dataDir, "agent_at_local", "keys");
    let fail = true;
    let seed = 10;
    const node = createNodeStorageRuntime();
    const store = createAgentKeyStore({
      runtime: {
        ...node,
        writeFileDurable: async (target, data, options) => {
          await writeFileSynced(target, data, options);
          if (fail && target.startsWith(`${keysDir}/id_ed25519.tmp.`)) {
            throw new Error("sync failed");
          }
        },
      },
      dataDir,
      generateKeyPair: async () => makeKeyPair((seed += 1)),
      derivePublicKey,
    });
    await expect(store.loadOrGenerateKey("agent@local")).rejects.toThrow(
      "sync failed",
    );
    fail = false;

    const retried = await store.loadOrGenerateKey("agent@local");

    expect(retried).toEqual({ keyPair: makeKeyPair(12), isNew: true });
  });

  test("a private key whose public key is missing keeps its identity", async () => {
    const dataDir = await tempDir();
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair,
      derivePublicKey: derivePublicKeyBytes,
    });
    const minted = await store.loadOrGenerateKey("agent@local");
    const pubPath = path.join(
      dataDir,
      "agent_at_local",
      "keys",
      "id_ed25519.pub",
    );
    await fs.rm(pubPath);

    const found = await store.loadOrGenerateKey("agent@local");

    expect(found).toEqual({ keyPair: minted.keyPair, isNew: false });
    expect(minted.keyPair.publicKey).toEqual(
      new Uint8Array(await fs.readFile(pubPath)),
    );
  });

  test("a public key that does not match the seed is a corrupt pair", async () => {
    const dataDir = await tempDir();
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair,
      derivePublicKey: derivePublicKeyBytes,
    });
    await store.loadOrGenerateKey("agent@local");
    const pubPath = path.join(
      dataDir,
      "agent_at_local",
      "keys",
      "id_ed25519.pub",
    );
    await fs.writeFile(pubPath, (await generateKeyPair()).publicKey);

    await expect(store.loadOrGenerateKey("agent@local")).rejects.toThrow(
      /Corrupt key pair for "agent@local": public key at .* does not match the key derived from/,
    );
  });

  test("a private key that is not a seed names the agent and the file", async () => {
    const dataDir = await tempDir();
    const keysDir = path.join(dataDir, "agent_at_local", "keys");
    const privPath = path.join(keysDir, "id_ed25519");
    await fs.mkdir(keysDir, { recursive: true });
    await fs.writeFile(privPath, new Uint8Array(5));
    const store = createAgentKeyStore({
      runtime: createNodeStorageRuntime(),
      dataDir,
      generateKeyPair,
      derivePublicKey: derivePublicKeyBytes,
    });

    const error = await store
      .loadOrGenerateKey("agent@local")
      .catch((err: unknown) => err);

    expect(error).toBeInstanceOf(Error);
    expect(String(error)).toContain(
      `Corrupt key pair for "agent@local": private key at ${privPath} is not a valid seed`,
    );
    expect(error instanceof Error ? String(error.cause) : "").toContain(
      "must be 32 bytes",
    );
    await expect(fs.access(`${privPath}.pub`)).rejects.toThrow();
  });

  test("a private key whose public key is missing is synced before the public key is published", async () => {
    const dataDir = await tempDir();
    const node = createNodeStorageRuntime();
    const keysDir = path.join(dataDir, "agent_at_local", "keys");
    const privPath = path.join(keysDir, "id_ed25519");
    const pubPath = path.join(keysDir, "id_ed25519.pub");
    const steps: string[] = [];
    const store = createAgentKeyStore({
      runtime: {
        ...node,
        sync: async (target) => {
          if (target === privPath) steps.push("seed synced");
          if (target === keysDir) steps.push("keys directory synced");
          await syncPathDurable(target);
        },
        rename: async (from, to) => {
          if (to === pubPath) steps.push("public key published");
          await node.rename(from, to);
        },
      },
      dataDir,
      generateKeyPair,
      derivePublicKey: derivePublicKeyBytes,
    });
    await store.loadOrGenerateKey("agent@local");
    await fs.rm(pubPath);
    steps.length = 0;

    await store.loadOrGenerateKey("agent@local");

    // The public file marks a whole pair, so a power loss must not leave
    // it beside a seed storage never took.
    expect(steps.slice(0, 3)).toEqual([
      "seed synced",
      "keys directory synced",
      "public key published",
    ]);
  });
});
