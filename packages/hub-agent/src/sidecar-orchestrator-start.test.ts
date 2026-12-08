// `start` restores the host's workflow runtime and only then opens the hub
// connection, so each restored deployment is registered before the Hub can
// route to it. These tests check this without waiting on a clock: `start`
// connects only after the restore and settles only after it, a failing
// restore fails `start`, and a `close` during the restore keeps `start` from
// connecting.

import { afterAll, describe, expect, test } from "bun:test";
import { promises as fs } from "node:fs";
import os from "node:os";
import path from "node:path";
import { createInMemoryTransport } from "@intx/mail-memory";
import { derivePublicKeyBytes, generateKeyPair } from "@intx/crypto";
import { DEFAULT_SIDECAR_CAPACITY } from "@intx/types/sidecar";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

import { createSenderKeyCache } from "./sender-key-cache";
import {
  createSidecarOrchestrator,
  type HostedWorkflowRuntime,
} from "./sidecar-orchestrator";

// Resolves on the next WebSocket upgrade the server sees.
let onUpgrade: () => void = () => undefined;
const server = Bun.serve({
  port: 0,
  fetch(req, srv) {
    onUpgrade();
    if (srv.upgrade(req)) return undefined;
    return new Response("upgrade required", { status: 400 });
  },
  websocket: { message: () => undefined },
});

const dirs: string[] = [];
afterAll(async () => {
  await server.stop(true);
  await Promise.all(
    dirs.map((d) => fs.rm(d, { recursive: true, force: true })),
  );
});

function runtimeWith(restore: () => Promise<void>): HostedWorkflowRuntime {
  return {
    deployRouter: {
      deploy: () => Promise.resolve({ publicKey: "aa".repeat(32) }),
    },
    applyWorkflowRunPack: () => Promise.resolve(),
    mailInboundRouter: { tryRoute: () => Promise.resolve() },
    signalInboundRouter: { tryRoute: () => Promise.resolve(false) },
    drainInboundRouter: { tryRoute: () => Promise.resolve(false) },
    grantsInboundRouter: { tryRoute: () => Promise.resolve(false) },
    credentialsInboundRouter: { tryRoute: () => Promise.resolve(false) },
    getIncarnations: () => [],
    onWorkflowAddressesRoutable: () => undefined,
    onWorkflowAddressesUnroutable: () => undefined,
    restore,
  };
}

async function orchestratorWith(
  restore: () => Promise<void>,
  hubURL = `ws://localhost:${String(server.port)}/ws`,
) {
  const dataDir = await fs.mkdtemp(
    path.join(os.tmpdir(), "orchestrator-start-"),
  );
  dirs.push(dataDir);
  return createSidecarOrchestrator({
    runtime: createNodeStorageRuntime(),
    capacity: DEFAULT_SIDECAR_CAPACITY,
    hubURL,
    sidecarId: "sc-start-order",
    token: "test-token",
    dataDir,
    transport: createInMemoryTransport(),
    cryptoOps: { generateKeyPair, derivePublicKey: derivePublicKeyBytes },
    senderKeyCache: await createSenderKeyCache({
      runtime: createNodeStorageRuntime(),
      dataDir,
    }),
    createWorkflowRuntime: () => runtimeWith(restore),
  });
}

describe("createSidecarOrchestrator start", () => {
  test("settles only after the workflow runtime restores, and connects", async () => {
    let restored = false;
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const connected = new Promise<void>((resolve) => {
      onUpgrade = resolve;
    });
    const orchestrator = await orchestratorWith(async () => {
      await gate;
      restored = true;
    });

    const started = orchestrator.start().then(() => restored);
    release();

    expect(await started).toBe(true);
    await connected;
    orchestrator.close();
  });

  test("connects only after the workflow runtime restores", async () => {
    const events: string[] = [];
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const restoreDone = gate.then(() => {
      events.push("restored");
    });
    // `new URL` accepts the ftp: scheme, so the hub link builds, but the
    // WebSocket constructor rejects it synchronously. A `connect` that throws
    // in the turn it runs puts the rejection on the microtask queue in program
    // order relative to the restore.
    const orchestrator = await orchestratorWith(
      () => restoreDone,
      "ftp://localhost/ws",
    );

    const outcome = orchestrator.start().then(
      () => undefined,
      (err: unknown) => {
        events.push("rejected");
        return err;
      },
    );
    release();

    expect(await outcome).toBeInstanceOf(SyntaxError);
    await restoreDone;
    expect(events).toEqual(["restored", "rejected"]);
    orchestrator.close();
  });

  test("does not connect when closed while the restore runs", async () => {
    let entered: () => void = () => undefined;
    const restoring = new Promise<void>((resolve) => {
      entered = resolve;
    });
    let release: () => void = () => undefined;
    const gate = new Promise<void>((resolve) => {
      release = resolve;
    });
    const orchestrator = await orchestratorWith(async () => {
      entered();
      await gate;
    });

    const started = orchestrator.start();
    await restoring;
    orchestrator.close();
    release();

    // The hub link throws if it is connected after a close, so `start`
    // settling cleanly shows that it did not connect.
    await expect(started).resolves.toBeUndefined();
  });

  test("rejects when the workflow runtime's restore rejects", async () => {
    const orchestrator = await orchestratorWith(() =>
      Promise.reject(new Error("restore failed")),
    );

    await expect(orchestrator.start()).rejects.toThrow("restore failed");
    orchestrator.close();
  });
});
