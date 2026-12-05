import { describe, expect, test } from "bun:test";

import { createNodeStorageRuntime } from "@intx/storage-isogit/node";

import type { SubstrateFactoryEnv } from "./boot-child";
import {
  createSidecarSubstrateFactory,
  type RunSubstrateEnv,
  type SidecarBootSubstrateEnv,
} from "./substrate-factory";

const STOP_AFTER_DECODE = "stop after the signing key decode";

function substrateConfig(
  publicKey: string,
): SidecarBootSubstrateEnv & RunSubstrateEnv {
  return {
    SIDECAR_DATA_DIR: "/nonexistent",
    SIDECAR_SIGNING_PUBLIC_KEY: publicKey,
    SIDECAR_SIGNING_PRIVATE_KEY: "11".repeat(64),
    SIDECAR_ADAPTER_MANIFEST: "[]",
    WORKFLOW_RUN_REPO_ID: "run-repo",
    WORKFLOW_RUN_REF: "refs/heads/events",
    STEP_INFERENCE_SOURCES: "{}",
    WORKFLOW_BODY_SOURCES: "{}",
  };
}

// Runs the factory up to the bare store, which receives the decoded
// signing key and then stops the factory.
async function decodedPublicKey(publicKey: string): Promise<Uint8Array> {
  let received: Uint8Array | undefined;
  const factory = createSidecarSubstrateFactory({
    runtime: createNodeStorageRuntime(),
    hostWorkspaces: null,
    createBareRepoStore: ({ signingKey }) => {
      received = signingKey.publicKey;
      throw new Error(STOP_AFTER_DECODE);
    },
  });
  // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- the factory reads only substrateConfig before it builds the bare store
  const env = {
    substrateConfig: substrateConfig(publicKey),
  } as unknown as SubstrateFactoryEnv;
  await expect(factory(env)).rejects.toThrow(STOP_AFTER_DECODE);
  if (received === undefined) {
    throw new Error("the factory did not reach the bare store");
  }
  return received;
}

describe("sidecar substrate factory signing key", () => {
  test("decodes the hex signing key", async () => {
    expect(await decodedPublicKey("00ff".repeat(16))).toEqual(
      new Uint8Array(32).map((_, i) => (i % 2 === 0 ? 0x00 : 0xff)),
    );
  });

  // `Number.parseInt("0g", 16)` is 0, so a decoder built on it reads
  // this key as 32 zero bytes.
  test("rejects a key with a non-hex character in a byte pair", async () => {
    let reachedBareStore = false;
    const factory = createSidecarSubstrateFactory({
      runtime: createNodeStorageRuntime(),
      hostWorkspaces: null,
      createBareRepoStore: () => {
        reachedBareStore = true;
        throw new Error(STOP_AFTER_DECODE);
      },
    });
    // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- the factory reads only substrateConfig before it decodes the signing key
    const env = {
      substrateConfig: substrateConfig("0g".repeat(32)),
    } as unknown as SubstrateFactoryEnv;
    const rejection = factory(env);
    await expect(rejection).rejects.toThrow(
      "SIDECAR_SIGNING_PUBLIC_KEY is not valid hex",
    );
    await expect(rejection).rejects.toHaveProperty(
      "cause.message",
      "hexDecode: input contains non-hex characters",
    );
    expect(reachedBareStore).toBe(false);
  });
});
