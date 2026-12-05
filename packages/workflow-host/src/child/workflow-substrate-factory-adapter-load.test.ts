import { describe, test, expect } from "bun:test";
import { generateKeyPair } from "@intx/crypto";
import { hexEncode } from "@intx/types/hex";
import type { LastCycleSource } from "@intx/types/conversation";
import type { AdapterFactory, ProviderAdapter } from "@intx/inference";
import { loadAdapterRegistry } from "@intx/inference/providers";
import { createNodeStorageRuntime } from "@intx/storage-isogit/node";
import { defineAgent } from "@intx/agent";
import { defineWorkflow, step, unavailableMailSigner } from "@intx/workflow";

import { createStubRepoStore } from "../testing/stub-repo-store";
import { unusedWorkflowClosure } from "../testing/unused-closure";
import type { SubstrateFactoryEnv } from "./boot-child";
import {
  createSidecarSubstrateFactory,
  parseAdapterManifest,
} from "./substrate-factory";

// Failure-isolation hedge for the cross-process custom-adapter path:
// proves the child-side load path (parse the serialized manifest, then
// `loadAdapterRegistry` with an injected importer, then resolve) in
// isolation, so a red forked-child integration test points at the
// spawn/IPC plumbing rather than at adapter loading. No fixture module
// is loaded from disk -- the importer is injected.

function createStubAdapter(url: string): ProviderAdapter {
  return {
    buildRequest: () => ({ url, headers: {}, body: "" }),
    parseResponse: () => [],
    parseJSONResponse: () => [],
  };
}

function createSource(provider: string): LastCycleSource {
  return { sourceId: "src-1", provider, model: "test-model" };
}

describe("child-side adapter manifest load path", () => {
  test("parses a serialized manifest and resolves the custom adapter", async () => {
    const customAdapter = createStubAdapter("https://custom.invalid");
    const make: AdapterFactory = () => customAdapter;

    const manifest = parseAdapterManifest(
      JSON.stringify([
        { provider: "custom", specifier: "custom-pkg", export: "make" },
      ]),
    );
    const registry = await loadAdapterRegistry(manifest, {
      import: (specifier) => {
        expect(specifier).toBe("custom-pkg");
        return Promise.resolve({ make });
      },
    });

    expect(registry.resolve(createSource("custom"))).toBe(customAdapter);
    // Built-ins remain resolvable alongside the custom provider.
    expect(
      typeof registry.resolve(createSource("anthropic")).buildRequest,
    ).toBe("function");
  });

  test("an empty serialized manifest yields just the built-ins", async () => {
    const registry = await loadAdapterRegistry(parseAdapterManifest("[]"));

    expect(registry.has("anthropic")).toBe(true);
    expect(registry.has("custom")).toBe(false);
  });

  test("a malformed manifest fails loud naming the env key", () => {
    expect(() => parseAdapterManifest("{not json")).toThrow(
      /^sidecar workflow-child substrate config: SIDECAR_ADAPTER_MANIFEST is not valid JSON$/,
    );
    expect(() =>
      parseAdapterManifest(JSON.stringify([{ provider: 1 }])),
    ).toThrow(
      /^sidecar workflow-child substrate config: SIDECAR_ADAPTER_MANIFEST failed validation: /,
    );
  });

  test("a blank manifest is a serialization bug", () => {
    expect(() => parseAdapterManifest(" ")).toThrow(
      /^sidecar workflow-child substrate config: SIDECAR_ADAPTER_MANIFEST must be a serialized manifest$/,
    );
  });

  test("createSidecarSubstrateFactory uses the injected importAdapter instead of dynamic import()", async () => {
    const customAdapter = createStubAdapter("https://custom.invalid");
    const importedSpecifiers: string[] = [];
    const signingKey = await generateKeyPair();

    const factory = createSidecarSubstrateFactory({
      runtime: createNodeStorageRuntime(),
      hostWorkspaces: null,
      createBareRepoStore: ({ dataDir }) => createStubRepoStore(dataDir),
      importAdapter: (specifier) => {
        importedSpecifiers.push(specifier);
        return Promise.resolve({ make: () => customAdapter });
      },
    });

    const manifest = [
      { provider: "custom", specifier: "nonexistent://static", export: "make" },
    ];
    const bindings = await factory({
      spawn: {
        channelId: "ch-adapter-hook",
        hmacKey: new Uint8Array(32),
        hostPublicKey: new Uint8Array(32),
        anchorRunId: "dep-adapter-hook",
        definitionHash: "0".repeat(64),
        mailboxAddress: "run_adapter-hook@example.com",
        closureRef: "closure://test",
      },
      definition: defineWorkflow({
        id: "wf-adapter-hook",
        trigger: { type: "manual" },
        steps: {
          s: step({
            agent: defineAgent({
              id: "adapter-hook-agent",
              systemPrompt: "test",
              tools: [],
              capabilities: [],
              inference: { sources: [{ provider: "custom", model: "m" }] },
            }),
          }),
        },
      }),
      closure: unusedWorkflowClosure(),
      substrateConfig: {
        SIDECAR_DATA_DIR: "/virtual/sidecar",
        WORKFLOW_RUN_REPO_ID: "dep-adapter-hook",
        WORKFLOW_RUN_REF: "refs/heads/main",
        SIDECAR_SIGNING_PUBLIC_KEY: hexEncode(signingKey.publicKey),
        SIDECAR_SIGNING_PRIVATE_KEY: hexEncode(signingKey.privateKey),
        STEP_INFERENCE_SOURCES: "{}",
        WORKFLOW_BODY_SOURCES: "{}",
        SIDECAR_ADAPTER_MANIFEST: JSON.stringify(manifest),
      },
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- factory only holds the bridge references until a step runs
      substrateWriteBridge: {} as SubstrateFactoryEnv["substrateWriteBridge"],
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- factory only holds the bridge references until a step runs
      outboundMailBridge: {} as SubstrateFactoryEnv["outboundMailBridge"],
      mailSigner: unavailableMailSigner,
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- factory only holds the bridge references until a step runs
      mailboxMutationBridge: {} as SubstrateFactoryEnv["mailboxMutationBridge"],
      // eslint-disable-next-line @typescript-eslint/no-unsafe-type-assertion -- factory only holds the bridge references until a step runs
      mailboxCallBridge: {} as SubstrateFactoryEnv["mailboxCallBridge"],
      parkReleases: {
        wrap: (store) => store,
        beginRead: () => ({ leaveOutReleased: (parked) => [...parked] }),
      },
    });

    try {
      expect(importedSpecifiers).toEqual(["nonexistent://static"]);
    } finally {
      await bindings.stopScheduler();
    }
  });
});
