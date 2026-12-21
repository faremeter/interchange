# @intx/inference

Provider-agnostic inference runtime. Adapters for Anthropic,
OpenAI and OpenAI-compatible relays (including OpenCode Zen), the
OpenAI Responses API, and Google GenAI; SSE parsing; retry and
error classification; message transforms; and the reactor harness
that drives a turn from prompt to settled tool calls.

Consumed by `@intx/agent`, which composes the reactor with tool
runners and directors.

The provider adapters live on `@intx/inference/providers`, not on the
package root. That entry exports each adapter factory
(`createAnthropicAdapter`, `createOpenAIAdapter`,
`createOpenAIResponsesAdapter`, `createGoogleGenAIAdapter`) and its
quirks schema. It also exports `createBuiltinRegistry`, which resolves
the built-in providers; `createDefaultDependencies`, which binds
`globalThis.fetch` and the production scheduler to that registry; and
`loadAdapterRegistry`, which merges custom adapters from an
`AdapterManifest` over the built-in ones.
`@intx/inference/default-director` exports the default director without
the rest of the package root.

Hosts that only load adapter configuration can import `loadAdapterFactories`
from `@intx/inference/manifest` without loading the reactor and inference
assembly. The `AdapterManifest` schema lives in `@intx/types/adapter-manifest`.

```ts
import { createReactorAssembly, createDefaultDirector } from "@intx/inference";
import { createDefaultDependencies } from "@intx/inference/providers";

const director = createDefaultDirector(
  systemPrompt,
  toolDefinitions, // ToolDefinition[] — the tool surface advertised to the model
  policy,
);

const assembly = createReactorAssembly({
  sessionId,
  director,
  source, // InferenceSource: id, provider, model, credentialId, baseURL
  readMaterial, // CredentialMaterialResolver — credentialId to secret
  toolRunner, // ToolRunner — dispatches the tool calls the director emits
  contextStore,
  onEvent: (event) => {
    // event: ReactorEmittedEvent — persist or forward
  },
  deps: createDefaultDependencies(), // fetch and the adapter registry
});

assembly.reactor.start();
```

Provider selection is driven by `source.provider`; the assembly
resolves the matching adapter internally. `ReactorAssemblyConfig`
in `src/assembly.ts` documents the optional fields (`authorize`,
transforms, compactors, correlation, gate timeouts).

The package is the lower half of the agent stack: it knows how to
talk to model providers, how to drive a multi-turn exchange to
completion, and how to compose extensions (gates,
correlation, authz) into the reactor pipeline. The higher-level
agent surface — config validation and tool runners — lives in
`@intx/agent`. `@intx/harness` adds the runtime capabilities and the
mail transport over `@intx/agent`.
