# @intx/harness

Composition layer over `@intx/agent` that adds the mail-transport
surface: INBOX watch, connector router, connector-reply outbound
forwarding, and connector-state persistence layered on top of the
agent's context store. The reactor is wrapped exactly once -- inside
`@intx/agent`'s `createAgent` -- and the harness composes around that.

Consumed by `@intx/workflow-host`, which builds the workflow-process
children that `apps/sidecar` runs, and by demo examples that need a
transport-bearing agent.

```ts
import {
  createDefaultDirectorRegistry,
  createStaticCredentialResolver,
  defineAgent,
  defineTool,
} from "@intx/agent";
import { permissiveAuthorize } from "@intx/agent/testing";
import { createHarness, defineMailTools } from "@intx/harness";
import { createIsogitStore } from "@intx/storage-isogit/node";

const mailFactory = defineMailTools(
  () => ({
    definitions: myMailTools.definitions,
    run: (call, signal) => myMailTools.run(call, signal),
  }),
  myMailTools.definitions.map((def) => ({ name: def.name })),
);

const posixFactory = defineTool({
  id: "@my-org/agent/posix",
  definitions: myPosixTools.definitions.map((def) => ({ name: def.name })),
  factory: () => ({
    definitions: myPosixTools.definitions,
    run: (call, signal) => myPosixTools.run(call, signal),
  }),
});

const def = defineAgent({
  id: "agent@tenant.interchange.network",
  systemPrompt,
  tools: [mailFactory, posixFactory],
  capabilities: [],
  inference: { sources: [{ provider: source.provider, model: source.model }] },
});

const harness = await createHarness(def, {
  sources: [source],
  defaultSource: source.id,
  storage: await createIsogitStore(workdir),
  workdir,
  authorize: permissiveAuthorize(),
  directors: createDefaultDirectorRegistry(),
  // The source names its secret by `credentialId`; this resolver
  // supplies the key at inference time.
  readCurrentMaterial: createStaticCredentialResolver({
    [source.credentialId]: apiKey,
  }),
  transport,
  address: "agent@tenant.interchange.network",
});

// Subscribe to events via harness.stream(); compose with your own
// downstream observability sink.
for await (const event of harness.stream()) {
  // ...
}

await harness.close();
```

The narrowed `Harness` surface is `close()`, `setSource(source)`,
`stream()`, and `blobReader`. Mail reaches the agent only through the
INBOX. Tool composition flows through `defineMailTools` and
`defineTool` from `@intx/agent`; the agent's own `resolveTools`
aggregates definitions and dispatches calls.

## Other exports

The package root also exports the pieces `@intx/workflow-host` uses to
wire a workflow step. They work without `createHarness`.

- `createConnectorRouter`, `sendConnectorReply`,
  `NoActiveConnectorThreadError`, `TurnAnswersNoMailError` -- the
  connector router, which decides whether an inbound message starts
  the agent's connector thread, continues it, or passes through, and
  the drain that sends a connector reply and reports its
  `ReplySettlement`.
- `createHarnessRuntimeCapabilities` -- builds the
  `RuntimeCapabilities` that tool packages consume (`mail.transport`
  and `mail.signer`) from a transport and a signer.
- `createCredentialProviderRegistry`, `createHttpCredentialProvider`,
  `builtinCredentialProviders` -- the registry of credential provider
  plug-ins, and the built-in HTTP bearer provider. The HTTP provider
  pins the request origin and does not follow redirects.
- `createCredentialCapability`, `reconcileDeclaredCredentials` -- the
  consumer-gated `credentials` capability for one consumer, and the
  launch-time check that every declared credential handle has a
  binding.
- `buildCredentialCapabilities`, `buildConsumerCredentialCapability`
  -- build the credential capabilities for a step's tool factories, or
  for one consumer identity.
- `createActionCredentialsFactory` -- builds the credential capability
  for a workflow action handler, once per invocation.
- `createInferenceCredentialResolver` -- resolves an inference
  credential's current secret by `credentialId`, and fails closed when
  the credential is absent.
