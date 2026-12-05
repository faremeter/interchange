# @intx/types

Foundational types for the Interchange monorepo. ArkType runtime
validators, API contract types, runtime interfaces, and sidecar
wire frames. Nearly every other package imports from here, which
makes this the canonical home for any shape that crosses a package
boundary.

Runtime validators expose their inferred TypeScript types so consumers can
validate at the boundary and trust the resulting value internally. Dedicated
helper entry points avoid loading unrelated schema collections.

## Surface

The package is split into several entry points so consumers only
pull in the shapes they need:

- `@intx/types` — domain validators and shared primitives: tenants,
  principals, roles, grants, agents, sessions, approvals, wallets,
  providers, oauth clients, credentials, offerings, the model catalog
  (models, model providers, offerings, and append-only pricing, plus
  the model-requirement and invoker-preference shapes and the model
  discovery view), observability, sidecar status enums (distinct from
  the wire frames under `@intx/types/sidecar` below), run addresses,
  hex and base64 helpers, and the `hasCode` error guard.
- `@intx/types/hex` — hexadecimal byte encoding and decoding.
- `@intx/types/deep-equal` — portable `deepStrictEqual` structural equality helper.
- `@intx/types/sri` — Web Crypto `sha512Integrity` subresource integrity helper.
- `@intx/types/posix-path` — pure POSIX path helpers (`normalize`,
  `resolve`, `join`, `relative`, `dirname`) for code that cannot import
  `node:path`.
- `@intx/types/message-id` — canonical Message-ID parsing and derivation.
- `@intx/types/credential-cipher` — credential cipher contracts and the
  authenticated-data helpers for sealed credentials and signing keys.
- `@intx/types/grants` — grant creation, update, and evaluation schemas,
  grant requirements, approval items, and effect/origin enums.
- `@intx/types/adapter-manifest` — the operator-declared custom inference
  adapter manifest schema and `parseAdapterManifestEnv`, the reader for
  `SIDECAR_ADAPTER_MANIFEST`.
- `@intx/types/authz` — grant rules, condition contexts, and
  authorization result shapes shared between `@intx/authz` and the
  hub, and the `<namespace>:<coord-type>:<id>` coordinate grammar
  (`CoordGrammar`, `defineCoordGrammar`, `coordResource`,
  `parseCoordResource`, `isValidCoordId`).
- `@intx/types/mail-accept` — the authored `MailAccept` schema, the
  `mail.accept` coordinate grammar and resource helpers, and the
  relational approval markers (`mailAcceptRelationToken`,
  `resolveMailAcceptRelations`).
- `@intx/types/mail-send` — the `mail.send` coordinate grammar and
  `mailSendResource`.
- `@intx/types/audit` — the `AuditAuthz`, `AuditRecord`, and
  `ErrorRecord` shapes for tool-authorization and error records, and the
  `AuditStore` interface that persists them.
- `@intx/types/content-type` — `detectResponseKind`, which classifies a
  response's `Headers` as an SSE stream or a JSON body.
- `@intx/types/key-pair` — the Ed25519 `KeyPair`, `CryptoProvider`, and
  `GenerateKeyPair`.
- `@intx/types/mail-transport` — the `MessageTransport` interface and the
  mail shapes it reads and writes: `Mail`, `InboundMessage`,
  `OutboundMessage`, `Mailbox`, `SearchQuery`, `Thread`, `SyncState`, and
  `MessageTransportError`.
- `@intx/types/tool-execution` — `ToolCall`, `ToolResult`, `ToolRunner`,
  `ToolDefinition`, `ApprovalSnapshot`, and `ControlParkKind`.
- `@intx/types/conversation` — content blocks, `ConversationTurn`,
  `AssistantTurn`, `PartialMessage`, `TokenUsage`, and `LastCycleSource`.
- `@intx/types/reactor` — reactor state, actions, and inbound events, the
  director, `PendingOperation`, `AbortReason`, and the before-tool and
  after-tool hooks.
- `@intx/types/context-strategy` — `ContextStrategy`, `TransformRecord`,
  `ToolResultTransform`, `ContextTransform`, and `Compactor`.
- `@intx/types/context-store` — the `ContextStore` interface,
  `ContextCommit`, the connector thread state, and the
  `TurnReplyTargetStore` interface with the turn reply targets.
- `@intx/types/blob-reader` — `BlobReader`, `createBlobReader`, and
  `parseToolOutputURI`.
- `@intx/types/inference-config` — `InferenceSource` (the resolved
  provider/model/credential a call executes against), `InferenceOptions`,
  the retry policy types, `InferenceError`, and `HarnessConfig`.
- `@intx/types/inference-events` — the `InferenceEvent` wire validator,
  its discriminated TypeScript type, and `parseInferenceEvent`.
- `@intx/types/inbound-mail-policy` — `InboundMailOutcome`,
  `AuthorControllableOutcome`, and the authored `InboundMailPolicy` schema.
- `@intx/types/format-safety-rating` — `formatSafetyRatingText`, the plain-text
  rendering helper, without runtime schema initialization.
- `@intx/types/runtime-capabilities` — the capability-registry
  contract harness extensions resolve against (e.g. mail transport,
  blob reader).
- `@intx/types/sidecar` — hub-sidecar WebSocket wire frames.
- `@intx/types/credential-delivery` — credential material and binding
  descriptors delivered to running workflow children.
- `@intx/types/repo` — `RepoKind`, `RepoAction`, and `RepoId` without the
  sidecar frame schemas.
- `@intx/types/workflow-definition` — `workflowDefinitionEnvelopeSchema`,
  the structural workflow envelope validator used by definition loaders
  and the repository substrate.
- `@intx/types/grant-snapshot` — `GrantWalkSnapshot`, the per-step grant
  declarations and workflow grant requirements serialized for deployment,
  and `serializeGrantWalk`, which builds it from a capability walk.
- `@intx/types/grant-wire` — the `WireGrantRule` validator for grants
  that round-trip through JSON.
- `@intx/types/tool-packages` — schemas for the tool-package
  distribution path: pin shapes (`ToolPackagePin`,
  `ToolPackagePinName`), source variants
  (`ToolPackageRegistrySource`, `ToolPackageAssetSource`, and its
  `package` arms `ToolPackageAssetTarball` and
  `ToolPackageAssetSourceTree`, unioned as `ToolPackageSource`), and the
  tool-package manifest (`ToolPackageManifestEntry`, `ToolPackageManifest`).
- `@intx/types/package-json` — the `PackageJSON` validator for the
  subset of `package.json` fields the asset substrate and closure tooling
  read, including the `interchange.tools` extension; `WorkflowPackageJSON`,
  which also validates a workflow package's own dependency fields; plus
  `canonicalEntryPath` for module entry paths, `isContainedEntryPath`
  for other package-relative paths, and `isLegalPackageName` for a
  dependency name, which is a package name and never a path.
- `@intx/types/wire-definition-hash` — `computeWireDefinitionHash` and
  the `canonicalJsonStringify` it builds on, the stable content hash a
  workflow definition is frozen and compared by.
- `@intx/types/workflow-sources` — schemas for where a code-sourced
  workflow definition's bytes come from: `WorkflowDefinitionRegistrySource`,
  `WorkflowDefinitionAssetSource` (with its `tarball` and `source`
  `package` arms), unioned as `WorkflowDefinitionSource`, and the shared
  `workflowSourceAssetMountPath` layout helper.
- `@intx/types/attachments` — MIME classification, attachment categories,
  and attachment size/count limits.
- `@intx/types/signals` — signal kinds, approval decisions, and correlation
  signal-name helpers.
- `@intx/types/agent-address` — formatting and parsing run mail addresses.
- `@intx/types/workflow-run-id` — `deriveWorkflowRunId`, which extracts a
  deployment's top-level run ID from its mail address and throws on an
  invalid address, and `workflowRunRepoIdForAddress`, which derives the
  workflow-run repo id from that address.
- `@intx/types/base64` — byte encoding and decoding.
- `@intx/types/concat` — `concatBytes` for combining byte arrays.
- `@intx/types/has-code` — the `hasCode` error guard.
- `@intx/types/type-equality` — compile-time type checks. `AssertEqual`
  checks that two types are the same type; mutual assignability is not
  enough, because it accepts an extra optional field. `AssertReadsSource`
  checks that a reader accepts every value of a source type and names no
  field the source lacks.
