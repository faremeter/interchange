# @intx/hub-sessions

Session-orchestration substrate for the hub. Owns the sidecar
WebSocket router, the session service that provisions and tears
down agent sessions, the agent repository store, the event
collector registry, the asset service, and the skill kind handler.

Sits between `@intx/hub-api` (HTTP surface) and `@intx/hub-agent`
(sidecar orchestrator): HTTP routes call into the session service
to start an agent, the session service drives the sidecar router
to provision it on the connected sidecar, and event collectors
feed agent events back to the HTTP layer for observability.

`createSessionService` takes a `SessionServiceDeps` of
`sidecarRouter`, `agentRepoStore`, `loadRunCredentials`, and optional
`sidecarAllocationRouter`, `db`, and `toolPackageRegistries`.
`createHubSessionOrchestrator` takes a
`HubSessionOrchestratorDeps` of `events`, `router`, and
`eventCollectors`. See the
exported types in `src/session-service.ts` and
`src/hub-session-orchestrator.ts` for the authoritative shapes;
`@intx/hub-api` is the in-tree consumer that wires these
factories together.

The package does not host HTTP routes itself; it exposes the
factories `@intx/hub-api` composes into the application.

## Surface

The package barrel (`@intx/hub-sessions`) re-exports the following,
grouped by concern. A db-free repo substrate — the `RepoStore`, the
workflow-run claim-check and event-log primitives, and the
kind-subscription protocol — is additionally exported from the
`@intx/hub-sessions/substrate` subpath, which the agent-runtime host
consumes without linking the database layer. The agent repository
store, with every repo kind's handler registered, is db-free but
exported from the barrel alone, so a `/substrate` consumer does not
load those handlers. The `@intx/hub-sessions/testing` subpath exports
`permitAllMailSend`, a `MailSendAuthorizer` that allows every
recipient, for tests only. See the source modules for the
authoritative type shapes.

### Session orchestration

- `createSessionService` / `SessionService`, `SessionLaunchError` —
  provisions and tears down agent sessions on the connected sidecar.
- `createHubSessionOrchestrator` / `HubSessionOrchestrator`,
  `HubSessionOrchestratorDeps`, `HubSessionRouterFacade` — the
  higher-level orchestrator that wires the router and event
  collectors together.
- `createHubSessionLookups` / `HubSessionLookupsDeps` — builds the
  lookup callbacks the sidecar router needs to resolve sessions.

### Sidecar WebSocket router and events

- `createSidecarRouter` / `SidecarRouter`, `SidecarRouterConfig`,
  `WsHandle` — the hub-side WebSocket router for connected sidecars.
- `createSidecarEmitter` / `SidecarEventEmitter`, `SidecarEventMap`,
  `SidecarEventType`, `SidecarEventListener` — typed event emission
  over the router.
- `SidecarLookups`, `SidecarMailPersistedPayload`,
  `SidecarMailPersistedRow` — router lookup and mail-persistence
  payload shapes.
- `MailSendAuthorizer`, `MailSendSender`, `MailSendAuthorization`,
  `MailSendDecision`, `MailSendResult` — the contract of the
  `authorizeMailSend` lookup, which decides the recipients a relayed
  mail's sender may send to. `@intx/hub-api` implements it against the
  database.

### Workflow deployments and dispatch

- `createWorkflowAllocationService` / `WorkflowAllocationService`,
  `persistWorkflowDeployment`, `WorkflowProvisioningError` — places a
  deployment on a provisioned sidecar and writes the rows the
  deployment holds before its allocation.
- `createWorkflowLifecycleService` / `WorkflowLifecycleService` —
  drives the standby, wake, and idle checks of live deployments.
- `createWorkflowDispatchService` / `WorkflowDispatchService`,
  `attachWorkflowDispatchAcknowledgements`, and
  `createWorkflowDispatchRuntime` / `WorkflowDispatchRuntime` — the
  durable dispatch of Hub-owned workflow triggers onto provisioned
  sidecars. The database row is the delivery authority.
- `createWorkflowDispatchProjection`, `settleQueuedMailFromGit`, and
  `createWorkflowHistoryReceiveTracker` — settle dispatch rows from the
  evidence in workflow-run Git history.
- `installAndApproveWorkflowDefinition`, `createDbFrozenApprovalWriter`
  — the install and approval gate for a code-sourced workflow
  definition. It works over the inert projection and grant set that a
  sidecar probe returns, and runs no author code on the hub.
- `restoreWorkflowRunToAllocation`, `readWorkflowRunRefTips`, and
  `describeUnreceivedWorkflowHistory` — restore a deployment's history
  to its allocation.
- `createParkedRunClassifier`, `ensureWorkflowDefinitionForAsset`, and
  `workflowSourceRepoKind` — supporting checks and lookups for
  deployments.

### Sidecar allocation

- `createSidecarPluginRegistry`, `attachSidecarProvisioners`,
  `chooseFirstSidecarProvisioner`, and the `SidecarProvisioner` family
  of types — the provisioner plug-in contract and registry.
- `createSidecarAllocationReconciler`, `createReconciliationScheduler`
  — the reconciler that claims due allocations and asks a provisioner
  to ensure or destroy their sidecars, and the scheduler that polls it
  for due work.
- `createDeploymentCapabilityPolicyResolver`, `adapterManifestDigest`
  — the capability policy and adapter manifest checks of a placement.
- `createSidecarTokenAuthenticator`, `createSidecarCredentialResolver`
  — authenticate a connecting sidecar and resolve its credentials.

### Event collection

- `createEventCollectorRegistry` / `EventCollectorRegistry` —
  registry that feeds agent events back to the HTTP layer for
  observability.

### Agent repository store

- `createAgentRepoStore` / `AgentRepoStore` — the agent-specific
  repository store with every repo kind's handler registered.
- `createWorkflowRunLocalRepoStore` — workflow-run-only `LocalRepoStore`
  exported from `@intx/hub-sessions/substrate` (and the package barrel)
  so sidecar and workflow-child hosts do not load Hub asset kind handlers.
- `createRepoStore`, `UserPrincipal`, and the supporting types
  `AuthorizeFn`, `CreateRepoStoreConfig`, `InitRepoOpts`,
  `KindHandler`, `Principal`, `RefEntry`, `RepoAction`, `RepoId`,
  `RepoStore` — the generic repo-store substrate the kind handlers
  plug into.
- `createRepoDirectoryReads` / `RepoDirectoryReads` -- read-only access
  to repository directories through a storage runtime.

### Repo kind handlers

- Skills: `skillKindHandler`, `skillAuthorize`,
  `skillFrontmatterSchema`, `getSkillIndex`, and the types
  `SkillIndexEntry`, `SkillFrontmatter`, `SkillPrincipal`,
  `SkillHubPrincipal`, `SkillSidecarPrincipal`.
- Package registry: `packageRegistryKindHandler`,
  `packageRegistryAuthorize`, `asTarballEntry`,
  `validateTarballPackageJSON`, and the constants `TARBALLS_PREFIX`,
  `TARBALL_FILENAME_PATTERN`, `REGISTRY_INDEX_PATH`.

### Workflow-run substrate

- `workflowKindHandler`, `workflowAuthorize` — the `workflow` asset
  kind handler. A workflow asset is a codebase with a top-level
  `package.json`.
- `workflowRunKindHandler`, `createWorkflowRunReader`, and the
  `WORKFLOW_RUN_*` path constants — the workflow-run repo kind
  handler, its reader, and the on-disk layout constants for the
  workflow-run substrate. One module, `workflow-run-layout.ts`, defines
  the layout: the refs, the directory and file names, the path builders
  and the event and mailbox file-name helpers. `@intx/hub-sessions/substrate`
  exports all of it.

### Asset service

- `createAssetService` / `AssetService`, `AssetServiceError`,
  `DEFAULT_ASSET_REF`, and the supporting types `Asset`,
  `CreateAssetParams`, `PopulateAssetParams`, `AssetServiceErrorReason`,
  `ReadAssetBlobParams`, `ListAssetBlobsParams`.

### Credential push

- `pushCredentialRotation` — after a secret rotation, pushes the new secret
  to every live deployment that holds the credential, in the tenant and its
  descendants.
- `revokeRemovedCredentials` — revokes, on one deployment, the delivered
  credentials that were deleted or revoked since they were read.
- `recheckDeliveredCredentials` — after a deploy commits, revokes the
  removed credentials it delivered and re-sends the rotated ones.
- `pushCredentialRevoke` — after a credential is deleted or revoked,
  evicts it from every live deployment in the tenant and its
  descendants.
- `pushCredentialReconcile` — on reconnect, re-sends a deployment's
  current credentials and revokes the ones removed while its sidecar
  was disconnected.
- `createRunCredentialsLoader` — loads the hub credentials of a
  deployment's run.
- `pushRunGrants` — sends each deployment address its run's committed
  grants.
