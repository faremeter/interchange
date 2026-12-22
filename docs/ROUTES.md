# API Routes

Design philosophy and conventions for the Interchange control plane REST API. This document explains the _why_ behind the route structure. For the authoritative route reference with request/response types, see the generated OpenAPI spec at `/openapi.json`.

## Scope

This API is the control plane's HTTP interface for human users and client applications (web, mobile). Clients authenticate, manage workflow definitions, deploy workflows, send mail to runs, manage wallets, and observe system state through this API.

This API is not:

- **The harness's internal API.** Harnesses talk to the control plane via a separate persistent connection.
- **Agent-to-agent communication.** That goes through SMTP/IMAP.
- **The agent channel protocol.** That is a planned WebSocket channel. It does not exist yet, and the hub serves no SSE route (see Agent Channel Protocol below, which records the design because WebSocket semantics are not fully expressible in OpenAPI).

## Path Structure

Every route falls into one of three scopes:

- **`/api/tenants/:tenantId/...`** -- Tenant-scoped operations. All reads and writes within a tenant. The segment `self` in place of the tenant id names the tenant that the caller's credential belongs to; see "Tenant Context" in AUTH.md.
- **`/api/me/...`** -- User-scoped, cross-tenant reads. Dashboard views aggregating across all tenants the user belongs to.
- **`/api/...`** -- Global operations: auth (`/api/auth/*`) and tenant creation (`POST /api/tenants`). The health check is `GET /status`, outside `/api`. The model catalog is tenant-scoped (`/api/tenants/:tenantId/catalog/...`). Creating a tenant under a parent is the one global operation that checks a grant, in the parent tenant.

### Why tenant is always in the path

Tenant context is encoded in the URL, not in a header. This was a deliberate choice:

- **No ambiguity.** The URL is the full context. There is no implicit state to manage, forget, or misconfigure.
- **Loggable and cacheable.** Every request's scope is visible in access logs, cache keys, and browser history without inspecting headers.
- **Mobile-friendly.** Native mobile clients don't need to manage header state across navigation. The URL carries everything.
- **RESTful.** Resources are identified by their path. A tenant-scoped agent lives at a tenant-scoped path.

The `self` segment is the one exception. A `self` URL does not show its tenant, because the tenant comes from the credential, so the same URL names a different tenant for each credential. The segment exists for a caller, such as a workflow run, that holds a credential for one tenant but not the tenant id. A credential that belongs to no one tenant, such as a session, gets no tenant from `self`.

The tradeoff is longer URLs. `/api/tenants/tnt_abc/workflows/runs/run_xyz` is more verbose than `/api/workflows/runs/run_xyz`. This is acceptable -- IDs are globally unique and URLs are for machines, not humans.

### Why running agents and definitions are separate route groups

Workflow runs live under `/workflows/runs`; workflow definitions — the first-class blueprint model — are managed under `/workflows/definitions`. They are separate route groups because they are different resource types: a run is a live executing entity with state, an address, a principal, and offerings, while a definition is a catalog blueprint with versions.

Keeping them separate means listing a tenant's runs does not require knowing definition IDs, and a definition can be retired while its historical runs stay queryable. Runs are first-class tenant resources alongside wallets, credentials, and approvals.

Runtime state belongs to the run, not the blueprint, so it does not live on definition paths. The wired runtime-state reads live on run paths (`/workflows/runs/:runId/...`): the event log (`/events` and `/turns`), the lifecycle state (`/lifecycle`), the step state (`/steps/:stepId/state`), and health (`/health`). The health read is a derived read of hub-side state rather than an active probe (see the Health Protocol in IMPLEMENTATION.md). The data, history, branches, logs, and metrics routes are stubs that return `501`, and they do not live on run paths. The data, history, and branches handlers (`agent-data.ts`) mount under `/api/tenants/:tenantId/agents/:agentId/...`. The logs and metrics handlers (`observability.ts`) mount at `/api/tenants/:tenantId/agents/:agentId/logs` and `.../metrics`, and the traces handlers mount at `/api/tenants/:tenantId/traces`.

### Why cross-tenant reads are separate endpoints

A user who belongs to multiple tenants needs dashboard views: "all my definitions across all orgs", "all my running agents", "all pending approvals". Rather than making the tenant-scoped endpoints optionally cross-tenant (via an absent header or special parameter), we provide explicit endpoints under `/api/me/...`.

This is clearer for clients: `/api/me/principals` aggregates a user's principals across every tenant they belong to and tags each result with `tenantId` — a cross-tenant view rather than a per-tenant one. No mode-switching, no ambiguity about what "list principals" means in a given context.

Cross-tenant `/api/me/...` endpoints exist for the dashboard resources — running workflow runs, approvals, principals, and sessions — the cross-tenant views of what's running and what needs a user's attention. The principals view aggregates live across tenants. The running-runs view (`/api/me/workflows/runs`) lists only runs that have an address and no deployment, which the retired agent-instance launch route created, so it lists no run of a deployment. The approvals and sessions endpoints are deferred stubs that currently return an empty array.

## Conventions

### Authentication

A request authenticates in one of these ways:

- **Session cookie.** A better-auth session cookie authenticates the routes under `/api/me` and `/api/tenants`. The hub does not accept a session token in an `Authorization: Bearer` header.
- **Workflow run token.** A run calls routes under `/api/tenants/:tenantId` with `Authorization: Bearer itx_run_...`. The request acts as the run principal. See "Workflow run tokens" in `docs/AUTH.md`.
- **Git token.** The smart-HTTP git routes take only a hub-issued git token (`itx_pat_` or `itx_svc_`). See Smart-HTTP Git Endpoints below.

These routes need no credential: `/status`, `/openapi.json`, and the better-auth routes under `/api/auth/*`. The harness connection, which this document scopes out, has its own authentication.

### Principal resolution

Every tenant-scoped request resolves the authenticated user's principal within the target tenant. The principal determines membership status and, combined with its capability grants and roles, what the user is authorized to do. See `docs/AUTH.md` for the full authorization model.

### IDs

All IDs are globally unique with typed prefixes:

- `tnt_` -- tenant
- `prn_` -- principal
- `wfd_` -- workflow definition
- `rol_` -- role
- `ofr_` -- offering
- `run_` -- workflow run
- `ses_` -- session (internal, not exposed in the API)
- `sml_` -- session mail record
- `itn_` -- inference turn
- `wlt_` -- wallet
- `crd_` -- credential
- `apr_` -- approval

An ID is its prefix followed by 16 random bytes in hex. One exception: the principal ID of a workflow run is not random. It is `prn_` followed by the first 16 bytes of `SHA-256(tenantId "\0" runId)` in hex, so each attempt to start the same run gets the same principal ID. An ID carries no timestamp, so IDs do not sort by creation time. Prefixes make it impossible to confuse a session ID for a run ID in logs, URLs, or bug reports.

### Pagination

Most list endpoints use cursor-based pagination: `?cursor=X&limit=N`. Cursors are opaque strings. The response is `{ data, nextCursor }`, and `nextCursor` is null when no more results exist. Default limit is 50, maximum is 100.

Some list endpoints are not paginated. They take no cursor and return every result in one response. Examples are `GET .../workflows/deployments`, `GET .../assets`, `GET .../models`, `GET .../workflows/runs/:runId/offerings`, `GET /api/me/sessions`, and `GET /api/me/approvals`, which return a plain array. The generated route reference (`docs/API.md`) gives the response shape of each endpoint.

Cursor-based pagination avoids the consistency problems of offset-based pagination (inserted/deleted rows shifting pages) and is efficient for the underlying queries.

### Error envelope

Errors from the route handlers follow a consistent shape:

```json
{ "error": { "code": "not_found", "message": "Agent not found" } }
```

Error codes are machine-readable strings (not HTTP status codes). The message is human-readable. HTTP status codes are used correctly (400 for validation, 403 for authorization, 404 for not found, 501 for unimplemented stubs) but the error code in the body provides finer granularity.

A request body that fails validation is the exception. Most routes validate the body with the default validator, which answers `400` with its own shape, `{ "data": ..., "error": [...], "success": false }`, not the envelope. The `error` field lists the validation issues. Only the deploy route (`POST .../workflows/deployments`) puts a body validation failure in the envelope, with the code `invalid_request`.

### Validation

Request validation uses ArkType types shared between server and clients via the `@intx/types` package. Validation is enforced at the route level -- invalid requests receive a 400 response before reaching business logic.

Response types are documented in the OpenAPI spec via the same ArkType types but are not validated at runtime (the server is trusted to produce correct responses).

## Authorization Through Capability Grants

There are no dedicated "binding" endpoints for connecting resources to principals. No `POST /wallets/:walletId/agents/:agentId` to give an agent wallet access. No `POST /credentials/:credentialId/agents/:agentId` to bind a credential.

Instead, all authorization flows through capability grants. The grant endpoints (`/api/tenants/:tenantId/grants`) manage tenant-level policies and role-based grants. These are the materialized grants that live on principals. The evaluate endpoint (`/api/tenants/:tenantId/principals/:principalId/evaluate`) lets operators debug authorization by asking "what would happen if this principal tried to do X?" It requires read on grants (`grant:*` / `read`), because its response lists the principal's matching grants. In the same discovery vein, `GET /api/tenants/:tenantId/credentials/resolve/:name` resolves a named credential through the tenant hierarchy and returns its metadata (no secret) — which credential an agent would get.

Every route under `/api/tenants/:tenantId` checks a grant, so grants are the only control on the tenant API. A route mounts `requireGrant` ahead of its handler, on the route itself or on a `/*` prefix above it. A route whose resource comes from data that the handler reads (a request body, a database row, a git token) checks its grant in the handler instead, and it has an entry with a reason in `GRANT_EXEMPTIONS` in `packages/hub-api/src/route-registration.test.ts`. That unit test fails when a tenant route has neither. It proves that a check is present, not that its resource and action are right.

Agent definitions declare grant requirements with source annotations (tenant, creator, invoker). These requirements are resolved at launch time by the control plane, which materializes grants on the agent's new principal. Creator-sourced and invoker-sourced grants are resolved against the respective principal's authority at launch time. Tenant-sourced grants are resolved from tenant role and system policies. The grant API endpoints manage the tenant-level policy layer; the launch flow handles per-agent materialization.

## Smart-HTTP Git Endpoints

A subset of routes serve the git smart-HTTP wire protocol rather than JSON. These are the only routes in the control plane API that are not REST. They accept and emit pkt-line-framed binary bodies (`application/x-git-upload-pack-request`, `application/x-git-receive-pack-result`, `application/x-git-upload-pack-advertisement`, ...), and they authenticate with hub-issued bearer tokens rather than better-auth session cookies.

One route group exposes the wire, and a second mints the tokens that authenticate it:

- **Asset REST + smart-HTTP** under `/api/tenants/:tenantId/assets/`.
  - `POST /api/tenants/:tenantId/assets` creates an asset row and initializes its backing repository with a hub-signed genesis commit. Session-authenticated; gated by `requireGrant("asset:*", "create")`.
  - `GET /api/tenants/:tenantId/assets/:kind/:name.git/info/refs` (with `?service=git-upload-pack` or `?service=git-receive-pack`) is the smart-HTTP advertise endpoint.
  - `POST /api/tenants/:tenantId/assets/:kind/:name.git/git-upload-pack` serves clone and fetch.
  - `POST /api/tenants/:tenantId/assets/:kind/:name.git/git-receive-pack` serves push.
  - `:kind` is one of `skill`, `package-registry`, or `workflow`; `:name` is the kebab-case asset name. The `.git` suffix on the trailing segment is required — it is how the URL grammar disambiguates the asset namespace from arbitrary tenant sub-paths.

- **Git-tokens REST** under two scopes:
  - `/api/tenants/:tenantId/git-tokens` mints, lists, and revokes tenant-bound service tokens (`kind: "svc"`). The token speaks as a specific tenant member; the route group is gated by `requireGrant("git-token:*", ...)`.
  - `/api/me/git-tokens` mints, lists, and revokes personal access tokens (`kind: "pat"`). Cross-tenant by default; the mint payload may include `tenantId` to bind a single PAT to one tenant.
  - Both groups return the plaintext secret exactly once at mint time. Only the SHA-256 digest is persisted.

### `.git` suffix on URL grammars

Every smart-HTTP URL the hub exposes terminates the repo segment with `.git`. The suffix is what distinguishes a smart-HTTP request from an arbitrary tenant or instance sub-path:

- `/api/tenants/tnt_abc/assets/skill/my-skill.git/info/refs` — smart-HTTP.
- `/api/tenants/tnt_abc/workflows/runs/run_xyz/events` — JSON, not git.

This matches stock git's convention: `git clone` URLs end in `.git`, and the URL is the primary key by which it lives in `.git/config`.

### OpenAPI exclusion

The smart-HTTP routes are intentionally absent from the OpenAPI spec. Their bodies are pkt-line binary streams, not JSON; their responses depend on inbound state in ways OpenAPI cannot describe. The git-tokens REST endpoints, the asset `POST`, and the standard tenant routes appear in the spec normally. The wire-protocol routes are documented in prose in `docs/GIT_ACCESS.md` and in this file.

For the bearer-token model — how `git_token` rows compose with the principal-and-grants model — see `docs/AUTH.md`.

## Approvals as First-Class Resources

> **Status: partly implemented.** The tenant-scoped endpoints under `/api/tenants/:tenantId/approvals` work: they list, fetch, approve, and reject the approvals that parked workflow runs create. The cross-tenant list `/api/me/approvals` is still a stub that returns an empty array regardless of pending approvals. The system sends no push notifications to mobile clients.

An approval starts when a tool call in a workflow run gets an `ask` decision. The decision comes from the tool's `approval: "ask"` mark in its declaration, or from an `ask` grant on the run principal, for example a declared grant requirement with `effect: "ask"`. The tool call suspends, the run parks, and the hub records an approval. A child run (a `childWorkflow` child, an `onTrigger` body, or a loop iteration) passes its park up to the deployment's top-level run. Approvals are top-level resources under `/api/tenants/:tenantId/approvals`, not part of the run's state.

The design also allows a mobile client with notification-driven approval flows: a user gets a push notification, sees the pending approval with full context (which tool, which deployment, which run), and approves or rejects. The tenant endpoints support this flow, but the notifications and the cross-tenant list are not built.

An approve with `scope: "always"` changes the effect of the run principal's `ask` grant for that tool to `allow`, so the run does not ask again for the same tool for the rest of the run. A reject with `scope: "always"` changes it to `deny` in the same way. The decision changes an existing grant and never creates one. The deployment has one top-level run across every trigger, so the decision applies to every trigger and in the deployment's child runs. The decision reaches the run with its next grants update: the hub sends the run's grants ahead of the signal that resumes the parked call. The decision changes only a grant whose resource is the exact `tool:<name>`. If a pattern such as `tool:*` or `tool:github_*` matched the call, the decision changes nothing, and the next call asks again. Two grant sends for one run can arrive out of order: a send that loaded the grants earlier can arrive later. The run then holds the older grants until the next send, and it can ask again. This is the bridge between interactive approval and authorization policy.

## Workflow Deployment

The workflow-process model (see LAYOUT.md and ARCHITECTURE.md) is driven through a tenant-scoped route group at `/api/tenants/:tenantId/workflows`, a notable group in the same sense as the git and mail surfaces. It exposes a deployment resource with members for launching, driving, and observing workflow runs:

- Deploy a workflow and list a tenant's workflow deployments (`POST` and `GET .../workflows/deployments`). A deploy can import state for the workflow's top-level agent steps, and for the agent steps in the inline body of a top-level onTrigger section, through its `stepState` field.
- Probe a workflow without deploying it, and read the definition version the probe saved (`POST .../workflows/probes`, `GET .../workflows/probes/:definitionVersionId`). A deploy that names the `definitionVersionId` fails unless its own probe reports exactly that version; see [Reviewing a probe before deploying](SIDECAR_PLACEMENT.md#reviewing-a-probe-before-deploying).
- Drive a running deployment by delivering a signal or inbound mail (`POST .../workflows/:runId/signals`, `POST .../workflows/:runId/mail`).
- Observe a deployment's runs and per-run events (`GET .../workflows/:runId/runs`, `GET .../workflows/:runId/runs/:eventRunId/events`).
- Export an agent step's durable state as a snapshot a later deployment can import (`GET .../workflows/runs/:runId/steps/:stepId/state`). `stepId` is a top-level agent step's id, or `<section>.<step>` for an agent step in the inline body of a top-level onTrigger section.

As with the other groups, the exhaustive per-endpoint request and response shapes live in the generated route reference (`docs/API.md`); this section describes the group's shape and role, not each endpoint.

## Registered Sidecars

`/api/tenants/:tenantId/sidecars` lets a principal register a sidecar they or their tenant run, list the registered sidecars they may see, read the adapter manifest those sidecars must load, and unregister one. Registering a personal sidecar needs `sidecar:*` `create` and a tenant's needs `sidecar:*` `manage`, checked in the handler because the body names the custodian; a workflow run can register neither. With `sidecar:*` `create` a caller lists and unregisters their own sidecars, and with `sidecar:*` `manage` every registered sidecar in the tenant; any other sidecar answers 404, and a caller with neither grant gets 403, also from the adapter manifest. Both grants let their holder read the credential secrets of the work placed on the sidecars they register; see [Registering is a trusted action](SIDECAR_PLACEMENT.md#registering-is-a-trusted-action).

## Mail and Streaming

Mail is the first-class communication primitive. The hub stores raw MIME bytes at routing time and serves parsed views following the JMAP Email object model (RFC 8621).

`POST .../workflows/runs/:runId/mail` delivers a signed conversation message to the run through the same trigger as `POST .../workflows/:runId/mail`. The hub signs a user's `content` with the user's hub-held key, or verifies and relays a message the caller signed itself (`rawMessage`); see Mail send grants in AUTH.md. The agent's response does not come back in the HTTP response. The hub has no streaming channel for it either (see Agent Channel Protocol below). A client follows the run's progress by polling the run's event log at `GET .../workflows/runs/:runId/events`.

`GET .../workflows/runs/:runId/mail` is a stub. It returns `501` with the code `not_implemented` for every run, because the hub has no durable mail archive for workflow runs yet.

`GET .../workflows/runs/:runId/turns` returns the same response as `GET .../workflows/runs/:runId/events`: the run's whole committed event log in `seq` order, with no pagination. It does not return inference turns or their parts.

`GET .../blobs/:blobId` returns raw bytes for a MIME attachment part. Blob IDs use the format `blob_<mailId>_<partPath>`, where `partPath` is an IMAP-style section specifier (e.g. `1.3`). The caller must hold `read` access on the run that owns the mail. The mail parsing layer puts blob IDs in JMAP Email objects, but no route returns those objects today, because the run mail route returns `501`. A client therefore has no route that gives it a blob ID.

This "fire-and-forget via REST" pattern follows the architecture's "persist first, stream second" principle. The hub has no stream today, so a client follows a run by polling its event log. The planned catch-up path, a fetch of mail through `GET .../mail`, returns `501` today.

## Agent Channel Protocol

> **Planned / Not Yet Implemented.** The hub has no real-time agent channel: it serves no WebSocket route and no SSE route to clients. This marker covers the channel text in this section. It does not cover the Run Event Log, which is a wired route. A client observes a run by polling that event log.

The agent channel is a real-time overlay for interactive use cases. It is not fully expressible in the OpenAPI spec, so the protocol details are documented here.

### Run Event Log

`GET /api/tenants/:tenantId/workflows/runs/:runId/events` returns a JSON response, not a stream. Client-to-server messages use the REST `POST .../mail` endpoint.

The response holds the run id and the run's whole committed event log in `seq` order. Each event has a `seq`, a `type`, and a `body`. The types are run step and lifecycle events, such as `RunStarted`, `StepStarted`, `StepCompleted`, `SignalAwaited`, and `RunCompleted`.

```json
{
  "runId": "run_...",
  "events": [
    { "seq": 1, "type": "RunStarted", "body": {} },
    { "seq": 2, "type": "StepStarted", "body": {} }
  ]
}
```

The example leaves out the content of each event's `body`. Every call returns the full log. A client that polls for live updates deduplicates on `seq`. A run that has not been triggered yet returns an empty list.

Reconnection: the hub has no channel, so a client has nothing to reconnect. It polls the event log again.

### WebSocket Agent Channel (Future)

The architecture specifies a WebSocket agent channel at `wss://.../api/tenants/:tenantId/workflows/runs/:runId/stream` with JWT authentication. This is not yet implemented. No SSE endpoint exists either: a client observes a run by polling the run event log.

### Debug and Telemetry Streams

Debug and telemetry data (state inspection, trace output, log tailing) flows only over the agent channel. It is not part of the durable message record. Requires explicit authorization -- not all clients are permitted to attach debuggers to agents.
