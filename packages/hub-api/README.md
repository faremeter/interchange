# @intx/hub-api

Hono application factory for the hub. Owns the public HTTP API
surface: routes, middleware (session, tenant resolution, grant
enforcement), authentication via better-auth, and the OpenAPI
spec served from the running app.

Consumed by `apps/hub` as the HTTP entry point. The factory takes
the database client, session service, sidecar router, repo store,
asset service, and event collector registry from `@intx/db` and
`@intx/hub-sessions` and returns a configured Hono app.

`createApp` returns a configured Hono app. Its `CreateAppOpts`
parameter wires together the dependencies the API needs: a
better-auth `authHandler` and matching `getSession`, the database
client (`db`), the `SidecarRouter` and `SessionService` from
`@intx/hub-sessions`, and an `EventCollectorRegistry`. The
`assetService` and `repoStore` fields must be supplied but accept
`null` for deployments that don't host the git surface; the
`grantStore` and `sidecarWsHandler` fields are fully optional. See
`CreateAppOpts` in `src/app.ts` for the exact field list. The
companion `createAuth` factory builds the better-auth instance
that supplies `authHandler` and `getSession`.

`createRequireGrant` is the grant-enforcement middleware factory
exposed for callers that mount additional routes against the same
authorization stack; it composes with the tenant and session
middleware so every route sees a resolved principal, tenant, and
grant decision.

`mountHubRoutes` and `createHubContextMiddleware` are the two halves
`createApp` composes: the route mount and the per-request middleware
that resolves the authenticated user and session. A caller that builds
its own Hono app uses them directly. `createResolveTenant` and
`requireAuth` are the tenant and session middleware, and `idResource`
builds a grant resource from a route parameter.

The package root also exports the hub's run-grant and mail
authorization pieces, which `apps/hub` wires into the session layer:

- `createRunGrantsLoader`, `createMailTriggeredRunGrantsMaterializer`,
  `createCorrespondentGrantMinter`, `collectDeployerInvokerGrants`,
  `deriveRunMailSendGrantRow`, `lockTenantRunDelegatedGrants`, and
  `setRunToolGrantEffect` -- derive, load, and store the grant rows of
  a workflow run's principal.
- `rederiveRunDelegatedGrants`, `findDelegatedAnchorRunIds`, and
  `sweepLapsedDeployerGrants` -- re-derive the delegated grants of live
  deployments when a deployer's grants change or lapse.
- `createMailSendAuthorizer` -- decide whether a sender may send mail
  to a recipient.
- `admitCallerSignedMail` -- check and verify a caller-signed message
  against the key the hub holds for the caller's address.
- `resolveDefinitionSources` -- resolve a definition's ordered
  inference-source chain against the tenant catalog.
- `resolveApproval` -- claim and resolve a pending approval and
  deliver its signal to the run.
- `resolveWorkflowPrincipalNames` and `resolveWorkflowPrincipalLabels`
  -- resolve display names for `workflow`-kind principals.
