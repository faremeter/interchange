import type { Handler, MiddlewareHandler } from "hono";
import { Hono } from "hono";
import { generateSpecs } from "hono-openapi";

import { HUB_CONDITION_REGISTRY } from "@intx/authz";
import { honoLogger, type HonoContext } from "@intx/log/hono";
import { createNoopCredentialCipher } from "@intx/crypto";
import { getLogger } from "@intx/log";
import type { CredentialCipher } from "@intx/types";
import {
  type DB,
  type GrantStoreFactory,
  type ApprovalStore,
  type PrincipalKeyStore,
  type SignalCorrelationStore,
  createGrantStore,
  createApprovalStore,
  createPrincipalKeyStore,
  createRunTokenStore,
  createSignalCorrelationStore,
} from "@intx/db";
import type { ConditionRegistry, GrantStore } from "@intx/types/authz";

import type { AppEnv } from "./context";
import { createSessionMiddleware } from "./middleware/session";
import { mapOpenAPIDocs } from "./openapi";
import {
  createAuthorizeGrant,
  createRequireGrant,
  type RequireGrant,
} from "./middleware/grant";
import { createResolveTenant, requireAuth } from "./middleware/tenant";
import type { GetSession } from "./session";
import type {
  AssetService,
  EventCollectorRegistry,
  MailSendAuthorizer,
  RepoStore,
  SessionService,
  SidecarRegistrationService,
  SidecarRouter,
  WorkflowAllocationService,
  WorkflowLifecycleService,
} from "@intx/hub-sessions";
import type { WorkflowDispatch } from "./workflow-run-trigger";

import { createMeRoutes } from "./routes/me";
import { createTenantRoutes } from "./routes/tenants";
import { createTenantFederationRoutes } from "./routes/tenant-federation";
import { createPrincipalRoutes, createInviteRoutes } from "./routes/principals";
import { createRoleRoutes, createRoleAssignRoutes } from "./routes/roles";
import { createGrantRoutes, createEvaluateRoutes } from "./routes/grants";
import { createRunRoutes } from "./routes/runs";
import { createMailSendAuthorizer } from "./mail-send-authorization";
import { createWorkflowRoutes } from "./routes/workflows";
import { createSidecarRoutes } from "./routes/sidecars";
import { createWorkflowDefinitionRoutes } from "./routes/workflow-definitions";
import {
  createApprovalRoutes,
  type ReadRunLifecycles,
} from "./routes/approvals";
import { readDurableWorkflowRunLifecycles } from "./workflow-run-lifecycle";
import { createWalletRoutes } from "./routes/wallets";
import { createProviderRoutes } from "./routes/providers";
import { createOAuthClientRoutes } from "./routes/oauth-clients";
import { createCredentialRoutes } from "./routes/credentials";
import { createOfferingRoutes } from "./routes/offerings";
import {
  createModelCatalogRoutes,
  createModelDiscoveryRoutes,
} from "./routes/models";
import { createModelProviderRoutes } from "./routes/model-providers";
import { createModelOfferingRoutes } from "./routes/model-offerings";
import { createObservabilityRoutes } from "./routes/observability";
import { createAgentDataRoutes } from "./routes/agent-data";
import {
  createMeGitTokenRoutes,
  createTenantGitTokenRoutes,
} from "./routes/git-tokens";
import {
  ASSET_OPENAPI_EXCLUDE_GLOBS,
  createAssetRoutes,
  SMART_HTTP_REPO_SEGMENT,
} from "./routes/assets";
import { createGitTokenAuth } from "./middleware/git-token-auth";
import { createRunTokenAuth } from "./middleware/run-token-auth";

const log = getLogger(["hub", "app"]);

/**
 * Resolve the credential cipher, falling back to the noop cipher when none is
 * provided. The fallback is expected in tests and local development; it warns so
 * a production deployment that forgot to configure a cipher is not silently
 * storing secrets unencrypted. The composition root (`apps/hub`) always supplies
 * a real env-key cipher, gated by a required `CREDENTIAL_ENCRYPTION_KEY` at boot.
 */
function resolveCredentialCipher(
  provided: CredentialCipher | undefined,
): CredentialCipher {
  if (provided) return provided;
  log.warn(
    "No credentialCipher configured; credential secrets will NOT be encrypted at rest. Expected in tests/local dev but MUST NOT happen in production.",
  );
  return createNoopCredentialCipher();
}

/**
 * Resolve the principal key store, falling back to a noop-cipher store when
 * none is provided. The fallback seals nothing, so a minted signing key's
 * private seed is stored in the CLEAR; it is expected only in tests and local
 * development and warns loudly so a production deployment that forgot to
 * configure `PRINCIPAL_KEY_ENCRYPTION_KEY` is not silently persisting private
 * keys unencrypted. The composition root (`apps/hub`) always supplies a real
 * store, gated by a required key at boot.
 */
function resolvePrincipalKeyStore(
  provided: PrincipalKeyStore | undefined,
  db: DB["db"],
): PrincipalKeyStore {
  if (provided) return provided;
  log.warn(
    "No principalKeyStore configured; principal signing keys will be stored UNENCRYPTED. Expected in tests/local dev but MUST NOT happen in production.",
  );
  return createPrincipalKeyStore({ db, cipher: createNoopCredentialCipher() });
}

export type CreateHubContextMiddlewareDeps = {
  getSession: GetSession;
};

/**
 * Builds the per-request context middleware that resolves the
 * authenticated user and session from the incoming request and
 * exposes them via the Hono variable bag.
 */
export function createHubContextMiddleware({
  getSession,
}: CreateHubContextMiddlewareDeps): MiddlewareHandler<AppEnv> {
  return createSessionMiddleware(getSession);
}

export type MountHubRoutesDeps = {
  db: DB["db"];
  sidecarRouter: SidecarRouter;
  sessionService: SessionService;
  workflowAllocationService?: WorkflowAllocationService;
  sidecarRegistrationService?: SidecarRegistrationService;
  workflowDispatch?: WorkflowDispatch;
  workflowLifecycleService?: WorkflowLifecycleService;
  eventCollectors: EventCollectorRegistry;
  /**
   * Encrypts credential secrets at rest on the credential/oauth write paths.
   * Optional: when omitted, a noop cipher is used and a warning is logged.
   * Production supplies a real cipher; tests that do not exercise credential
   * secrets can omit it.
   */
  credentialCipher?: CredentialCipher;
  /**
   * Mints and custodies the per-principal signing key on principal creation.
   * Optional: when omitted, a noop-cipher store is used and a warning is
   * logged. Production supplies a real store gated by
   * `PRINCIPAL_KEY_ENCRYPTION_KEY`; tests may omit it.
   */
  principalKeyStore?: PrincipalKeyStore;
  /**
   * Serves the routes' authorization checks. Optional: when omitted, a
   * database-backed store is used.
   */
  grantStore?: GrantStore;
  /**
   * Builds the grant store for the executor of a route's transaction, so a
   * delegator read inside that transaction sees its own writes. Optional:
   * when omitted, `createGrantStore` is used. A database-free test supplies
   * one that returns its in-memory store.
   */
  grantStoreFor?: GrantStoreFactory;
  conditionRegistry?: ConditionRegistry;
  /**
   * Decides whether the caller may send the mail that starts a run. Optional:
   * when omitted, the database-backed authorizer over `grantStoreFor` is
   * used. It evaluates conditions with its own narrower registry, not
   * `conditionRegistry`. A database-free test supplies its own.
   */
  authorizeMailSend?: MailSendAuthorizer;
  approvalStore?: ApprovalStore;
  signalCorrelationStore?: SignalCorrelationStore;
  readRunLifecycles?: ReadRunLifecycles;
  sidecarWsHandler?: Handler<AppEnv>;
  /**
   * The asset REST endpoint and smart-HTTP route group mount under
   * `/api/tenants/:tenantId/assets` when both are supplied. Tests
   * that have no reason to exercise the asset surface MUST pass
   * `null` for both to opt out explicitly; passing only one is a
   * wiring bug and throws at construction.
   */
  assetService: AssetService | null;
  repoStore: RepoStore | null;
  /**
   * Maximum tarball payload accepted by the package-registry PUT
   * endpoint. The hub edge owns the value; tests that exercise the
   * asset surface supply their own cap.
   */
  maxTarballBytes: number;
};

/**
 * Mounts every hub route group, middleware, and supporting endpoint
 * onto the provided Hono application. The caller is responsible for
 * having mounted the request logger and the context middleware first,
 * and for wiring their own auth handler at the path of their choice.
 *
 * `grantStore`, `grantStoreFor` and `conditionRegistry` default to the
 * hub's standard choices (a database-backed grant store, a store per
 * executor, and the time-window condition evaluator) when not supplied.
 */
export function mountHubRoutes(
  app: Hono<AppEnv>,
  opts: MountHubRoutesDeps,
): void {
  const credentialCipher = resolveCredentialCipher(opts.credentialCipher);
  const principalKeyStore = resolvePrincipalKeyStore(
    opts.principalKeyStore,
    opts.db,
  );
  const {
    db,
    sidecarRouter,
    sessionService,
    workflowAllocationService,
    sidecarRegistrationService,
    workflowDispatch,
    workflowLifecycleService,
    eventCollectors,
    sidecarWsHandler,
    assetService,
    repoStore,
    readRunLifecycles,
    maxTarballBytes,
  } = opts;
  if ((assetService === null) !== (repoStore === null)) {
    throw new Error(
      "mountHubRoutes: assetService and repoStore must be provided together or both omitted",
    );
  }
  // `grantStore` serves the authorization checks only. A delegator read
  // inside a route's transaction goes through `grantStoreFor`, so it sees
  // the transaction's own writes whatever store the checks use.
  const grantStore = opts.grantStore ?? createGrantStore(db);
  const grantStoreFor = opts.grantStoreFor ?? createGrantStore;
  const conditionRegistry: ConditionRegistry =
    opts.conditionRegistry ?? HUB_CONDITION_REGISTRY;
  const authorizeGrant = createAuthorizeGrant({
    grantStore,
    conditionRegistry,
  });
  const requireGrant: RequireGrant = createRequireGrant({
    grantStore,
    conditionRegistry,
  });
  const authorizeMailSend =
    opts.authorizeMailSend ??
    createMailSendAuthorizer({
      db,
      grantStoreFor,
    });
  const approvalStore = opts.approvalStore ?? createApprovalStore(db);
  const signalCorrelationStore =
    opts.signalCorrelationStore ?? createSignalCorrelationStore(db);
  const resolveTenant = createResolveTenant({ db });
  const runTokenStore = createRunTokenStore({ db, cipher: credentialCipher });

  app.get("/status", (c) => c.json({ status: "ok" }));

  // User-scoped (cross-tenant) -- requires auth but not tenant membership
  app.use("/api/me/*", requireAuth);
  app.route("/api/me", createMeRoutes({ db }));

  // The git-tokens mint surface mounts under the same gate as the
  // smart-HTTP route groups: tokens are only useful when at least one
  // smart-HTTP route consumes them. Both deps null = no smart-HTTP
  // anywhere = no token-mint endpoints.
  if (repoStore !== null) {
    app.route("/api/me/git-tokens", createMeGitTokenRoutes({ db }));
  }

  // Smart-HTTP asset routes use bearer authentication instead of
  // session+tenant resolution. The bearer middleware mounts ahead of
  // resolveTenant so it populates `principal` + `tenant` first; the
  // tenant resolver short-circuits when both are already set, which
  // lets bearer-only requests bypass the session-required path.
  //
  // The gate is `repoStore !== null` rather than the two-dep check;
  // the XOR throw above already guarantees the deps move as a unit,
  // so checking either one is equivalent. Keeping a single shape
  // across every gate site makes the contract obvious to a reader.
  if (repoStore !== null) {
    // Constrain `:nameDotGit` to the `.git` suffix so the bearer
    // middleware does not capture the REST tarball routes that share
    // the `/api/tenants/:tenantId/assets/...` prefix.
    app.use(
      `/api/tenants/:tenantId/assets/:kind/${SMART_HTTP_REPO_SEGMENT}/*`,
      createGitTokenAuth({ db }),
    );
  }

  // A workflow run token authenticates as its run principal. It mounts ahead
  // of resolveTenant, which then skips the session lookup. Any other request
  // passes through.
  app.use(
    "/api/tenants/:tenantId/*",
    createRunTokenAuth({
      db,
      runTokenStore,
    }),
  );

  // Tenant-scoped middleware -- require auth + tenant membership for any
  // path under /api/tenants/:tenantId/*. Must be registered before routes
  // so Hono includes it in the middleware chain.
  app.use("/api/tenants/:tenantId/*", resolveTenant);

  // Tenant create, detail and update. Detail and update mount resolveTenant
  // and requireGrant on their own handlers, so their gate does not depend on
  // the wildcard above also matching the bare tenant path.
  app.route(
    "/api/tenants",
    createTenantRoutes({
      db,
      principalKeyStore,
      authorizeGrant,
      resolveTenant,
      requireGrant,
    }),
  );

  // Tenant-scoped routes
  app.route(
    "/api/tenants/:tenantId/principals",
    createPrincipalRoutes({ db, requireGrant, grantStoreFor, sidecarRouter }),
  );
  app.route(
    "/api/tenants/:tenantId/members/invite",
    createInviteRoutes({ db, principalKeyStore, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/roles",
    createRoleRoutes({ db, requireGrant, grantStoreFor, sidecarRouter }),
  );
  app.route(
    "/api/tenants/:tenantId/principals/:principalId/roles",
    createRoleAssignRoutes({ db, requireGrant, grantStoreFor, sidecarRouter }),
  );
  app.route(
    "/api/tenants/:tenantId/grants",
    createGrantRoutes({
      db,
      requireGrant,
      grantStoreFor,
      sidecarRouter,
      conditionRegistry,
    }),
  );
  app.route(
    "/api/tenants/:tenantId/principals/:principalId/evaluate",
    createEvaluateRoutes({ db, requireGrant, grantStore, conditionRegistry }),
  );
  // The run management surface -- list, observe, stop, mail a single run.
  // Mounted as `/workflows/runs` (tenant-wide runs) before the `/workflows`
  // deploy router below, and its literal `runs` segment out-prioritizes that
  // router's `:runId`, so `/workflows/runs` never resolves as a
  // deployment id.
  app.route(
    "/api/tenants/:tenantId/workflows/runs",
    createRunRoutes({
      db,
      principalKeyStore,
      runTokenStore,
      sessionService,
      sidecarRouter,
      eventCollectors,
      repoStore,
      ...(workflowDispatch !== undefined ? { workflowDispatch } : {}),
      ...(workflowLifecycleService !== undefined
        ? { workflowLifecycleService }
        : {}),
      grantStore,
      grantStoreFor,
      authorizeMailSend,
      conditionRegistry,
      requireGrant,
      approvalStore,
    }),
  );

  // Definition version/rollback management needs neither the asset service
  // nor the repo store, so it mounts unconditionally -- definition management
  // stays available even when the gated `/workflows` deploy surface is off.
  // Registered before that surface as a defensive measure: the concrete
  // `/workflows/definitions/...` paths do not overlap the deploy router's
  // `/:runId` patterns, so this ordering is belt-and-suspenders.
  app.route(
    "/api/tenants/:tenantId/workflows/definitions",
    createWorkflowDefinitionRoutes({
      db,
      requireGrant,
      grantStore,
      conditionRegistry,
    }),
  );

  // The workflow deploy + signal + listing surface reads the workflow-run
  // repo through the repo store (its run-observe routes and the mail-send
  // trigger's terminal-state read). Gate on the repo store being present.
  if (repoStore !== null) {
    app.route(
      "/api/tenants/:tenantId/workflows",
      createWorkflowRoutes({
        db,
        principalKeyStore,
        runTokenStore,
        ...(workflowAllocationService !== undefined
          ? { workflowAllocationService }
          : {}),
        ...(workflowDispatch !== undefined ? { workflowDispatch } : {}),
        sidecarRouter,
        repoStore,
        grantStoreFor,
        authorizeMailSend,
        authorizeGrant,
        requireGrant,
      }),
    );
  }

  app.route(
    "/api/tenants/:tenantId/approvals",
    createApprovalRoutes({
      db,
      sidecarRouter,
      ...(workflowDispatch !== undefined
        ? { workflowDispatchService: workflowDispatch.service }
        : {}),
      ...(readRunLifecycles !== undefined
        ? { readRunLifecycles }
        : repoStore !== null
          ? {
              readRunLifecycles: async (
                agentAddress: string,
                topLevelRunId: string,
                targetRunId: string,
              ) => {
                const lifecycles = await readDurableWorkflowRunLifecycles(
                  repoStore,
                  agentAddress,
                  [topLevelRunId, targetRunId],
                );
                return {
                  topLevel: lifecycles.get(topLevelRunId) ?? "absent",
                  target: lifecycles.get(targetRunId) ?? "absent",
                };
              },
            }
          : {}),
      requireGrant,
      grantStore,
      grantStoreFor,
      conditionRegistry,
      approvalStore,
      signalCorrelationStore,
    }),
  );
  app.route(
    "/api/tenants/:tenantId/wallets",
    createWalletRoutes({ db, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/providers",
    createProviderRoutes({ db, sidecarRouter, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/oauth-clients",
    createOAuthClientRoutes({ db, requireGrant, credentialCipher }),
  );
  app.route(
    "/api/tenants/:tenantId/credentials",
    createCredentialRoutes({
      db,
      sidecarRouter,
      requireGrant,
      credentialCipher,
    }),
  );
  app.route(
    "/api/tenants/:tenantId/offerings",
    createOfferingRoutes({ db, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/catalog/models",
    createModelCatalogRoutes({ db, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/catalog/providers",
    createModelProviderRoutes({ db, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/catalog/offerings",
    createModelOfferingRoutes({ db, requireGrant }),
  );
  app.route(
    "/api/tenants/:tenantId/models",
    createModelDiscoveryRoutes({ db, requireGrant }),
  );
  if (sidecarRegistrationService !== undefined) {
    app.route(
      "/api/tenants/:tenantId/sidecars",
      createSidecarRoutes({
        db,
        sidecarRegistrationService,
        authorizeGrant,
      }),
    );
  }
  if (repoStore !== null) {
    app.route(
      "/api/tenants/:tenantId/git-tokens",
      createTenantGitTokenRoutes({ db, requireGrant }),
    );
  }
  // Default-deny the observability and agent-data stub surfaces. Both are 501
  // stubs that carry no requireGrant of their own, so without this any active
  // tenant member would reach them; a mount-level grant check makes them fail
  // closed instead. No grants are minted for these resources today, so this is
  // a pure deny until the features ship. When they do, REFINE the resource and
  // action per route -- agent-data's history restore is a write, not a read,
  // and observability's agent logs/metrics belong under an observability
  // resource rather than the agent-data one this shared prefix applies -- do
  // not remove the gate. These two prefixes are stub-only; no live route
  // resolves under them.
  app.use(
    "/api/tenants/:tenantId/agents/:agentId/*",
    requireGrant("agent-data:*", "read"),
  );
  app.use(
    "/api/tenants/:tenantId/traces/*",
    requireGrant("observability:*", "read"),
  );
  app.route("/api/tenants/:tenantId", createObservabilityRoutes());
  app.route(
    "/api/tenants/:tenantId/federation",
    createTenantFederationRoutes({ db, requireGrant, authorizeGrant }),
  );
  app.route("/api/tenants/:tenantId/agents/:agentId", createAgentDataRoutes());

  if (assetService !== null && repoStore !== null) {
    app.route(
      "/api/tenants/:tenantId/assets",
      createAssetRoutes({
        db,
        assetService,
        repoStore,
        grantStore,
        conditionRegistry,
        requireGrant,
        maxTarballBytes,
      }),
    );
  }

  if (sidecarWsHandler) {
    app.get("/api/sidecars/ws", sidecarWsHandler);
  }
}

export type CreateAppOpts = {
  getSession: GetSession;
  authHandler: Handler<AppEnv>;
  db: DB["db"];
  sidecarRouter: SidecarRouter;
  sessionService: SessionService;
  workflowAllocationService?: WorkflowAllocationService;
  sidecarRegistrationService?: SidecarRegistrationService;
  workflowDispatch?: WorkflowDispatch;
  workflowLifecycleService?: WorkflowLifecycleService;
  eventCollectors: EventCollectorRegistry;
  /**
   * Encrypts credential secrets at rest on the credential/oauth write paths.
   * Optional: when omitted, a noop cipher is used and a warning is logged.
   * Production supplies a real cipher; tests that do not exercise credential
   * secrets can omit it.
   */
  credentialCipher?: CredentialCipher;
  /**
   * Mints and custodies the per-principal signing key on principal creation.
   * Optional: when omitted, a noop-cipher store is used and a warning is
   * logged. Production supplies a real store gated by
   * `PRINCIPAL_KEY_ENCRYPTION_KEY`.
   */
  principalKeyStore?: PrincipalKeyStore;
  grantStore?: GrantStore;
  grantStoreFor?: GrantStoreFactory;
  /** See `authorizeMailSend` on the route mount options. */
  authorizeMailSend?: MailSendAuthorizer;
  approvalStore?: ApprovalStore;
  signalCorrelationStore?: SignalCorrelationStore;
  readRunLifecycles?: ReadRunLifecycles;
  sidecarWsHandler?: Handler<AppEnv>;
  assetService: AssetService | null;
  repoStore: RepoStore | null;
  /**
   * Maximum tarball payload accepted by the package-registry PUT
   * endpoint. The hub edge resolves this from `HUB_MAX_TARBALL_BYTES`
   * (or its config default) and supplies a concrete value.
   */
  maxTarballBytes: number;
};

export function createApp({
  getSession,
  authHandler,
  db,
  sidecarRouter,
  sessionService,
  workflowAllocationService,
  sidecarRegistrationService,
  workflowDispatch,
  workflowLifecycleService,
  eventCollectors,
  credentialCipher,
  principalKeyStore,
  grantStore,
  grantStoreFor,
  authorizeMailSend,
  approvalStore,
  signalCorrelationStore,
  readRunLifecycles,
  sidecarWsHandler,
  assetService,
  repoStore,
  maxTarballBytes,
}: CreateAppOpts) {
  const app = new Hono<AppEnv>();

  app.use(
    honoLogger({
      category: ["hub", "requests"],
      skip: (c: HonoContext) => c.req.path === "/status",
    }),
  );

  app.use(createHubContextMiddleware({ getSession }));

  app.all("/api/auth/*", authHandler);

  mountHubRoutes(app, {
    db,
    sidecarRouter,
    sessionService,
    ...(workflowAllocationService !== undefined
      ? { workflowAllocationService }
      : {}),
    ...(sidecarRegistrationService !== undefined
      ? { sidecarRegistrationService }
      : {}),
    ...(workflowDispatch !== undefined ? { workflowDispatch } : {}),
    ...(workflowLifecycleService !== undefined
      ? { workflowLifecycleService }
      : {}),
    eventCollectors,
    ...(credentialCipher ? { credentialCipher } : {}),
    ...(principalKeyStore ? { principalKeyStore } : {}),
    assetService,
    repoStore,
    maxTarballBytes,
    ...(grantStore ? { grantStore } : {}),
    ...(grantStoreFor ? { grantStoreFor } : {}),
    ...(authorizeMailSend ? { authorizeMailSend } : {}),
    ...(approvalStore ? { approvalStore } : {}),
    ...(signalCorrelationStore ? { signalCorrelationStore } : {}),
    ...(readRunLifecycles ? { readRunLifecycles } : {}),
    ...(sidecarWsHandler ? { sidecarWsHandler } : {}),
  });

  let openAPIDocument: unknown;
  app.get("/openapi.json", async (c) => {
    openAPIDocument ??= mapOpenAPIDocs(
      await generateSpecs(
        app,
        {
          documentation: {
            info: {
              title: "Interchange Hub",
              version: "0.0.0",
            },
          },
          exclude: [
            "/openapi.json",
            "/status",
            "/api/auth/**",
            ...ASSET_OPENAPI_EXCLUDE_GLOBS,
          ],
        },
        c,
      ),
    );
    return c.json(openAPIDocument);
  });

  return app;
}

export type App = ReturnType<typeof createApp>;
