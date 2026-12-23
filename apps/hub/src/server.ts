import { HUB_CONDITION_REGISTRY } from "@intx/authz";
import {
  createGrantStore,
  createPrincipalKeyStore,
  createRunTokenStore,
  createSidecarAllocationStore,
  createWorkflowRunLaunchSpecStore,
  resolveFrameSenderKey,
  resolveSenderKey,
  resolveSenderPrincipal,
  withExecutableWorkflowRun,
} from "@intx/db";
import { createDB } from "@intx/db/postgres";
import { createEnvKeyCredentialCipher } from "@intx/crypto";
import {
  type AdapterManifest,
  DEFAULT_WORKFLOW_LIFECYCLE_POLICY,
  hexDecode,
  LifecycleDuration,
  lifecycleDurationMs,
  parseAdapterManifestEnv,
  type SidecarCapabilityRule,
  type WorkflowLifecycleDefaults,
} from "@intx/types";
import {
  createApp,
  createAuth,
  createCorrespondentGrantMinter,
  createMailSendAuthorizer,
  createMailTriggeredRunGrantsMaterializer,
  createRunGrantsLoader,
  sweepLapsedDeployerGrants,
} from "@intx/hub-api";
import {
  attachSidecarProvisioners,
  createAgentRepoStore,
  createAssetService,
  createDeploymentCapabilityPolicyResolver,
  createDeploymentForResolver,
  createEventCollectorRegistry,
  createHubSessionLookups,
  createRunCredentialsLoader,
  createHubSessionOrchestrator,
  createSessionService,
  createSidecarAllocationReconciler,
  createSidecarPluginRegistry,
  createSidecarRouter,
  createSidecarCredentialResolver,
  createWorkflowAllocationService,
  createRegisteredSidecarAuthorizer,
  createRegisteredSidecarProvisioner,
  createSidecarHostingCheck,
  createSidecarRegistrationService,
  syncRevokedSidecars,
  createReconciliationScheduler,
  createWorkflowDispatchRuntime,
  createWorkflowLifecycleService,
  createWorkflowRunReader,
  createParkedRunClassifier,
  createWorkflowHistoryReceiveTracker,
  recoverSenderDeploy,
  DEFAULT_SIDECAR_ALLOCATION_CONCURRENCY,
  pushCredentialReconcile,
  type SidecarLookups,
  type SidecarProvisioner,
  type SidecarProvisionerChooser,
  type WsHandle,
} from "@intx/hub-sessions";
import { generateKeyPair } from "@intx/crypto";
import { MAX_SIDECAR_FRAME_BYTES } from "@intx/types/sidecar";
import { upgradeWebSocket, websocket } from "hono/bun";
import { setup, getLogger } from "@intx/log";
import {
  createNodeStorageRuntime,
  makeDurableRoot,
} from "@intx/storage-isogit/node";

import { resolveHubApiOrigin, sidecarWebSocketURLAt } from "./hub-api-origin";

export type CreateHubServerOpts = {
  /** Provisioners eligible to host frozen workflow deployments. */
  readonly sidecarProvisioners?: readonly SidecarProvisioner[];
  /** Selects among matching deployment provisioners. Defaults to the first. */
  readonly sidecarProvisionerChooser?: SidecarProvisionerChooser;
  /** Provisioners eligible to evaluate workflow source code. */
  readonly probeSidecarProvisioners?: readonly SidecarProvisioner[];
  /** Selects among matching probe provisioners. Defaults to the first. */
  readonly probeSidecarProvisionerChooser?: SidecarProvisionerChooser;
  readonly probeSidecarCapabilityRules?: readonly SidecarCapabilityRule[];
  /** Maximum simultaneous allocation reconciliations. Defaults to eight. */
  readonly sidecarAllocationConcurrency?: number;
  /** Deadline for provider calls, allocation claims, lease validation, and connection waits. Defaults to 120 seconds. */
  readonly sidecarOperationTimeoutMs?: number;
  /**
   * Custom inference adapters every provisioned sidecar must load, forwarded
   * on each ensure request. Defaults to the SIDECAR_ADAPTER_MANIFEST env var.
   * The Hub checks the shape and the provider key grammar of the env var
   * value at boot. The sidecar's adapter registry is the authority that
   * resolves entries and admits `model_provider.plugin` values.
   */
  readonly sidecarAdapterManifest?: AdapterManifest;
};

export async function createHubServer({
  sidecarProvisioners = [],
  sidecarProvisionerChooser,
  probeSidecarProvisioners = [],
  probeSidecarProvisionerChooser,
  probeSidecarCapabilityRules = [],
  sidecarAllocationConcurrency = DEFAULT_SIDECAR_ALLOCATION_CONCURRENCY,
  sidecarOperationTimeoutMs,
  sidecarAdapterManifest,
}: CreateHubServerOpts = {}) {
  await setup();

  const log = getLogger(["hub"]);
  const port = Number(process.env["PORT"] ?? 3000);

  // PG_SCHEMA pins the hub to a specific postgres schema. The
  // integration-test harness sets this so each spawned hub gets a
  // dedicated, droppable schema. Production deployments leave it
  // unset and run against postgres' default search_path.
  const pgSchema = process.env["PG_SCHEMA"];
  const dbStatementTimeoutMs = process.env["DB_STATEMENT_TIMEOUT_MS"];
  const { db } = createDB({
    host: process.env["DB_HOST"] ?? "localhost",
    port: Number(process.env["DB_PORT"] ?? 5432),
    user: process.env["DB_USER"] ?? "postgres",
    password: process.env["DB_PASSWORD"] ?? "postgres",
    database: process.env["DB_NAME"] ?? "interchange",
    ...(pgSchema !== undefined && { schema: pgSchema }),
    ...(dbStatementTimeoutMs !== undefined && {
      statementTimeoutMs: Number(dbStatementTimeoutMs),
    }),
  });

  // The hub's public base URL, and the origin a sidecar reaches its REST API
  // at. A run token's mediated credential is pinned to that origin, so it
  // defaults to the public URL but can name an address only the sidecars use.
  const authBaseUrl =
    process.env["BETTER_AUTH_BASE_URL"] ?? "http://localhost:3000";
  const configuredHubApiOrigin = process.env["HUB_API_ORIGIN"];
  const hubApiOrigin =
    configuredHubApiOrigin !== undefined
      ? resolveHubApiOrigin("HUB_API_ORIGIN", configuredHubApiOrigin)
      : resolveHubApiOrigin("BETTER_AUTH_BASE_URL", authBaseUrl, () => {
          log.warn(
            "BETTER_AUTH_BASE_URL {url} is more than an origin; run tokens use {origin}. Set HUB_API_ORIGIN if the hub REST API is not at that origin's root",
            { url: authBaseUrl, origin: new URL(authBaseUrl).origin },
          );
        });
  const googleClientId = process.env["GOOGLE_CLIENT_ID"]?.trim() ?? "";
  const googleClientSecret = process.env["GOOGLE_CLIENT_SECRET"]?.trim() ?? "";
  // `createAuth` validates `secret` (BETTER_AUTH_SECRET) and requires both
  // Google OAuth values when either is set.
  const auth = createAuth(db, authBaseUrl, {
    secret: process.env["BETTER_AUTH_SECRET"] ?? "",
    ...(googleClientId !== "" || googleClientSecret !== ""
      ? {
          google: {
            clientId: googleClientId,
            clientSecret: googleClientSecret,
          },
        }
      : {}),
  });

  const hubDataDir = process.env["HUB_DATA_DIR"];
  if (!hubDataDir) {
    throw new Error("HUB_DATA_DIR environment variable is required");
  }

  // Credential secrets are encrypted at rest under this operator-provided key.
  // Required at boot: a missing or wrong-length key fails loudly here rather than
  // letting the hub run and store secrets it cannot protect. 32 bytes, hex --
  // e.g. `openssl rand -hex 32`, the same shape as BETTER_AUTH_SECRET.
  const credentialEncryptionKeyHex = process.env["CREDENTIAL_ENCRYPTION_KEY"];
  if (
    credentialEncryptionKeyHex === undefined ||
    credentialEncryptionKeyHex.trim() === ""
  ) {
    throw new Error(
      "CREDENTIAL_ENCRYPTION_KEY environment variable is required",
    );
  }
  const credentialCipher = createEnvKeyCredentialCipher(
    hexDecode(credentialEncryptionKeyHex),
  );

  // Per-principal signing keys are sealed at rest under their own operator key,
  // separate from CREDENTIAL_ENCRYPTION_KEY so the two rotate independently.
  // Required at boot for the same reason: a missing key would silently persist
  // minted private keys in the clear. 32 bytes, hex.
  const principalKeyEncryptionKeyHex =
    process.env["PRINCIPAL_KEY_ENCRYPTION_KEY"];
  if (
    principalKeyEncryptionKeyHex === undefined ||
    principalKeyEncryptionKeyHex.trim() === ""
  ) {
    throw new Error(
      "PRINCIPAL_KEY_ENCRYPTION_KEY environment variable is required",
    );
  }
  const principalKeyStore = createPrincipalKeyStore({
    db,
    cipher: createEnvKeyCredentialCipher(
      hexDecode(principalKeyEncryptionKeyHex),
    ),
  });

  // 10 MiB is the production cap for tarballs uploaded via the
  // package-registry PUT endpoint. The npm registry's own per-tarball
  // soft cap is several times this, but these uploads are the curated
  // subset the operator vets; an upload pushing past 10 MiB
  // is far more likely to be misuse than a legitimate build. The
  // HUB_MAX_TARBALL_BYTES env var lets an operator opt into a different
  // cap without a code change.
  const DEFAULT_HUB_MAX_TARBALL_BYTES = 10 * 1024 * 1024;
  const hubMaxTarballBytesRaw = process.env["HUB_MAX_TARBALL_BYTES"];
  const hubMaxTarballBytes =
    hubMaxTarballBytesRaw === undefined || hubMaxTarballBytesRaw.trim() === ""
      ? DEFAULT_HUB_MAX_TARBALL_BYTES
      : Number(hubMaxTarballBytesRaw);
  if (!Number.isFinite(hubMaxTarballBytes) || hubMaxTarballBytes <= 0) {
    throw new Error(
      `HUB_MAX_TARBALL_BYTES must be a positive number; got ${JSON.stringify(hubMaxTarballBytesRaw)}`,
    );
  }

  const hubSigningKey = await generateKeyPair();
  log.info("Generated hub signing key");

  // Returns `undefined` when the var is unset so the caller can omit the field and let the consumer apply its
  // own default, instead of duplicating that default here.
  function readOptionalPositiveIntEnv(name: string): number | undefined {
    const raw = process.env[name];
    if (raw === undefined || raw.trim() === "") return undefined;
    const value = Number(raw);
    if (!Number.isInteger(value) || value <= 0) {
      throw new Error(
        `${name} must be a positive integer; got ${JSON.stringify(raw)}`,
      );
    }
    return value;
  }

  function readLifecycleDurationEnv(name: string, fallback: string): string {
    const raw = process.env[name];
    if (raw === undefined || raw.trim() === "") return fallback;
    try {
      return LifecycleDuration.assert(raw.trim());
    } catch (cause) {
      throw new Error(
        `${name} must be a lifecycle duration such as 30m or 7d; got ${JSON.stringify(raw)}`,
        { cause },
      );
    }
  }

  const defaultLifecyclePolicy: WorkflowLifecycleDefaults = {
    maxLifetime: readLifecycleDurationEnv(
      "WORKFLOW_DEFAULT_MAX_LIFETIME",
      DEFAULT_WORKFLOW_LIFECYCLE_POLICY.maxLifetime,
    ),
    maxDisconnected: readLifecycleDurationEnv(
      "WORKFLOW_DEFAULT_MAX_DISCONNECTED",
      DEFAULT_WORKFLOW_LIFECYCLE_POLICY.maxDisconnected,
    ),
    capacityRetention: {
      completed: readLifecycleDurationEnv(
        "WORKFLOW_DEFAULT_RETENTION_COMPLETED",
        DEFAULT_WORKFLOW_LIFECYCLE_POLICY.capacityRetention.completed,
      ),
      failed: readLifecycleDurationEnv(
        "WORKFLOW_DEFAULT_RETENTION_FAILED",
        DEFAULT_WORKFLOW_LIFECYCLE_POLICY.capacityRetention.failed,
      ),
      cancelled: readLifecycleDurationEnv(
        "WORKFLOW_DEFAULT_RETENTION_CANCELLED",
        DEFAULT_WORKFLOW_LIFECYCLE_POLICY.capacityRetention.cancelled,
      ),
    },
  };
  if (lifecycleDurationMs(defaultLifecyclePolicy.maxLifetime) === 0)
    throw new Error("WORKFLOW_DEFAULT_MAX_LIFETIME must be greater than zero");
  if (lifecycleDurationMs(defaultLifecyclePolicy.maxDisconnected) === 0) {
    throw new Error(
      "WORKFLOW_DEFAULT_MAX_DISCONNECTED must be greater than zero",
    );
  }

  await makeDurableRoot(hubDataDir);
  const agentRepoStore = createAgentRepoStore({
    runtime: createNodeStorageRuntime(),
    dataDir: hubDataDir,
    signingKey: hubSigningKey,
  });

  // The asset service shares the agent-repo store's substrate so assets land
  // under the same on-disk root and reuse the same signing key for commit
  // signatures. It backs the asset REST and smart-HTTP routes.
  const httpRegistries = new Map([
    ["npmjs", { url: "https://registry.npmjs.org" }],
  ]);

  const assetService = createAssetService({
    db,
    repoStore: agentRepoStore.repoStore,
  });

  // Shared by pack ingestion and lifecycle recovery so recovery never claims a
  // pending projection whose receive can still advance Git.
  const workflowHistoryReceives = createWorkflowHistoryReceiveTracker();
  const runTokenStore = createRunTokenStore({ db, cipher: credentialCipher });
  const authorizeRegisteredSidecar = createRegisteredSidecarAuthorizer({ db });
  const sidecarHosting = createSidecarHostingCheck({
    db,
    authorizeRegisteredSidecar,
  });
  const loadRunCredentials = createRunCredentialsLoader({
    db,
    runTokenStore,
    hubApiOrigin,
    sidecarMayHostWork: sidecarHosting.sidecarMayHostWork,
  });
  // Materialize a mail-triggered workflow run's grants from the receiving
  // deployment's definition, so a workflow->workflow mail run is born with
  // the same authorization an externally-triggered run gets. Threaded into
  // the sidecar router as a lookup its `mail.outbound` handler invokes for
  // each workflow-deployment recipient.
  // The relay refuses every recipient without a send authorizer, so the
  // type requires one here.
  const lookups: SidecarLookups &
    Required<Pick<SidecarLookups, "authorizeMailSend">> = {
    ...createHubSessionLookups({
      db,
      agentRepoStore,
      historyReceives: workflowHistoryReceives,
    }),
    materializeMailTriggeredRunGrants: createMailTriggeredRunGrantsMaterializer(
      {
        db,
        runTokenStore,
        grantStoreFor: createGrantStore,
        // The registry createHubApp uses, so a conditioned operator
        // mail.accept deny is evaluated, not skipped, by the admission gate.
        registry: HUB_CONDITION_REGISTRY,
      },
    ),
    loadRunCredentials,
    loadRunGrants: createRunGrantsLoader({ db }),
    resolveSenderKey: (address) =>
      resolveFrameSenderKey(db, principalKeyStore, address),
    // The strict sibling for reconnect reconciliation: it preserves the strict
    // resolver's throw (a fault must be kept distinct from a confirmed absence
    // so the handler evicts only a genuinely deleted sender, never on a fault),
    // and unwraps the resolution to the hex key the handler pushes.
    resolveSenderKeyStrict: async (address) =>
      (await resolveSenderKey(db, principalKeyStore, address))?.publicKey ??
      null,
    // The strict, coordinate-carrying resolution the mail-triggered run's
    // admission needs. It keeps the widened resolution rather than unwrapping
    // to the key, so the sender's principal, tenant, and admission coordinates
    // carry through; a principal-less run and the strict resolver's throw both
    // leave the sender unadmitted (see `resolveSenderPrincipal`).
    resolveSenderPrincipal: (address) =>
      resolveSenderPrincipal(db, principalKeyStore, address),
    // Records a correspondent at the send seam: when a live run mails a party,
    // the sending run gains a `mail.accept:principal:<recipient>` grant so that
    // party's reply is admitted. Gated on the sending definition having
    // authored the `correspondent` relation; best-effort, never breaks a send.
    mintCorrespondentGrant: createCorrespondentGrantMinter({ db }),
    // Decides which recipients a relayed mail's sender may send to, from its
    // `mail.send` grants. It evaluates conditions with its own narrower
    // registry, not the one createHubApp uses.
    authorizeMailSend: createMailSendAuthorizer({
      db,
      grantStoreFor: createGrantStore,
    }),
  };

  const sidecarCredentials = createSidecarCredentialResolver({
    db,
    authorizeRegisteredSidecar,
  });
  // HUB_PROBE_TIMEOUT_MS widens the router's per-probe timeout for operators
  // whose registries or definition evaluations run slow; unset, the router
  // applies its own DEFAULT_PROBE_TIMEOUT_MS.
  const probeTimeoutMs = readOptionalPositiveIntEnv("HUB_PROBE_TIMEOUT_MS");

  const sidecarRouter = createSidecarRouter({
    authenticateSidecar: async ({ token }) => sidecarCredentials.resolve(token),
    validateSidecarIdentity: sidecarCredentials.isCurrent,
    withExecutableWorkflowRun: (target, send, signal) =>
      withExecutableWorkflowRun(db, target, send, signal),
    resolveSidecarBindings: sidecarCredentials.resolveBindings,
    lookups,
    ...(probeTimeoutMs !== undefined ? { probeTimeoutMs } : {}),
  });

  // Wire the reconnect credential resync now that the router exists (the lookup
  // calls back into it). The handler reads `lookups.resyncCredentials` lazily on
  // each reconnect, so assigning it after construction is in time.
  const resyncCredentials = (agentAddress: string) => {
    void pushCredentialReconcile(
      db,
      sidecarRouter,
      agentAddress,
      credentialCipher,
      loadRunCredentials,
    );
  };
  lookups.resyncCredentials = resyncCredentials;

  const eventCollectors = createEventCollectorRegistry({
    db,
    onTurnFinalized(agentAddress, turn) {
      sidecarRouter.dispatchAgentEvent(agentAddress, {
        type: "turn.committed",
        data: {
          turnId: turn.turnId,
          status: turn.status,
          text: turn.text,
          hadReply: turn.hadReply,
          hadError: turn.hadError,
          errors: turn.errors,
          toolCalls: turn.toolCalls,
          toolErrors: turn.toolErrors,
        },
      });
    },
  });

  createHubSessionOrchestrator({
    events: sidecarRouter.events,
    router: sidecarRouter,
    eventCollectors,
  });

  const sessionService = createSessionService({
    loadRunCredentials,
    sidecarRouter,
    sidecarAllocationRouter: sidecarRouter,
    agentRepoStore,
    db,
    toolPackageRegistries: {
      httpRegistries,
      defaultRegistry: "npmjs",
    },
  });

  const registeredSidecars = createRegisteredSidecarProvisioner({
    db,
    authorizeRegisteredSidecar,
  });
  const sidecarPlugins = createSidecarPluginRegistry({
    provisioners: sidecarProvisioners,
    ...(sidecarProvisionerChooser !== undefined
      ? { chooser: sidecarProvisionerChooser }
      : {}),
    registeredSidecars,
  });
  const probeSidecarPlugins = createSidecarPluginRegistry({
    provisioners: probeSidecarProvisioners,
    ...(probeSidecarProvisionerChooser !== undefined
      ? { chooser: probeSidecarProvisionerChooser }
      : {}),
    registeredSidecars,
  });
  // Run tokens already make every sidecar reach the Hub at its API origin.
  const hubSidecarWebSocketUrl =
    process.env["HUB_SIDECAR_WEBSOCKET_URL"] ??
    sidecarWebSocketURLAt(hubApiOrigin);
  // Forwarded verbatim on every sidecar ensure request; the sidecar's
  // adapter registry stays the authority that resolves entries and admits
  // plugin values. An absent declaration is left absent so the request
  // carries no manifest rather than an empty one.
  const adapterManifest =
    sidecarAdapterManifest ??
    parseAdapterManifestEnv(process.env["SIDECAR_ADAPTER_MANIFEST"]);
  const workflowAllocationService = createWorkflowAllocationService({
    db,
    deploymentPlugins: sidecarPlugins,
    probePlugins: probeSidecarPlugins,
    preparedDeployer: sessionService,
    workflowRunRepoStore: agentRepoStore.repoStore,
    credentialCipher,
    probeCapabilityRules: probeSidecarCapabilityRules,
    allocationRouter: sidecarRouter,
    hubWebSocketUrl: hubSidecarWebSocketUrl,
    defaultLifecyclePolicy,
    ...(adapterManifest !== undefined ? { adapterManifest } : {}),
    sidecarMayHostWork: sidecarHosting.sidecarMayHostWork,
    ...(sidecarOperationTimeoutMs !== undefined
      ? { operationTimeoutMs: sidecarOperationTimeoutMs }
      : {}),
  });
  const sidecarAllocationStore = createSidecarAllocationStore(db, {
    getSidecarInventory: sidecarRouter.getSidecarInventory,
  });
  const sidecarRegistrationService = createSidecarRegistrationService({
    db,
    router: sidecarRouter,
    hubWebSocketUrl: hubSidecarWebSocketUrl,
    ...(adapterManifest !== undefined ? { adapterManifest } : {}),
  });
  const workflowRunReader = createWorkflowRunReader(agentRepoStore.repoStore);
  const launchSpecs = createWorkflowRunLaunchSpecStore(db);
  const classifyParkedRun = createParkedRunClassifier({
    runReader: workflowRunReader,
    addressForAnchor: async (anchorRunId) => {
      const row = await db.query.workflowRun.findFirst({
        where: (run, { eq }) => eq(run.id, anchorRunId),
        columns: { address: true },
      });
      return row?.address ?? null;
    },
    projectionForAnchor: async (anchorRunId) => {
      const spec = await launchSpecs.get(anchorRunId);
      return spec?.frozenApprovalBundle.projection ?? null;
    },
  });
  const workflowDispatch = createWorkflowDispatchRuntime({
    db,
    repoStore: agentRepoStore.repoStore,
    allocationStore: sidecarAllocationStore,
    router: sidecarRouter,
    events: sidecarRouter.events,
  });
  const workflowLifecycleService = createWorkflowLifecycleService({
    db,
    retentionRouter: sidecarRouter,
    runReader: workflowRunReader,
    historyReceives: workflowHistoryReceives,
    dispatchProjection: workflowDispatch.projection,
    sendControl: (target, command, timeoutMs) =>
      sidecarRouter.sendWorkflowControl(target, command, timeoutMs),
    standbyRouter: sidecarRouter,
  });
  const sidecarAllocationReconciler = createSidecarAllocationReconciler({
    allocationStore: sidecarAllocationStore,
    maxConcurrentClaims: sidecarAllocationConcurrency,
    plugins: sidecarPlugins,
    resolvePlacementPolicy: createDeploymentCapabilityPolicyResolver(db),
    resolveDeploymentFor: createDeploymentForResolver(db),
    router: sidecarRouter,
    hubWebSocketUrl: hubSidecarWebSocketUrl,
    ...(adapterManifest !== undefined ? { adapterManifest } : {}),
    ...(sidecarOperationTimeoutMs !== undefined
      ? { operationTimeoutMs: sidecarOperationTimeoutMs }
      : {}),
    onInitializationRecovery: (allocation, reconciliation) =>
      recoverSenderDeploy({ db, sidecarRouter, allocation, reconciliation }),
    classifyParkedRun,
    onReady: async (allocation, reconciliation) => {
      await workflowAllocationService.deployReadyAllocation(
        allocation,
        reconciliation,
      );
      reconciliation.signal.throwIfAborted();
      await workflowDispatch.service.requeueForReadyAllocation(
        allocation.anchorRunId,
      );
    },
  });

  await workflowAllocationService.initialize?.();
  await sidecarAllocationReconciler.initialize();
  // Initialization gives every allocated row a connection deadline, so a
  // stopped-sidecar report retried at startup sees that work as disconnected.
  attachSidecarProvisioners({
    provisioners: [
      ...sidecarProvisioners,
      ...probeSidecarProvisioners,
      registeredSidecars,
    ],
    retireProvisionerSidecar: sidecarAllocationStore.retireProvisionerSidecar,
    retireIdleProvisionerSidecar:
      sidecarAllocationStore.retireIdleProvisionerSidecar,
    listProvisionerSidecars: sidecarAllocationStore.listProvisionerSidecars,
    isConnected: sidecarRouter.holdsAllocatedBinding,
  });
  sidecarRouter.events.on("sidecar.disconnect", async ({ allocated }) => {
    await Promise.all(
      allocated.map((target) =>
        sidecarAllocationReconciler
          .handleDisconnect(target)
          .catch((err: unknown) => {
            log.error(
              "Failed to handle the disconnect of allocation {allocationId} generation {generation}: {error}",
              {
                allocationId: target.allocationId,
                generation: target.generation,
                error: err instanceof Error ? err.message : String(err),
              },
            );
          }),
      ),
    );
  });
  sidecarRouter.events.on("sidecar.allocated.connected", (allocated) =>
    sidecarAllocationReconciler.handleConnected(allocated),
  );
  // A stop the sidecar reports is acted on like a reconnect: the next
  // reconciliation reads what the sidecar reported.
  sidecarRouter.events.on("deployment.stopped", (allocated) =>
    sidecarAllocationReconciler.handleConnected(allocated),
  );
  sidecarRouter.events.on("deployment.standby", (report) =>
    workflowLifecycleService.noteDeploymentInStandby(report),
  );

  const allocationScheduler = createReconciliationScheduler({
    name: "Sidecar allocation",
    concurrency: sidecarAllocationConcurrency,
    reconcileNext: () => sidecarAllocationReconciler.reconcileNext(),
  });
  const probeCleanupScheduler = createReconciliationScheduler({
    name: "Workflow probe cleanup",
    concurrency: 1,
    intervalMs: 30_000,
    reconcileNext: async () => {
      await workflowAllocationService.reconcileReleasingProbes?.();
      return false;
    },
  });
  const lifecycleScheduler = createReconciliationScheduler({
    name: "Workflow lifecycle",
    reconcileNext: () => workflowLifecycleService.reconcileNext(),
  });
  const connectionRepairScheduler = createReconciliationScheduler({
    name: "Sidecar connection repair",
    concurrency: 1,
    intervalMs: 30_000,
    reconcileNext: async () => {
      await sidecarAllocationReconciler.repairUnscheduledConnections();
      return false;
    },
  });

  // A run that deployed others is deactivated when it ends; the runs it
  // deployed lose their invoker rows at the next pass.
  const lapsedDeployerScheduler = createReconciliationScheduler({
    name: "Lapsed deployer grants",
    concurrency: 1,
    intervalMs: 30_000,
    reconcileNext: async () => {
      await sweepLapsedDeployerGrants(
        { db, grantStoreFor: createGrantStore, sidecarRouter },
        new Date(),
      );
      return false;
    },
  });

  // A registered sidecar loses its registrar's grant without any event, so
  // its work ends at the next pass.
  const revokedSidecarScheduler = createReconciliationScheduler({
    name: "Revoked sidecars",
    concurrency: 1,
    intervalMs: 30_000,
    reconcileNext: async () => {
      await syncRevokedSidecars({
        db,
        router: sidecarRouter,
        authorizeRegisteredSidecar,
        resyncCredentials,
      });
      return false;
    },
  });

  // Initial polls run on the next timer turn, after the websocket endpoint is assembled.
  allocationScheduler.start();
  lapsedDeployerScheduler.start();
  revokedSidecarScheduler.start();
  probeCleanupScheduler.start();
  lifecycleScheduler.start();
  workflowDispatch.start();
  connectionRepairScheduler.start();

  const app = createApp({
    getSession: async (headers) => {
      const result = await auth.api.getSession({ headers });
      return result ? { user: result.user, session: result.session } : null;
    },
    authHandler: (c) => auth.handler(c.req.raw),
    db,
    sidecarRouter,
    sessionService,
    workflowAllocationService,
    sidecarRegistrationService,
    workflowDispatch: {
      service: workflowDispatch.service,
      projection: workflowDispatch.projection,
    },
    workflowLifecycleService,
    eventCollectors,
    credentialCipher,
    principalKeyStore,
    assetService,
    repoStore: agentRepoStore.repoStore,
    maxTarballBytes: hubMaxTarballBytes,
    sidecarWsHandler: upgradeWebSocket((_c) => {
      let handle: WsHandle;
      return {
        onOpen(_evt, ws) {
          handle = {
            send(data: string) {
              ws.send(data);
            },
            close() {
              ws.close();
            },
          };
          sidecarRouter.handleOpen(handle);
        },
        onMessage(evt, _ws) {
          if (typeof evt.data === "string") {
            sidecarRouter.handleMessage(handle, evt.data);
          }
        },
        onClose(_evt, _ws) {
          sidecarRouter.handleClose(handle);
        },
      };
    }),
  });

  log.info("Starting server on port {port}", { port });

  // Cap the size of a frame the hub accepts from a sidecar. Bun's default
  // (~16MB) sits below legitimate frames -- a large mail.outbound would trip it
  // and Bun would CLOSE the sidecar's control socket, forcing a reconnect. Raise
  // it above the largest legit received frame so only a genuinely oversized
  // frame closes the connection. hono types the shared `websocket` handler with
  // its minimal BunWebSocketHandler interface, which omits Bun's serve-level
  // `maxPayloadLength`. The explicit `typeof websocket & { maxPayloadLength }`
  // annotation adds the field with a nameable type -- both halves are portable,
  // which keeps createHubServer's return type nameable, where an un-annotated
  // inline spread infers an anonymous intersection that references hono's
  // internal websocket type and trips TS2742 -- while still type-checking the
  // option name so a future typo fails to compile rather than silently reverting
  // to Bun's default.
  const sidecarWebsocket: typeof websocket & { maxPayloadLength: number } = {
    ...websocket,
    maxPayloadLength: MAX_SIDECAR_FRAME_BYTES,
  };

  return {
    fetch: app.fetch,
    websocket: sidecarWebsocket,
    port,
    idleTimeout: 0,
  };
}
