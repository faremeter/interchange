import { type } from "arktype";

import { sha256 } from "@intx/crypto";
import {
  createSidecarAllocationStore,
  createWorkflowProbeStore,
  createWorkflowRunLaunchSpecStore,
  insertRunPrincipal,
  loadProbedDefinitionVersion,
  loadRunPrincipalActiveKey,
  resolveTenantSidecarCapabilityPolicies,
  resolveDeploymentLifecyclePolicy,
  canExecuteWorkflowRun,
  custodianMayRun,
  deploymentPlacedFor,
  resolveSourcesByOfferingIds,
  readDelegatedCreator,
  readSidecarCustodian,
  recordWorkflowDefinitionDeployed,
  registeredSidecarMayRun,
  resolveActingFor,
  SidecarInventoryUnavailableError,
  SidecarReuseRejectedError,
  WORKFLOW_HISTORY_WAIT_MS,
  type ActingFor,
  type DB,
  type DBExecutor,
  type ProbedWorkflowDefinitionVersion,
  type SidecarAllocation,
  type SidecarWork,
  type WorkflowProbe,
  type WorkflowRunLaunchSpecStore,
} from "@intx/db";
import { grant, workflowRun } from "@intx/db/schema";
import { eq } from "drizzle-orm";
import { deriveRunPrincipalId, generateId } from "@intx/hub-common";
import { getLogger } from "@intx/log";
import {
  adapterManifestDigest,
  hexEncode,
  lifecycleDeadline,
  lifecycleDurationMs,
  registeredSidecarHint,
  SidecarCapabilityRule,
  type AdapterManifest,
  type CredentialCipher,
  type SidecarCustodian,
  type StepStateImport,
  type WorkflowLifecycleDefaults,
} from "@intx/types";
import {
  DeploymentRejectedError,
  type FrozenApprovalBundle,
} from "@intx/types/sidecar";
import type { HarnessConfig } from "@intx/types/inference-config";
import type { WorkflowDefinitionSource } from "@intx/types/workflow-sources";
import {
  approvalItemsFromSet,
  approvalSetFromItems,
  buildInertProjectionStepSources,
} from "@intx/workflow-deploy";
import { formatRunAddress } from "@intx/types/agent-address";

import type { LocalRepoStore } from "./repo-store";
import {
  deploymentCapabilityPolicy,
  DestroySidecarResult,
  EnsureSidecarResult,
  formatProvisionerMismatches,
  type EffectiveSidecarCapabilityPolicy,
  type SidecarHostingCheck,
  type SidecarPluginRegistry,
  type SidecarProvisioner,
  type SidecarProvisionerAttempt,
  type SidecarProvisionerSelection,
} from "./sidecar-allocation";
import {
  SessionLaunchError,
  type DeployPreparedCodeSourcedWorkflowParams,
  type DeployWorkflowDefinitionResult,
  type PreparedWorkflowDeployer,
} from "./session-service";
import type {
  AllocatedSidecarTarget,
  SidecarAllocationRouter,
} from "./ws/sidecar-contracts";
import {
  buildStepStateSeeds,
  removeStepStateSeeds,
  writeStepStateSeeds,
} from "./step-state-import";
import type {
  InstallAndApproveResult,
  ProbeApprovalPolicy,
  ReviewedDefinitionVersion,
} from "./workflow-probe-gate";
import { WorkflowProvisioningError } from "./workflow-provisioning-error";
import { buildReferencedWorkflowSourcePins } from "./workflow-source-pins";
import {
  DEFAULT_SIDECAR_OPERATION_TIMEOUT_MS,
  MAX_ENSURE_ATTEMPTS,
  SidecarDeploymentHistoryPendingError,
  SidecarDeploymentMissingError,
  SidecarDeploymentStoppedError,
  SidecarFirstDeployError,
  runSidecarOperation,
  SidecarOperationTimeoutError,
  type SidecarReconciliationContext,
} from "./sidecar-allocation/operation";
import {
  randomSidecarId,
  randomSidecarToken,
} from "./sidecar-allocation/sidecar-credentials";

// How often the Hub looks for history a deployment that stopped on its own
// committed, while it waits for it.
const STOPPED_HISTORY_POLL_MS = 1_000;

const APPROVE_PROBED: ProbeApprovalPolicy = { kind: "approve-probed" };

const logger = getLogger(["hub-sessions", "workflow-allocation"]);

/** How long the Hub waits, by default, for a placed sidecar to connect. */
export const DEFAULT_WORKFLOW_CONNECT_TIMEOUT_MS = 120_000;

/** A workflow source to probe, placed as a deployment of it would be. */
export type ProbeWorkflowArgs = {
  readonly tenantId: string;
  /** Where the definition's bytes come from at probe time. */
  readonly source: WorkflowDefinitionSource;
  /** The `interchange.workflow` entry-module path the sidecar evaluates. */
  readonly entry: string;
  /**
   * A `name@range` spec for the definition package. REQUIRED for the `registry`
   * and asset-`tarball` variants; omitted for the asset-`source` variant.
   */
  readonly pin?: string;
  readonly definitionAssetId: string;
  readonly sourceAuthorityPrincipalId: string;
  /** The deployer's placement hint for the provisioner chooser and provisioners. */
  readonly placementHint?: string;
};

export type PrepareProvisionedWorkflowDeploymentArgs = ProbeWorkflowArgs & {
  readonly anchorRunId: string;
  readonly deploymentDomain: string;
  readonly sessionId: string;
  readonly sourceOfferingIds: readonly string[];
  readonly defaultSourceOfferingId: string;
  /**
   * State to start agent steps from, keyed by step id. Each key must name a
   * top-level agent step of the approved definition.
   */
  readonly stepState?: StepStateImport;
  /**
   * A probed version of the same asset's definition. The deployment fails
   * unless its own probe reports exactly that version.
   */
  readonly definitionVersionId?: string;
};

/** A definition the Hub installed and whose approval passed. */
export type ApprovedWorkflowDefinition = InstallAndApproveResult & {
  approval: Extract<InstallAndApproveResult["approval"], { ok: true }>;
};

/** What a probe reported, and who holds the sidecar that answered it. */
export type WorkflowProbeAnswer = {
  readonly version: ProbedWorkflowDefinitionVersion;
  readonly answeredBy: SidecarCustodian;
};

export type PreparedProvisionedWorkflowDeployment = {
  readonly anchorRunId: string;
  readonly deploymentAddress: string;
  readonly allocationId: string;
  readonly status: "pending";
};

export type WorkflowAllocationService = {
  initialize?(): Promise<void>;
  reconcileReleasingProbes?(): Promise<void>;
  /** Probe a workflow source and save its definition, deploying nothing. */
  probeWorkflow?(args: ProbeWorkflowArgs): Promise<WorkflowProbeAnswer>;
  prepareProvisionedDeployment(
    args: PrepareProvisionedWorkflowDeploymentArgs,
  ): Promise<PreparedProvisionedWorkflowDeployment>;
  deployReadyAllocation(
    allocation: SidecarAllocation,
    reconciliation: SidecarReconciliationContext,
  ): Promise<DeployWorkflowDefinitionResult | null>;
};

export type WorkflowAllocationServiceDeps = {
  readonly db: DB["db"];
  readonly deploymentPlugins: SidecarPluginRegistry;
  readonly probePlugins: SidecarPluginRegistry;
  readonly preparedDeployer: PreparedWorkflowDeployer;
  /** The Hub's copy of workflow-run histories, where imported state lands. */
  readonly workflowRunRepoStore: Pick<
    LocalRepoStore,
    "writeTree" | "removeRepo"
  >;
  /** Decrypts tenant-owned credential bindings for provisioned deployments. */
  readonly credentialCipher: CredentialCipher;
  readonly probeCapabilityRules?: readonly SidecarCapabilityRule[];
  readonly allocationRouter: Pick<
    SidecarAllocationRouter,
    | "detachAllocation"
    | "fenceAllocation"
    | "getSidecarInventory"
    | "isAllocatedWorkflowActive"
    | "reportedDeploymentFailure"
    | "stoppedDeploymentHistory"
    | "retireAllocation"
    | "sendProbeToAllocation"
    | "syncSidecar"
    | "waitForAllocatedSidecar"
    | "waitForSidecarInventory"
  >;
  readonly hubWebSocketUrl: string;
  /**
   * Fills the lifecycle fields that have a default when no tenant or installed
   * workflow sets them.
   */
  readonly defaultLifecyclePolicy: WorkflowLifecycleDefaults;
  /**
   * Operator-declared custom adapter manifest forwarded to every provisioned
   * sidecar via the ensure request. Opaque here — the sidecar's adapter
   * registry is the authority that admits `model_provider.plugin` values.
   */
  readonly adapterManifest?: AdapterManifest;
  /** Whether a registered probe sidecar may still host the deployment. */
  readonly sidecarMayHostWork: SidecarHostingCheck["sidecarMayHostWork"];
  readonly createAllocationId?: () => string;
  readonly createSidecarId?: () => string;
  readonly createToken?: () => string;
  /** One deadline for binding synchronization and connection readiness. */
  readonly connectTimeoutMs?: number;
  readonly operationTimeoutMs?: number;
  readonly now?: () => Date;
};

function randomAllocationId(): string {
  return `sal_${hexEncode(crypto.getRandomValues(new Uint8Array(16)))}`;
}

function selectProvisioner(
  selection: SidecarProvisionerSelection,
): SidecarProvisioner {
  if (selection.ok) return selection.provisioner;
  if (selection.reason === "declined") {
    throw new WorkflowProvisioningError(
      "provisioner_declined",
      "The sidecar provisioner chooser selected no provisioner",
    );
  }
  throw new WorkflowProvisioningError(
    "provisioner_no_match",
    formatProvisionerMismatches(selection.mismatches),
  );
}

type ChooseProvisioner = (
  plugins: SidecarPluginRegistry,
  purpose: "probe" | "deployment",
  policy: EffectiveSidecarCapabilityPolicy,
  attempts: readonly SidecarProvisionerAttempt[],
) => Promise<SidecarProvisionerSelection>;

type ProbedWorkflowSource = {
  readonly approved: ApprovedWorkflowDefinition;
  /** The probe that answered; null when the probe cache did. */
  readonly probe: WorkflowProbe | null;
  /** Who holds the sidecar that answered. */
  readonly answeredBy: SidecarCustodian;
  readonly actingFor: ActingFor | null;
  /**
   * The tenant policies last read while placing the probe; the deployment's
   * provisioner is chosen against them.
   */
  readonly tenantPolicies: EffectiveSidecarCapabilityPolicy["tenantPolicies"];
  readonly adapterManifestDigest: string;
  /** Chooses for the same tenant, principal and hint the probe was placed for. */
  readonly chooseProvisioner: ChooseProvisioner;
};

// `error` is what the deploy request fails with if no other provisioner is
// tried.
type ProbeEnsureFailure = Omit<SidecarProvisionerAttempt, "provisionerId"> & {
  readonly probe: WorkflowProbe;
  readonly error: unknown;
};

function parseEnsureResult(value: unknown): EnsureSidecarResult {
  const result = EnsureSidecarResult(value);
  if (result instanceof type.errors) {
    throw new Error(
      `Sidecar provisioner returned an invalid ensure result: ${result.summary}`,
    );
  }
  return result;
}

function parseDestroyResult(value: unknown): DestroySidecarResult {
  const result = DestroySidecarResult(value);
  if (result instanceof type.errors) {
    throw new Error(
      `Sidecar provisioner returned an invalid destroy result: ${result.summary}`,
    );
  }
  return result;
}

function createProvisionedHarnessConfig(args: {
  readonly anchorRunId: string;
  readonly deploymentDomain: string;
  readonly sessionId: string;
  readonly sources: HarnessConfig["sources"];
  readonly defaultSource: string;
}): HarnessConfig {
  const deploymentAddress = formatRunAddress(
    args.anchorRunId,
    args.deploymentDomain,
  );
  return {
    sessionId: args.sessionId,
    agentAddress: deploymentAddress,
    sources: args.sources,
    defaultSource: args.defaultSource,
  };
}

/**
 * Write the rows a deployment holds before its allocation: the anchor run,
 * its run principal, the creator's read grant and the frozen launch spec, and
 * make its definition version the current one.
 * Returns how long its sidecar may stay disconnected, for the allocation.
 */
export async function persistWorkflowDeployment(
  tx: DBExecutor,
  args: {
    request: Omit<
      PrepareProvisionedWorkflowDeploymentArgs,
      "pin" | "definitionAssetId" | "stepState"
    >;
    approved: ApprovedWorkflowDefinition;
    deploymentAddress: string;
    defaultLifecyclePolicy: WorkflowLifecycleDefaults;
    launchSpecStore: WorkflowRunLaunchSpecStore;
    createdAt: Date;
    actingFor: ActingFor | null;
  },
): Promise<{ maxDisconnectedMs: number }> {
  const { request, approved, createdAt } = args;
  const frozenApprovalBundle: FrozenApprovalBundle = {
    source: request.source,
    entry: request.entry,
    projection: approved.projection,
    closure: approved.closure,
    approvedWireHash: approved.approval.approvedWireHash,
    ...(approved.assetCommitSha !== undefined
      ? { assetCommitSha: approved.assetCommitSha }
      : {}),
    approvedGrants: [
      ...approvalItemsFromSet(approved.approval.approvedSurface),
    ],
  };
  const lifecycle = await resolveDeploymentLifecyclePolicy(
    tx,
    request.tenantId,
    approved.approval.definitionId,
    args.defaultLifecyclePolicy,
  );
  await tx.insert(workflowRun).values({
    id: request.anchorRunId,
    tenantId: request.tenantId,
    anchorRunId: request.anchorRunId,
    definitionId: approved.approval.definitionId,
    address: args.deploymentAddress,
    status: "deployed",
    lifecyclePolicy: lifecycle,
    expiresAt: lifecycleDeadline(createdAt, lifecycle.maxLifetime),
    createdAt,
  });
  // The deployment's run principal exists from deploy. It holds no hub
  // key, and the first trigger links it to the anchor.
  const runPrincipalCreated = await insertRunPrincipal(tx, {
    id: await deriveRunPrincipalId(request.tenantId, request.anchorRunId),
    tenantId: request.tenantId,
    runId: request.anchorRunId,
    createdAt,
  });
  if (!runPrincipalCreated) {
    throw new Error(
      `Deployment ${request.anchorRunId} already has a run principal`,
    );
  }
  await tx.insert(grant).values({
    id: generateId("grant"),
    tenantId: request.tenantId,
    principalId: request.sourceAuthorityPrincipalId,
    resource: `workflow-run:${request.anchorRunId}`,
    action: "read",
    effect: "allow",
    origin: "creator",
    createdAt,
    updatedAt: createdAt,
  });
  await args.launchSpecStore.create(
    {
      anchorRunId: request.anchorRunId,
      sessionId: request.sessionId,
      deploymentDomain: request.deploymentDomain,
      sourceAuthorityPrincipalId: request.sourceAuthorityPrincipalId,
      frozenApprovalBundle,
      grantSnapshot: approved.grantSnapshot,
      definitionArtifactId: approved.artifactId ?? null,
      sourceOfferingIds: [...request.sourceOfferingIds],
      defaultSourceOfferingId: request.defaultSourceOfferingId,
      placementHint: request.placementHint ?? null,
      actingForPrincipalId: args.actingFor?.principalId ?? null,
      tenantSidecarsOnly: args.actingFor?.tenantSidecarsOnly ?? false,
      createdAt,
    },
    tx,
  );
  await recordWorkflowDefinitionDeployed(tx, approved.approval);
  return { maxDisconnectedMs: lifecycleDurationMs(lifecycle.maxDisconnected) };
}

export function createWorkflowAllocationService({
  db,
  deploymentPlugins,
  probePlugins,
  preparedDeployer,
  workflowRunRepoStore,
  credentialCipher,
  probeCapabilityRules = [],
  allocationRouter,
  hubWebSocketUrl,
  defaultLifecyclePolicy,
  adapterManifest,
  sidecarMayHostWork,
  createAllocationId = randomAllocationId,
  createSidecarId = randomSidecarId,
  createToken = randomSidecarToken,
  connectTimeoutMs = DEFAULT_WORKFLOW_CONNECT_TIMEOUT_MS,
  operationTimeoutMs = DEFAULT_SIDECAR_OPERATION_TIMEOUT_MS,
  now = () => new Date(),
}: WorkflowAllocationServiceDeps): Required<WorkflowAllocationService> {
  const allocationStore = createSidecarAllocationStore(db, {
    getSidecarInventory: allocationRouter.getSidecarInventory,
  });
  const probeStore = createWorkflowProbeStore(db);
  const launchSpecStore = createWorkflowRunLaunchSpecStore(db);
  const currentAdapterManifestDigest = adapterManifestDigest(adapterManifest);
  const validatedProbeCapabilityRules =
    SidecarCapabilityRule.array()(probeCapabilityRules);

  if (validatedProbeCapabilityRules instanceof type.errors) {
    throw new Error(
      `Invalid workflow probe capability rules: ${validatedProbeCapabilityRules.summary}`,
    );
  }
  const configuredProbeCapabilityRules = validatedProbeCapabilityRules.map(
    (rule) => ({ ...rule }),
  );

  if (connectTimeoutMs <= 0) {
    throw new Error("connectTimeoutMs must be positive");
  }
  if (!Number.isSafeInteger(operationTimeoutMs) || operationTimeoutMs <= 0) {
    throw new Error("operationTimeoutMs must be a positive integer");
  }

  function matchingProvisioner(
    probe: WorkflowProbe,
  ): SidecarProvisioner | null {
    const provisioner = probePlugins.getProvisioner(probe.provisionerId);
    return provisioner !== null &&
      provisioner.apiVersion === probe.provisionerApiVersion &&
      provisioner.bindingFingerprint === probe.provisionerBindingFingerprint
      ? provisioner
      : null;
  }

  async function beginProbeRelease(
    probe: WorkflowProbe,
    failure?: { code: string; message: string },
  ): Promise<WorkflowProbe | null> {
    if (probe.status === "releasing") return probe;
    return probeStore.transition(
      probe.id,
      ["pending", "provisioning", "probing"],
      "releasing",
      {
        ...(failure !== undefined
          ? {
              failureCode: failure.code,
              failureMessage: failure.message,
            }
          : {}),
        now: now(),
      },
    );
  }

  const probeCleanupTasks = new Map<string, Promise<void>>();

  function finishProbeRelease(
    probe: WorkflowProbe,
    finalStatus: "succeeded" | "failed",
  ): Promise<void> {
    const existing = probeCleanupTasks.get(probe.id);
    if (existing !== undefined) return existing;
    const task = cleanUpProbe(probe, finalStatus);
    probeCleanupTasks.set(probe.id, task);
    const settled = () => {
      if (probeCleanupTasks.get(probe.id) === task)
        probeCleanupTasks.delete(probe.id);
    };
    void task.then(settled, settled);
    return task;
  }

  async function cleanUpProbe(
    probe: WorkflowProbe,
    finalStatus: "succeeded" | "failed",
  ): Promise<void> {
    const releasing = await probeStore.get(probe.id);
    if (releasing?.status === "succeeded" || releasing?.status === "failed")
      return;
    if (releasing?.status !== "releasing") {
      throw new Error(`Workflow probe ${probe.id} is not releasing`);
    }
    const sidecarId = releasing.sidecarId;
    if (sidecarId !== null) {
      const provisioner = matchingProvisioner(releasing);
      if (provisioner === null) {
        throw new Error(
          `Cannot clean up workflow probe ${releasing.id}: provisioner binding ${releasing.provisionerId} is unavailable`,
        );
      }
      const destroyed = parseDestroyResult(
        await runSidecarOperation(
          "Probe destroy",
          operationTimeoutMs,
          (signal) =>
            provisioner.destroy({
              signal,
              allocationId: releasing.id,
              generation: releasing.generation,
              sidecarId,
              ...(releasing.externalRef !== null
                ? { externalRef: releasing.externalRef }
                : {}),
            }),
        ),
      );
      if (destroyed.kind === "rejected") {
        throw new Error(
          `Provisioner ${provisioner.id} rejected probe cleanup: ${destroyed.message}`,
        );
      }
      if (destroyed.cleanup === "confirmed")
        await probeStore.retireSidecar({ sidecarId, now: now() });
      allocationRouter.detachAllocation({
        allocationId: releasing.id,
        generation: releasing.generation,
      });
    }
    const completed = await probeStore.transition(
      releasing.id,
      ["releasing"],
      finalStatus,
      { now: now() },
    );
    if (completed === null) {
      throw new Error(
        `Workflow probe ${releasing.id} changed before cleanup completed`,
      );
    }
    allocationRouter.retireAllocation({
      allocationId: releasing.id,
      generation: releasing.generation,
    });
  }

  async function releaseProbe(
    probe: WorkflowProbe,
    finalStatus: "succeeded" | "failed",
    failure?: { code: string; message: string },
  ): Promise<void> {
    const releasing = await beginProbeRelease(probe, failure);
    if (releasing === null) return;
    await finishProbeRelease(releasing, finalStatus);
  }

  async function createDeployment(args: {
    request: PrepareProvisionedWorkflowDeploymentArgs;
    approved: ApprovedWorkflowDefinition;
    provisioner: SidecarProvisioner;
    /** Probe capacity to turn into the deployment's allocation, if any. */
    adoptedProbe: WorkflowProbe | null;
    adapterManifestDigest: string;
    actingFor: ActingFor | null;
  }): Promise<PreparedProvisionedWorkflowDeployment> {
    const { request, approved, provisioner, adoptedProbe } = args;
    const probeSidecarId = adoptedProbe?.sidecarId ?? null;
    if (adoptedProbe !== null && probeSidecarId === null) {
      throw new Error(
        `Workflow probe ${adoptedProbe.id} has no sidecar to adopt`,
      );
    }
    const allocationId = adoptedProbe?.id ?? createAllocationId();
    const deploymentAddress = formatRunAddress(
      request.anchorRunId,
      request.deploymentDomain,
    );

    const persistDeployment = async (tx: DBExecutor) => {
      const createdAt = now();
      const { maxDisconnectedMs } = await persistWorkflowDeployment(tx, {
        request,
        approved,
        deploymentAddress,
        defaultLifecyclePolicy,
        launchSpecStore,
        createdAt,
        actingFor: args.actingFor,
      });
      if (adoptedProbe !== null) {
        if (probeSidecarId === null) {
          throw new Error(`Workflow probe ${adoptedProbe.id} lost its sidecar`);
        }
        await allocationStore.createAdopted(
          {
            id: allocationId,
            anchorRunId: request.anchorRunId,
            tenantId: request.tenantId,
            provisionerId: provisioner.id,
            provisionerApiVersion: provisioner.apiVersion,
            provisionerBindingFingerprint: provisioner.bindingFingerprint,
            sidecarId: probeSidecarId,
            adapterManifestDigest: args.adapterManifestDigest,
            generation: adoptedProbe.generation,
            ...(adoptedProbe.externalRef !== null
              ? { externalRef: adoptedProbe.externalRef }
              : {}),
            connectDeadline: new Date(createdAt.getTime() + connectTimeoutMs),
            maxDisconnectedMs,
            now: createdAt,
          },
          tx,
        );
        const completed = await probeStore.transition(
          adoptedProbe.id,
          ["probing"],
          "succeeded",
          { now: createdAt, tx },
        );
        if (completed === null) {
          throw new Error(
            `Workflow probe ${adoptedProbe.id} changed before adoption`,
          );
        }
      } else {
        await allocationStore.createPending(
          {
            id: allocationId,
            anchorRunId: request.anchorRunId,
            tenantId: request.tenantId,
            provisionerId: provisioner.id,
            provisionerApiVersion: provisioner.apiVersion,
            provisionerBindingFingerprint: provisioner.bindingFingerprint,
            adapterManifestDigest: args.adapterManifestDigest,
            maxDisconnectedMs,
            now: createdAt,
          },
          tx,
        );
      }
    };

    const inventoryDeadline = performance.now() + connectTimeoutMs;
    for (;;) {
      try {
        await db.transaction(persistDeployment);
        break;
      } catch (error) {
        if (
          adoptedProbe === null ||
          !(error instanceof SidecarInventoryUnavailableError)
        )
          throw error;
        // The creation transaction has rolled back before we wait. A timeout
        // must never release the probe while an adoption can still commit.
        const remaining = Math.ceil(inventoryDeadline - performance.now());
        const timeout = new SidecarOperationTimeoutError(
          "Probe adoption inventory",
          connectTimeoutMs,
          { cause: error },
        );
        if (remaining <= 0) throw timeout;
        try {
          await runSidecarOperation(
            "Probe adoption inventory",
            remaining,
            (signal) =>
              allocationRouter.waitForSidecarInventory(error.sidecarId, signal),
          );
        } catch (cause) {
          if (cause instanceof SidecarOperationTimeoutError) throw timeout;
          throw cause;
        }
      }
    }

    return {
      anchorRunId: request.anchorRunId,
      deploymentAddress,
      allocationId,
      status: "pending",
    };
  }

  // Each request mints its own anchor, so nothing else ever removes the repo of
  // one whose rows never landed. A transaction can throw after its commit landed
  // when the ack is lost, and that deployment deploys from this repo, so the
  // repo is removed only if no row names it. A Hub crash before the rows land
  // still leaves the repo behind.
  async function discardUnclaimedStepStateSeeds(
    request: PrepareProvisionedWorkflowDeploymentArgs,
  ): Promise<void> {
    try {
      const anchor = await db.query.workflowRun.findFirst({
        where: eq(workflowRun.id, request.anchorRunId),
        columns: { id: true },
      });
      if (anchor !== undefined) return;
      await removeStepStateSeeds({
        repoStore: workflowRunRepoStore,
        deploymentAddress: formatRunAddress(
          request.anchorRunId,
          request.deploymentDomain,
        ),
      });
    } catch (cause) {
      logger.error`removing imported step state for ${request.anchorRunId} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
    }
  }

  // Keeps the caller's error.
  async function releaseFailedProbe(
    probe: WorkflowProbe | null,
    error: unknown,
  ): Promise<void> {
    if (probe === null) return;
    try {
      await releaseProbe(probe, "failed", {
        code: "probe_failed",
        message: error instanceof Error ? error.message : String(error),
      });
    } catch {
      // The durable `releasing` row remains discoverable for periodic cleanup.
    }
  }

  // Places a probe as a deployment of the source would be placed, and gates
  // its answer. On success the caller owns the returned probe and releases
  // it.
  async function probeWorkflowSource(
    args: ProbeWorkflowArgs,
    options: {
      readonly anchorRunId?: string;
      readonly approvals: ProbeApprovalPolicy;
    },
  ): Promise<ProbedWorkflowSource> {
    const resolution = await resolveActingFor(db, {
      tenantId: args.tenantId,
      deployerId: args.sourceAuthorityPrincipalId,
      placementHint: args.placementHint,
    });
    if (!resolution.ok) {
      throw new WorkflowProvisioningError(
        "registered_sidecar_not_allowed",
        resolution.message,
      );
    }
    const { actingFor } = resolution;
    const placementPrincipalId = deploymentPlacedFor({
      placementHint: args.placementHint ?? null,
      deployerId: args.sourceAuthorityPrincipalId,
      actingForId: actingFor?.principalId ?? null,
    });
    const placementHintField =
      args.placementHint !== undefined
        ? { placementHint: args.placementHint }
        : {};
    const chooseProvisioner: ChooseProvisioner = (
      plugins,
      purpose,
      policy,
      attempts,
    ) =>
      runSidecarOperation(
        "Sidecar provisioner choice",
        operationTimeoutMs,
        (signal) =>
          plugins.selectProvisioner(policy, {
            purpose,
            tenantId: args.tenantId,
            ...(options.anchorRunId !== undefined
              ? { anchorRunId: options.anchorRunId }
              : {}),
            principalId: placementPrincipalId,
            ...placementHintField,
            signal,
            attempts,
          }),
      );
    // Read again before each choice that follows a failed probe ensure: the
    // policy can change while an attempt runs. The deployment is matched
    // against the newest read.
    let tenantPolicies = await resolveTenantSidecarCapabilityPolicies(
      db,
      args.tenantId,
    );
    const probePolicy = (): EffectiveSidecarCapabilityPolicy => ({
      tenantPolicies,
      probeRules: configuredProbeCapabilityRules,
      workflowRules: [],
    });
    const probeAttempts: SidecarProvisionerAttempt[] = [];
    const firstProbeProvisioner = selectProvisioner(
      await chooseProvisioner(probePlugins, "probe", probePolicy(), []),
    );
    const digest = await currentAdapterManifestDigest;
    // The probe is assigned inside a closure, which TypeScript does not track,
    // so a plain `let` would stay narrowed to `null` below.
    const probeHolder: { current: WorkflowProbe | null } = { current: null };

    // Each call uses its own probe row, so a failed one keeps the binding its
    // cleanup needs.
    async function ensureProbe(
      probeProvisioner: SidecarProvisioner,
    ): Promise<
      | { probing: WorkflowProbe; target: AllocatedSidecarTarget }
      | ProbeEnsureFailure
    > {
      const probeId = createAllocationId();
      probeHolder.current = await probeStore.create({
        id: probeId,
        tenantId: args.tenantId,
        principalId: placementPrincipalId,
        tenantSidecarsOnly: actingFor?.tenantSidecarsOnly ?? false,
        definitionAssetId: args.definitionAssetId,
        source: args.source,
        entry: args.entry,
        ...(args.pin !== undefined ? { pin: args.pin } : {}),
        provisionerId: probeProvisioner.id,
        provisionerApiVersion: probeProvisioner.apiVersion,
        provisionerBindingFingerprint: probeProvisioner.bindingFingerprint,
        adapterManifestDigest: digest,
        now: now(),
      });

      const token = createToken();
      const sidecarId = createSidecarId();
      const bound = await probeStore.bindSidecar({
        probeId,
        sidecarId,
        tokenHashSha256: await sha256(token),
        now: now(),
      });
      if (bound === null) {
        throw new Error(
          `Workflow probe ${probeId} changed before provisioning`,
        );
      }
      probeHolder.current = bound;
      const target: AllocatedSidecarTarget = {
        allocationId: bound.id,
        generation: bound.generation,
      };
      allocationRouter.fenceAllocation(bound.id, bound.generation);
      let ensured: EnsureSidecarResult;
      try {
        ensured = parseEnsureResult(
          await runSidecarOperation(
            "Probe ensure",
            operationTimeoutMs,
            (signal) =>
              probeProvisioner.ensure({
                signal,
                allocationId: bound.id,
                generation: bound.generation,
                tenantId: bound.tenantId,
                // The provisioner contract treats this as an opaque owner id. A
                // probe has no workflow run, so its own id is the honest owner.
                anchorRunId: bound.id,
                principalId: placementPrincipalId,
                ...placementHintField,
                sidecarId,
                token,
                hubWebSocketUrl,
                ...(adapterManifest !== undefined ? { adapterManifest } : {}),
              }),
          ),
        );
      } catch (error) {
        return {
          code: "ensure_failed",
          message: error instanceof Error ? error.message : String(error),
          retryable: true,
          probe: bound,
          error,
        };
      }
      if (ensured.kind === "rejected") {
        // A rejected ensure started nothing.
        await probeStore.retireSidecar({ sidecarId, now: now() });
        return {
          code: ensured.code,
          message: ensured.message,
          retryable: ensured.retryable,
          probe: bound,
          error: new WorkflowProvisioningError(ensured.code, ensured.message),
        };
      }
      let probing: WorkflowProbe | null;
      try {
        probing = await probeStore.markProbing({
          probeId,
          ...(ensured.sidecarId !== undefined
            ? { sidecarId: ensured.sidecarId }
            : {}),
          ...(ensured.externalRef !== undefined
            ? { externalRef: ensured.externalRef }
            : {}),
          ...(ensured.scope !== undefined ? { scope: ensured.scope } : {}),
          now: now(),
        });
      } catch (error) {
        if (!(error instanceof SidecarReuseRejectedError)) throw error;
        return {
          code: "sidecar_reuse_rejected",
          message: error.message,
          retryable: true,
          probe: bound,
          error,
        };
      }
      if (probing === null) {
        throw new Error(`Workflow probe ${probeId} changed after provisioning`);
      }
      probeHolder.current = probing;
      return { probing, target };
    }

    async function getProbeTarget(): Promise<AllocatedSidecarTarget> {
      let probeProvisioner = firstProbeProvisioner;
      for (;;) {
        const ensured = await ensureProbe(probeProvisioner);
        if ("probing" in ensured) {
          const { probing, target } = ensured;
          await runSidecarOperation(
            "Probe connection",
            connectTimeoutMs,
            async (signal) => {
              if (probing.sidecarId !== null) {
                // Joining a reused connection may wait behind its existing work.
                // That wait belongs to the same deadline as readiness.
                await allocationRouter.syncSidecar(probing.sidecarId, signal);
              }
              signal.throwIfAborted();
              await allocationRouter.waitForAllocatedSidecar(
                target,
                connectTimeoutMs,
                undefined,
                signal,
              );
            },
          );
          return target;
        }

        const { error, probe: failedProbe, ...failure } = ensured;
        probeAttempts.push({ provisionerId: probeProvisioner.id, ...failure });
        if (probeAttempts.length >= MAX_ENSURE_ATTEMPTS) throw error;
        tenantPolicies = await resolveTenantSidecarCapabilityPolicies(
          db,
          args.tenantId,
        );
        const selection = await chooseProvisioner(
          probePlugins,
          "probe",
          probePolicy(),
          probeAttempts,
        );
        if (!selection.ok && selection.reason === "declined") throw error;
        probeProvisioner = selectProvisioner(selection);
        // Cleanup of the failed probe is left to the releasing-probe sweep, so
        // a provisioner slow to destroy does not hold up the next one.
        await beginProbeRelease(failedProbe, failure);
      }
    }

    try {
      let resultRecorded = false;
      // Set inside a closure, like the probe holder above.
      const answer: { custodian: SidecarCustodian | null } = {
        custodian: null,
      };
      const approved = await preparedDeployer.installAndApproveWorkflowSource({
        tenantId: args.tenantId,
        source: args.source,
        entry: args.entry,
        ...(args.pin !== undefined ? { pin: args.pin } : {}),
        definitionAssetId: args.definitionAssetId,
        approvals: options.approvals,
        getProbeTarget,
        onProbeResult: async (result) => {
          const probe = probeHolder.current;
          if (probe === null)
            throw new Error("Probe result arrived without probe capacity");
          if (
            (await probeStore.recordResult(probe.id, result, now())) === null
          ) {
            throw new Error(
              `Workflow probe ${probe.id} changed before result persistence`,
            );
          }
          resultRecorded = true;
          if (probe.sidecarId === null) {
            throw new Error(`Workflow probe ${probe.id} has no sidecar`);
          }
          answer.custodian = await readSidecarCustodian(db, probe.sidecarId);
        },
        // Only the operator's machines are trusted to report honestly; any
        // other answer is relied on by this request alone.
        probeShareable: () => answer.custodian?.kind === "operator",
        // A registered sidecar's probe is never shared, so it holds up no one.
        claimProbeCache: registeredSidecarHint(args.placementHint) === null,
      });
      if (probeHolder.current !== null && !resultRecorded) {
        throw new Error(
          "Workflow probe completed without persisting its result",
        );
      }
      if (!approved.approval.ok) {
        throw new Error(
          "probeWorkflowSource: install did not yield an approved definition",
        );
      }
      return {
        approved: { ...approved, approval: approved.approval },
        probe: probeHolder.current,
        // No custodian means the cache answered, and it holds only operator
        // answers.
        answeredBy: answer.custodian ?? { kind: "operator" },
        actingFor,
        tenantPolicies,
        adapterManifestDigest: digest,
        chooseProvisioner,
      };
    } catch (error) {
      await releaseFailedProbe(probeHolder.current, error);
      throw error;
    }
  }

  async function reviewedVersion(
    args: PrepareProvisionedWorkflowDeploymentArgs,
    definitionVersionId: string,
  ): Promise<ReviewedDefinitionVersion> {
    const version = await loadProbedDefinitionVersion(
      db,
      args.tenantId,
      definitionVersionId,
    );
    if (version === null) {
      throw new WorkflowProvisioningError(
        "definition_version_not_found",
        `Probed definition version ${definitionVersionId} not found`,
      );
    }
    if (version.assetId !== args.definitionAssetId) {
      throw new WorkflowProvisioningError(
        "definition_version_mismatch",
        `Definition version ${definitionVersionId} is of another workflow asset`,
      );
    }
    return {
      kind: "reviewed-version",
      wireHash: version.wireHash,
      grantSnapshot: version.grantSnapshot,
    };
  }

  async function probeWorkflow(
    args: ProbeWorkflowArgs,
  ): Promise<WorkflowProbeAnswer> {
    const probed = await probeWorkflowSource(args, {
      approvals: APPROVE_PROBED,
    });
    let version: ProbedWorkflowDefinitionVersion | null;
    try {
      const { definitionVersionId } = probed.approved.approval;
      version = await loadProbedDefinitionVersion(
        db,
        args.tenantId,
        definitionVersionId,
      );
      if (version === null) {
        throw new Error(
          `Definition version ${definitionVersionId} missing after its probe`,
        );
      }
    } catch (error) {
      await releaseFailedProbe(probed.probe, error);
      throw error;
    }
    if (probed.probe !== null) {
      // The version stands either way; the releasing-probe sweep retries a
      // cleanup that fails here.
      try {
        await releaseProbe(probed.probe, "succeeded");
      } catch (error) {
        logger.warn`releasing workflow probe ${probed.probe.id} failed: ${error instanceof Error ? error.message : String(error)}`;
      }
    }
    return { version, answeredBy: probed.answeredBy };
  }

  async function prepareProvisionedDeployment(
    args: PrepareProvisionedWorkflowDeploymentArgs,
  ): Promise<PreparedProvisionedWorkflowDeployment> {
    if (args.sourceOfferingIds.length === 0) {
      throw new WorkflowProvisioningError(
        "invalid_source_offerings",
        "Provisioned workflow deployment requires at least one catalog offering",
      );
    }
    if (!args.sourceOfferingIds.includes(args.defaultSourceOfferingId)) {
      throw new WorkflowProvisioningError(
        "invalid_source_offerings",
        "The default source offering must be present in the source offering chain",
      );
    }

    const sourceCheck = await resolveSourcesByOfferingIds(
      db,
      args.tenantId,
      args.sourceOfferingIds,
      credentialCipher,
    );
    if (!sourceCheck.ok) {
      throw new WorkflowProvisioningError(
        "source_offering_unavailable",
        `Catalog offering ${sourceCheck.offeringId} cannot be used by the deployment authority`,
      );
    }

    const defaultSource = sourceCheck.sources.find(
      (source) => source.id === args.defaultSourceOfferingId,
    );
    if (defaultSource === undefined) {
      throw new WorkflowProvisioningError(
        "invalid_source_offerings",
        `Default offering ${args.defaultSourceOfferingId} was not resolved for deployment ${args.anchorRunId}`,
      );
    }
    const probed = await probeWorkflowSource(args, {
      anchorRunId: args.anchorRunId,
      approvals:
        args.definitionVersionId === undefined
          ? APPROVE_PROBED
          : await reviewedVersion(args, args.definitionVersionId),
    });
    const { approved, actingFor } = probed;
    let stepStateWriteStarted = false;
    try {
      let registeredWork: SidecarWork | undefined;
      if (
        actingFor !== null &&
        registeredSidecarHint(args.placementHint) !== null
      ) {
        const work = {
          tenantId: args.tenantId,
          ...actingFor,
          ...(await readDelegatedCreator(db, {
            tenantId: args.tenantId,
            definitionId: approved.approval.definitionId,
            requirements: approved.grantSnapshot.grantRequirements,
          })),
        };
        registeredWork = work;
        if (!registeredSidecarMayRun(work))
          throw new WorkflowProvisioningError(
            "registered_sidecar_not_allowed",
            work.tenantSidecarsOnly
              ? "This workflow delegates its creator's authority, so it may run only on its creator's own sidecar, where nothing deployed from a tenant's sidecar may run"
              : "This workflow delegates its creator's authority, so it may run on a registered sidecar only for its creator",
          );
      }
      const config = createProvisionedHarnessConfig({
        anchorRunId: args.anchorRunId,
        deploymentDomain: args.deploymentDomain,
        sessionId: args.sessionId,
        sources: sourceCheck.sources,
        defaultSource: defaultSource.id,
      });
      const stepSources = buildInertProjectionStepSources({
        projection: approved.projection,
        config,
        operatorApprovals: approved.approval.approvedSurface,
      });
      const referencedDefinitions = buildReferencedWorkflowSourcePins({
        projection: approved.projection,
        config,
        operatorApprovals: approved.approval.approvedSurface,
      });
      const stepStateSeeds =
        args.stepState === undefined
          ? null
          : buildStepStateSeeds({
              projection: approved.projection,
              sources: stepSources,
              referencedDefinitions,
              runId: args.anchorRunId,
              stepState: args.stepState,
              uidValidity: now().getTime(),
            });
      if (stepStateSeeds?.ok === false) {
        throw new WorkflowProvisioningError(
          "invalid_step_state",
          stepStateSeeds.reason,
        );
      }
      const deploymentProvisioner = selectProvisioner(
        await probed.chooseProvisioner(
          deploymentPlugins,
          "deployment",
          deploymentCapabilityPolicy(
            probed.tenantPolicies,
            approved.projection,
          ),
          [],
        ),
      );
      const probe = probed.probe;
      // The probe was placed before its result named whose authority the
      // deployment delegates, and its sidecar may have been revoked since, so
      // it may be one the deployment may not run on. The deployment is then
      // placed as after a cache hit.
      const adoptedProbe =
        probe !== null &&
        deploymentProvisioner.id === probe.provisionerId &&
        deploymentProvisioner.apiVersion === probe.provisionerApiVersion &&
        deploymentProvisioner.bindingFingerprint ===
          probe.provisionerBindingFingerprint &&
        (registeredWork === undefined ||
          (probe.sidecarId !== null &&
            custodianMayRun(
              await readSidecarCustodian(db, probe.sidecarId),
              registeredWork,
            ) &&
            (await sidecarMayHostWork(probe.sidecarId))))
          ? probe
          : null;
      if (probe !== null && adoptedProbe === null) {
        await releaseProbe(probe, "succeeded");
      }
      // Seeded before the deployment's rows exist: the reconciler deploys
      // from them, and that deploy restores this history onto the sidecar.
      if (stepStateSeeds !== null) {
        stepStateWriteStarted = true;
        try {
          await writeStepStateSeeds({
            repoStore: workflowRunRepoStore,
            deploymentAddress: formatRunAddress(
              args.anchorRunId,
              args.deploymentDomain,
            ),
            files: stepStateSeeds.files,
          });
        } catch (cause) {
          // A storage error names the Hub's own paths, so the caller gets a
          // fixed message and the cause stays in the log.
          logger.error`storing imported step state for ${args.anchorRunId} failed: ${cause instanceof Error ? cause.message : String(cause)}`;
          throw new WorkflowProvisioningError(
            "step_state_unwritable",
            "The imported step state could not be stored",
            { cause },
          );
        }
      }
      return await createDeployment({
        request: args,
        approved,
        provisioner: deploymentProvisioner,
        adoptedProbe,
        adapterManifestDigest: probed.adapterManifestDigest,
        actingFor,
      });
    } catch (error) {
      await releaseFailedProbe(probed.probe, error);
      if (stepStateWriteStarted) await discardUnclaimedStepStateSeeds(args);
      throw error;
    }
  }

  async function deployReadyAllocation(
    allocation: SidecarAllocation,
    reconciliation: SidecarReconciliationContext,
  ): Promise<DeployWorkflowDefinitionResult | null> {
    reconciliation.signal.throwIfAborted();
    if (
      allocation.status !== "allocated" ||
      allocation.ensureAcceptedGeneration !== allocation.generation
    ) {
      throw new Error(
        `Allocation ${allocation.id} generation ${String(allocation.generation)} is not accepted for deployment`,
      );
    }
    const allocationTarget = {
      allocationId: allocation.id,
      generation: allocation.generation,
    };
    const anchor = await db.query.workflowRun.findFirst({
      where: eq(workflowRun.id, allocation.anchorRunId),
      columns: {
        definitionId: true,
        status: true,
        expiresAt: true,
        cancellationRequestedAt: true,
      },
    });
    if (anchor === undefined) {
      throw new Error(`Allocation ${allocation.id} has no workflow anchor run`);
    }
    if (!canExecuteWorkflowRun(anchor, now())) return null;
    // The run principal holds a key once this generation's first deploy
    // completed.
    const initialized =
      (await loadRunPrincipalActiveKey(
        db,
        allocation.tenantId,
        allocation.anchorRunId,
      )) !== null;
    if (await allocationRouter.isAllocatedWorkflowActive(allocationTarget)) {
      if (initialized) return null;
      throw new SessionLaunchError(
        new Error(
          `Allocation ${allocation.id} has an active workflow without a completed initialization key`,
        ),
        true,
      );
    }
    const stopped =
      allocationRouter.reportedDeploymentFailure(allocationTarget);
    if (stopped !== undefined) {
      // The stopped copy may still be pushing history it committed. Failing
      // the runs first would overwrite an outcome it recorded, so the Hub
      // waits for that history for a while, then fails without it.
      const history =
        await allocationRouter.stoppedDeploymentHistory(allocationTarget);
      if (history === undefined || history.unreceived === null)
        throw new SidecarDeploymentStoppedError(stopped);
      const giveUpAt = history.reportedAt.getTime() + WORKFLOW_HISTORY_WAIT_MS;
      if (now().getTime() < giveUpAt) {
        throw new SidecarDeploymentHistoryPendingError(
          history.unreceived,
          new Date(
            Math.min(giveUpAt, now().getTime() + STOPPED_HISTORY_POLL_MS),
          ),
        );
      }
      throw new SidecarDeploymentStoppedError(
        `${stopped}; history it committed that the Hub never received is lost: ${history.unreceived}`,
      );
    }
    // The key commits only once the first deploy completed, so a connected
    // sidecar that did not report the deployment no longer holds it.
    if (initialized) {
      throw new SidecarDeploymentMissingError(
        allocation.id,
        allocation.generation,
      );
    }
    try {
      if (anchor.definitionId === null) {
        throw new Error(
          `Allocation ${allocation.id} anchor run has no frozen workflow definition`,
        );
      }
      const spec = await launchSpecStore.get(allocation.anchorRunId);
      if (spec === null) {
        throw new Error(
          `Allocation ${allocation.id} has no workflow launch specification`,
        );
      }
      // The frozen bundle deploys verbatim -- no re-probe. Rehydrate the
      // approval hand-off from it: the persisted flat item list is partitioned
      // back into the gate's `ApprovalSet`, and the frozen definition id is the
      // anchor's own (set at prepare time from this freeze).
      const bundle = spec.frozenApprovalBundle;
      const approved: DeployPreparedCodeSourcedWorkflowParams["approved"] = {
        approval: {
          ok: true,
          definitionId: anchor.definitionId,
          approvedWireHash: bundle.approvedWireHash,
          approvedSurface: approvalSetFromItems(bundle.approvedGrants),
          projection: bundle.projection,
        },
        projection: bundle.projection,
        closure: bundle.closure,
        ...(bundle.assetCommitSha !== undefined
          ? { assetCommitSha: bundle.assetCommitSha }
          : {}),
      };
      // Re-resolve the inference chain from the catalog at launch time -- the
      // launch spec stores offering ids, never resolved sources, so a rotated
      // credential is picked up here and no secret was ever persisted.
      const resolved = await resolveSourcesByOfferingIds(
        db,
        allocation.tenantId,
        spec.sourceOfferingIds,
        credentialCipher,
      );
      if (!resolved.ok) {
        throw new Error(
          `Catalog offering ${resolved.offeringId} is unavailable for allocation ${allocation.id}`,
        );
      }
      const defaultSource = resolved.sources.find(
        (source) => source.id === spec.defaultSourceOfferingId,
      );
      if (defaultSource === undefined) {
        throw new Error(
          `Default offering ${spec.defaultSourceOfferingId} was not resolved for allocation ${allocation.id}`,
        );
      }
      const config = createProvisionedHarnessConfig({
        anchorRunId: allocation.anchorRunId,
        deploymentDomain: spec.deploymentDomain,
        sessionId: spec.sessionId,
        sources: resolved.sources,
        defaultSource: defaultSource.id,
      });

      reconciliation.signal.throwIfAborted();
      return await preparedDeployer.deployPreparedCodeSourcedWorkflow({
        reconciliation,
        tenantId: allocation.tenantId,
        anchorRunId: allocation.anchorRunId,
        deploymentDomain: spec.deploymentDomain,
        agentAddress: config.agentAddress,
        source: bundle.source,
        approved,
        config,
        allocationTarget,
        credentialCipher,
      });
    } catch (error) {
      // Keep capacity refusals terminal and leave uncertain deploys and lost
      // leases to reconciliation. Only other pre-deploy failures may retry.
      if (
        error instanceof DeploymentRejectedError ||
        (error instanceof SessionLaunchError && error.leakedAgent) ||
        reconciliation.signal.aborted
      )
        throw error;
      throw new SidecarFirstDeployError(error);
    }
  }

  function cleanupFinalStatus(probe: WorkflowProbe): "succeeded" | "failed" {
    return probe.failureCode === null ? "succeeded" : "failed";
  }

  async function reconcileReleasingProbes(): Promise<void> {
    const failures: unknown[] = [];
    for (const probe of await probeStore.listReleasing()) {
      try {
        await releaseProbe(probe, cleanupFinalStatus(probe));
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(
        failures,
        "Failed to clean up releasing workflow probes",
      );
    }
  }

  async function initialize(): Promise<void> {
    const failures: unknown[] = [];
    for (const probe of await probeStore.listActive()) {
      try {
        await beginProbeRelease(
          probe,
          probe.status === "releasing"
            ? undefined
            : {
                code: "probe_interrupted",
                message: "Hub restarted before the workflow probe completed",
              },
        );
      } catch (error) {
        failures.push(error);
      }
    }
    if (failures.length > 0) {
      throw new AggregateError(
        failures,
        "Failed to mark interrupted workflow probes for cleanup",
      );
    }
  }

  return {
    initialize,
    reconcileReleasingProbes,
    probeWorkflow,
    prepareProvisionedDeployment,
    deployReadyAllocation,
  };
}
