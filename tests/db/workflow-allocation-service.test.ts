import {
  afterAll,
  beforeAll,
  beforeEach,
  describe,
  expect,
  spyOn,
  test,
} from "bun:test";

import { createEnvKeyCredentialCipher } from "@intx/crypto";
import {
  createSidecarAllocationStore,
  createWorkflowProbeStore,
  createWorkflowRunLaunchSpecStore,
  createWorkflowDefinitionArtifactStore,
  loadProbedDefinitionVersion,
  SidecarInventoryUnavailableError,
} from "@intx/db";
import {
  asset,
  principal,
  principalKey,
  sidecar,
  sidecarAllocation,
  tenant,
  workflowDefinition,
  workflowDefinitionVersion,
  workflowProbe,
  workflowRun,
  workflowRunLaunchSpec,
} from "@intx/db/schema";
import { deriveRunPrincipalId } from "@intx/hub-common";
import { and, eq, sql } from "drizzle-orm";
import {
  createDbFrozenApprovalWriter,
  createDeploymentForResolver,
  createSidecarCredentialResolver,
  createSidecarPluginRegistry,
  createSidecarRouter,
  createWorkflowAllocationService,
  ensureWorkflowDefinitionForAsset,
  installAndApproveWorkflowDefinition,
  SessionLaunchError,
  WorkflowProvisioningError,
  workflowRunStepSeedPath,
  type InstallAndApproveWorkflowSourceParams,
  type ProbeApprovalPolicy,
  type SidecarProvisioner,
  type SidecarProvisionerChooser,
} from "@intx/hub-sessions";
import {
  adapterManifestDigest,
  credentialAad,
  type CredentialBinding,
  type GrantRequirement,
  type GrantWalkSnapshot,
  type SidecarCapabilityRule,
  type StepStateSnapshot,
  type WorkflowLifecycleDefaults,
} from "@intx/types";
import type { WorkflowDefinitionAssetSource } from "@intx/types/workflow-sources";
import { computeWireDefinitionHash } from "@intx/types/wire-definition-hash";
import { HUB_CREDENTIAL_HANDLE } from "@intx/types/credential-delivery";
import {
  DEFAULT_SIDECAR_CAPACITY,
  DeploymentRejectedError,
  type WorkflowProjectionDefinition,
} from "@intx/types/sidecar";
import {
  approvalSetFromItems,
  collectHubConsumers,
  createApprovalSet,
} from "@intx/workflow-deploy";
import {
  createTestDb,
  harnessDbEnvAvailable,
  type TestDb,
} from "@intx/test-harness/db-harness";
import {
  seedAsset,
  seedCredential,
  seedModel,
  seedModelOffering,
  seedModelProvider,
  seedPrincipal,
  seedProvider,
  seedRunPrincipalKey,
  seedTenants,
  seedWorkflowRun,
  seedWorkflowRunLaunchSpec,
} from "@intx/test-harness/seed";
import { workflowRunRepoIdForAddress } from "@intx/types/workflow-run-id";
import { formatRunAddress } from "@intx/types/agent-address";

const TEST_DEFAULT_LIFECYCLE_POLICY: WorkflowLifecycleDefaults = {
  maxLifetime: "7d",
  maxDisconnected: "15m",
  capacityRetention: { completed: "30m", failed: "24h", cancelled: "1h" },
};

const TENANT_ID = "tnt-workflow-probe";
const PRINCIPAL_ID = "prn-workflow-probe";
const ASSET_ID = "ast-workflow-probe";
const DEFINITION_ID = "wfd-workflow-probe";
const DEFINITION_VERSION_ID = "wdv-workflow-probe";
const OFFERING_ID = "mof-workflow-probe";
const CREDENTIAL_ID = "cred-workflow-probe";
const CREDENTIAL_SECRET = "probe-test-secret";
const CIPHER = createEnvKeyCredentialCipher(new Uint8Array(32).fill(7));
const MANIFEST_DIGEST = "1".repeat(64);
const ADAPTER_MANIFEST = [
  {
    provider: "openai-responses",
    specifier: "@corbits/openai-responses",
    export: "createAdapter",
  },
];
const SOURCE: WorkflowDefinitionAssetSource = {
  kind: "asset",
  assetId: ASSET_ID,
  package: {
    format: "source",
    commitSha: "c0ffee".padEnd(40, "0"),
  },
};

// What a probe answers beyond the empty workflow `probeResult` describes.
type ReportedProbe = {
  readonly perStep: GrantWalkSnapshot["perStep"];
  readonly grantRequirements: GrantWalkSnapshot["grantRequirements"];
  readonly credentialBindings: readonly CredentialBinding[];
  readonly steps: Pick<WorkflowProjectionDefinition, "stepOrder" | "steps">;
};

type ProbeSharing = { readonly shareable: boolean; readonly claim: boolean };

// No sidecar these tests place on was revoked.
const EVERY_SIDECAR_MAY_HOST_WORK = async () => true;

const UNUSED_WORKFLOW_RUN_REPO_STORE = {
  writeTree: () => {
    throw new Error("this test imports no step state");
  },
  removeRepo: () => {
    throw new Error("this test imports no step state");
  },
};

function projection(capabilities: readonly SidecarCapabilityRule[] = []) {
  return {
    id: "wf-probed",
    triggers: [],
    stepOrder: [],
    steps: {},
    ...(capabilities.length > 0
      ? { sidecarPlacement: { capabilities: [...capabilities] } }
      : {}),
  };
}

function probeResult(capabilities: readonly SidecarCapabilityRule[] = []) {
  return {
    projection: projection(capabilities),
    grants: [] as string[],
    grantWalkSnapshot: { perStep: [], grantRequirements: [] },
    wireHash: "a".repeat(64),
  };
}

describe.skipIf(!harnessDbEnvAvailable())(
  "workflow probe allocation (real DB)",
  () => {
    let h: TestDb;

    beforeAll(async () => {
      h = await createTestDb();
    });

    afterAll(async () => {
      await h.close();
    });

    beforeEach(async () => {
      await h.reset();
      await seedTenants(h.db, [{ id: TENANT_ID }]);
      await seedPrincipal(h.db, {
        id: PRINCIPAL_ID,
        tenantId: TENANT_ID,
        kind: "user",
      });
      await seedAsset(h.db, {
        id: ASSET_ID,
        tenantId: TENANT_ID,
        kind: "workflow",
        name: "workflow-probe",
        creatorPrincipalId: PRINCIPAL_ID,
      });
      await seedProvider(h.db, {
        id: "prv-workflow-probe",
        tenantId: TENANT_ID,
        name: "credential-provider",
      });
      await seedCredential(h.db, {
        id: CREDENTIAL_ID,
        tenantId: TENANT_ID,
        providerId: "prv-workflow-probe",
        name: "credential",
        secret: await CIPHER.encrypt(
          CREDENTIAL_SECRET,
          credentialAad(CREDENTIAL_ID, "secret"),
        ),
      });
      await seedModel(h.db, {
        id: "mdl-workflow-probe",
        tenantId: TENANT_ID,
        canonicalName: "opus",
      });
      await seedModelProvider(h.db, {
        id: "mpv-workflow-probe",
        tenantId: TENANT_ID,
        name: "anthropic",
        credentialId: CREDENTIAL_ID,
      });
      await seedModelOffering(h.db, {
        id: OFFERING_ID,
        tenantId: TENANT_ID,
        modelId: "mdl-workflow-probe",
        providerId: "mpv-workflow-probe",
      });
    });

    function makeProvisioner(args: {
      id: string;
      capabilities?: SidecarProvisioner["capabilities"];
      ensureCalls: unknown[];
      destroyCalls: unknown[];
    }): SidecarProvisioner {
      return {
        id: args.id,
        apiVersion: 2,
        bindingFingerprint: `${args.id}:v1`,
        capabilities: args.capabilities ?? [],
        async ensure(request) {
          args.ensureCalls.push(request);
          return { kind: "accepted", externalRef: `${args.id}-external` };
        },
        async destroy(request) {
          args.destroyCalls.push(request);
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      };
    }

    function sharedPluginPools(provisioners: readonly SidecarProvisioner[]) {
      const plugins = createSidecarPluginRegistry({ provisioners });
      return { deploymentPlugins: plugins, probePlugins: plugins };
    }

    async function freeze(
      params: InstallAndApproveWorkflowSourceParams,
      capabilities: readonly SidecarCapabilityRule[] = [],
      beforeProbeResult?: () => Promise<void>,
      grantRequirements: readonly GrantRequirement[] = [],
    ) {
      await params.getProbeTarget();
      await beforeProbeResult?.();
      const result = probeResult(capabilities);
      await params.onProbeResult?.(result);
      await h.db
        .insert(workflowDefinition)
        .values({
          id: DEFINITION_ID,
          tenantId: TENANT_ID,
          name: "workflow-probe-definition",
        })
        .onConflictDoNothing({ target: workflowDefinition.id });
      await h.db
        .insert(workflowDefinitionVersion)
        .values({
          id: DEFINITION_VERSION_ID,
          definitionId: DEFINITION_ID,
          version: "1",
        })
        .onConflictDoNothing({ target: workflowDefinitionVersion.id });
      return {
        approval: {
          ok: true as const,
          definitionId: DEFINITION_ID,
          definitionVersionId: DEFINITION_VERSION_ID,
          approvedWireHash: result.wireHash,
          approvedSurface: createApprovalSet([]),
          projection: result.projection,
        },
        projection: result.projection,
        grantSnapshot: {
          ...result.grantWalkSnapshot,
          grantRequirements: [...grantRequirements],
        },
        closure: { schemaVersion: "1" as const, topLevel: [], entries: [] },
      };
    }

    function prepareArgs(anchorRunId: string) {
      return {
        tenantId: TENANT_ID,
        anchorRunId,
        deploymentDomain: `${TENANT_ID}.example.test`,
        source: SOURCE,
        entry: "./workflow.mjs",
        definitionAssetId: ASSET_ID,
        sessionId: `ses-${anchorRunId}`,
        sourceAuthorityPrincipalId: PRINCIPAL_ID,
        sourceOfferingIds: [OFFERING_ID],
        defaultSourceOfferingId: OFFERING_ID,
      } as const;
    }

    // A service whose deploys probe on the given provisioners.
    function probingService(args: {
      provisioners: readonly SidecarProvisioner[];
      chooser?: SidecarProvisionerChooser;
      registeredSidecars?: SidecarProvisioner;
      grantRequirements?: readonly GrantRequirement[];
      beforeProbeResult?: () => Promise<void>;
      // Collects how each deploy may share its probe through the cache.
      sharing?: ProbeSharing[];
      sidecarMayHostWork?: (sidecarId: string) => Promise<boolean>;
      // Answers each probe, whose definition is then saved as production does.
      reported?: () => ReportedProbe;
      // Collects what each install allows its probe to report.
      approvals?: ProbeApprovalPolicy[];
    }) {
      const plugins = createSidecarPluginRegistry({
        provisioners: args.provisioners,
        ...(args.chooser !== undefined ? { chooser: args.chooser } : {}),
        ...(args.registeredSidecars !== undefined
          ? { registeredSidecars: args.registeredSidecars }
          : {}),
      });
      let allocations = 0;
      let sidecars = 0;
      return createWorkflowAllocationService({
        db: h.db,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        deploymentPlugins: plugins,
        probePlugins: plugins,
        preparedDeployer: {
          installAndApproveWorkflowSource: async (params) => {
            const frozen = await freeze(
              params,
              [],
              args.beforeProbeResult,
              args.grantRequirements,
            );
            args.sharing?.push({
              shareable: params.probeShareable(),
              claim: params.claimProbeCache,
            });
            args.approvals?.push(params.approvals);
            if (args.reported === undefined) return frozen;
            const reported = args.reported();
            const projection = {
              ...frozen.projection,
              ...reported.steps,
              credentialBindings: [...reported.credentialBindings],
            };
            const grantSnapshot = {
              perStep: reported.perStep,
              grantRequirements: reported.grantRequirements,
            };
            const approvedGrants = [
              ...reported.perStep.flatMap((step) => step.grants),
              ...reported.grantRequirements,
            ];
            return {
              ...frozen,
              approval: {
                ...frozen.approval,
                ...(await createDbFrozenApprovalWriter(h.db)({
                  assetId: params.definitionAssetId,
                  approvedWireHash: frozen.approval.approvedWireHash,
                  approvedGrants,
                  grantSnapshot,
                  credentialBindings: reported.credentialBindings,
                  hubConsumers: collectHubConsumers(projection),
                })),
                approvedSurface: approvalSetFromItems(approvedGrants),
                projection,
              },
              projection,
              grantSnapshot,
            };
          },
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("pending allocation is not ready");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        sidecarMayHostWork:
          args.sidecarMayHostWork ?? EVERY_SIDECAR_MAY_HOST_WORK,
        createAllocationId: () => `sal-probing-${String(++allocations)}`,
        createSidecarId: () => `sc-probing-${String(++sidecars)}`,
        createToken: () => `token-${String(sidecars)}`,
      });
    }

    test.each([
      "unchanged",
      "provisioner",
      "binding",
      "adapter manifest",
    ] as const)(
      "a repeated definition reuses its probe with %s placement inputs",
      async (changed) => {
        const ensureCalls: unknown[] = [];
        let probes = 0;
        const result = {
          ...probeResult(),
          wireHash: await computeWireDefinitionHash(projection()),
        };
        function createService(variant: "baseline" | "changed") {
          const differs = variant === "changed";
          const provisioner = {
            ...makeProvisioner({
              id:
                differs && changed === "provisioner"
                  ? "cached-other"
                  : "cached",
              ensureCalls,
              destroyCalls: [],
            }),
            bindingFingerprint:
              differs && changed === "binding" ? "cached:v2" : "cached:v1",
          };
          return createWorkflowAllocationService({
            db: h.db,
            sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
            workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
            ...sharedPluginPools([provisioner]),
            ...(differs && changed === "adapter manifest"
              ? { adapterManifest: ADAPTER_MANIFEST }
              : {}),
            credentialCipher: CIPHER,
            hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
            defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
            preparedDeployer: {
              installAndApproveWorkflowSource: (params) =>
                installAndApproveWorkflowDefinition({
                  db: h.db,
                  assetId: ASSET_ID,
                  source: SOURCE,
                  entry: params.entry,
                  assetCommitSha: "1".repeat(40),
                  approvals: { kind: "approve-probed" },
                  reads: {
                    readBlob: async () =>
                      new TextEncoder().encode(
                        JSON.stringify({
                          name: "cached",
                          version: "1.0.0",
                          dependencies: {},
                        }),
                      ),
                    listDir: async () => [],
                    treeOid: async () => "2".repeat(40),
                  },
                  registryName: "npm",
                  registryConfig: { url: "https://registry.example.test" },
                  resolveAttachment: async () => ({
                    pack: new Uint8Array(),
                    ref: "refs/heads/main",
                    commitSha: "1".repeat(40),
                  }),
                  router: {
                    sendProbe: async () => {
                      await params.getProbeTarget();
                      probes++;
                      return result;
                    },
                  },
                  ...(params.onProbeResult !== undefined
                    ? { onProbeResult: params.onProbeResult }
                    : {}),
                  cache: {
                    tenantId: params.tenantId,
                    store: createWorkflowDefinitionArtifactStore(h.db),
                    registryKey: "npm",
                    lease: { leaseMs: 60_000, renewMs: 15_000, waitMs: 10 },
                    shareable: params.probeShareable,
                    claim: params.claimProbeCache,
                  },
                }),
              deployPreparedCodeSourcedWorkflow: async () => {
                throw new Error("Preparation must not deploy");
              },
            },
            allocationRouter: {
              getSidecarInventory: () => ({
                capacity: DEFAULT_SIDECAR_CAPACITY,
                retainedIncarnations: [],
              }),
              waitForSidecarInventory: async () => undefined,
              fenceAllocation: () => undefined,
              retireAllocation: () => undefined,
              waitForAllocatedSidecar: async () => undefined,
              sendProbeToAllocation: async () => result,
              isAllocatedWorkflowActive: async () => false,
              reportedDeploymentFailure: () => undefined,
              stoppedDeploymentHistory: async () => undefined,
              detachAllocation: () => undefined,
              syncSidecar: async () => undefined,
            },
          });
        }
        const first = await createService(
          "baseline",
        ).prepareProvisionedDeployment(prepareArgs("run-cache-first"));
        const second = await createService(
          "changed",
        ).prepareProvisionedDeployment(prepareArgs("run-cache-second"));
        expect(probes).toBe(1);
        expect(ensureCalls).toHaveLength(1);
        expect(first.allocationId).not.toBe(second.allocationId);
        expect(await h.db.select().from(workflowProbe)).toHaveLength(1);
        const specs = createWorkflowRunLaunchSpecStore(h.db);
        const firstSpec = await specs.get(first.anchorRunId);
        const secondSpec = await specs.get(second.anchorRunId);
        expect(firstSpec?.definitionArtifactId).toBeString();
        expect(secondSpec?.definitionArtifactId).toBe(
          firstSpec?.definitionArtifactId,
        );
        expect(
          await createSidecarAllocationStore(h.db).findById(
            second.allocationId,
          ),
        ).toMatchObject({
          status: "pending",
          provisionerId: changed === "provisioner" ? "cached-other" : "cached",
          provisionerBindingFingerprint:
            changed === "binding" ? "cached:v2" : "cached:v1",
          adapterManifestDigest: await adapterManifestDigest(
            changed === "adapter manifest" ? ADAPTER_MANIFEST : undefined,
          ),
        });
        expect(secondSpec?.grantSnapshot).toEqual(result.grantWalkSnapshot);
      },
    );

    test("an install that fails before probing starts no probe capacity", async () => {
      const ensureCalls: unknown[] = [];
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([
          makeProvisioner({ id: "unprobed", ensureCalls, destroyCalls: [] }),
        ]),
        credentialCipher: CIPHER,
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        preparedDeployer: {
          installAndApproveWorkflowSource: async () => {
            throw new Error("closure did not resolve");
          },
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("Preparation must not deploy");
          },
        },
        allocationRouter: {
          ...createSidecarRouter({
            authenticateSidecar: async () => null,
            validateSidecarIdentity: async () => false,
            resolveSidecarBindings: async () => [],
            withExecutableWorkflowRun: async (_target, send) => send(),
          }),
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          sendProbeToAllocation: async () => {
            throw new Error("No probe may be sent");
          },
        },
      });
      await expect(
        service.prepareProvisionedDeployment(prepareArgs("run-unprobed")),
      ).rejects.toThrow("closure did not resolve");
      expect(ensureCalls).toHaveLength(0);
      expect(await h.db.select().from(workflowProbe)).toHaveLength(0);
    });

    test.each(["synchronization", "readiness"])(
      "releases a probe when its connection deadline expires during %s",
      async (phase) => {
        const probeId = `sal-connection-${phase}`;
        const anchorRunId = `run-connection-${phase}`;
        const entered = Promise.withResolvers<undefined>();
        const held = Promise.withResolvers<undefined>();
        const signals: AbortSignal[] = [];
        const destroyCalls: unknown[] = [];
        const retireCalls: unknown[] = [];
        let readinessCalls = 0;
        let installCalls = 0;
        const provisioner = makeProvisioner({
          id: "connection-deadline",
          ensureCalls: [],
          destroyCalls,
        });
        const connectTimeoutMs = 23_456;
        const deadlines: (() => void)[] = [];
        const scheduleTimeout = globalThis.setTimeout;
        const timerSpy = spyOn(globalThis, "setTimeout").mockImplementation(
          Object.assign(
            <TArgs extends unknown[]>(
              callback: (...args: TArgs) => void,
              delay?: number,
              ...args: TArgs
            ) => {
              const timer = scheduleTimeout(callback, delay, ...args);
              if (delay === connectTimeoutMs) {
                clearTimeout(timer);
                deadlines.push(() => {
                  callback(...args);
                });
              }
              return timer;
            },
            { __promisify__: scheduleTimeout.__promisify__ },
          ),
        );
        const service = createWorkflowAllocationService({
          workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
          db: h.db,
          sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
          ...sharedPluginPools([provisioner]),
          preparedDeployer: {
            installAndApproveWorkflowSource: async (params) => {
              await params.getProbeTarget();
              installCalls += 1;
              throw new Error("A timed-out connection must not start probing");
            },
            deployPreparedCodeSourcedWorkflow: async (params) => ({
              anchorRunId: params.anchorRunId,
              deploymentAddress: params.agentAddress,
              publicKey: "public-key",
            }),
          },
          credentialCipher: CIPHER,
          allocationRouter: {
            ...createSidecarRouter({
              authenticateSidecar: async () => null,
              validateSidecarIdentity: async () => false,
              resolveSidecarBindings: async () => [],
              withExecutableWorkflowRun: async (_target, send) => send(),
            }),
            fenceAllocation: () => undefined,
            retireAllocation: (target) => retireCalls.push(target),
            syncSidecar(_sidecarId, signal) {
              if (signal !== undefined) signals.push(signal);
              if (phase !== "synchronization") return Promise.resolve();
              entered.resolve(undefined);
              return held.promise;
            },
            waitForAllocatedSidecar(_target, _timeout, _onValidation, signal) {
              readinessCalls += 1;
              if (signal !== undefined) signals.push(signal);
              entered.resolve(undefined);
              return held.promise;
            },
            sendProbeToAllocation: async () => probeResult(),
            isAllocatedWorkflowActive: async () => false,
            detachAllocation: () => undefined,
          },
          hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
          defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
          createAllocationId: () => probeId,
          createSidecarId: () => `sc-connection-${phase}`,
          createToken: () => "probe-token",
          connectTimeoutMs,
        });
        const preparing = service
          .prepareProvisionedDeployment(prepareArgs(anchorRunId))
          .catch((error: unknown) => error);
        try {
          await Promise.race([entered.promise, preparing]);
          // The same timer covers both phases; readiness gets no fresh budget.
          expect(deadlines).toHaveLength(1);
          expect(signals).toHaveLength(phase === "synchronization" ? 1 : 2);
          expect(new Set(signals).size).toBe(1);
          const expire = deadlines[0];
          if (expire === undefined) throw new Error("No connection deadline");
          expire();
          expect(await preparing).toMatchObject({
            name: "SidecarOperationTimeoutError",
            message: `Probe connection timed out after ${String(connectTimeoutMs)}ms`,
          });
          expect(signals.every((signal) => signal.aborted)).toBe(true);
          expect(destroyCalls).toHaveLength(1);
          expect(retireCalls).toEqual([
            { allocationId: probeId, generation: 0 },
          ]);
          expect(
            await createWorkflowProbeStore(h.db).get(probeId),
          ).toMatchObject({
            status: "failed",
            failureCode: "probe_failed",
          });
          expect(
            await createSidecarAllocationStore(h.db).findByAnchorRunId(
              anchorRunId,
            ),
          ).toBeNull();

          held.resolve(undefined);
          await held.promise;
          expect(readinessCalls).toBe(phase === "synchronization" ? 0 : 1);
          expect(installCalls).toBe(0);
        } finally {
          held.resolve(undefined);
          await preparing;
          timerSpy.mockRestore();
        }
      },
    );

    test.each(["reconnect", "timeout", "release"])(
      "adoption rolls back before waiting for inventory, outcome = %s",
      async (outcome) => {
        const anchorRunId = "run-inventory-adoption";
        const probeId = "sal-inventory-adoption";
        const ensureCalls: unknown[] = [];
        const destroyCalls: unknown[] = [];
        const entered = Promise.withResolvers<undefined>();
        const inventory = Promise.withResolvers<undefined>();
        let known = false;
        let current = new Date("2026-10-08T12:00:00Z");
        let installs = 0;
        const deadlines: (() => void)[] = [];
        // Freeze elapsed time so database latency cannot change which timer
        // represents the inventory deadline.
        const elapsedClock = spyOn(performance, "now")
          .mockReturnValueOnce(0)
          .mockReturnValue(1_000);
        const schedule = globalThis.setTimeout;
        const timerSpy = spyOn(globalThis, "setTimeout").mockImplementation(
          Object.assign(
            <TArgs extends unknown[]>(
              callback: (...args: TArgs) => void,
              delay?: number,
              ...args: TArgs
            ) => {
              const timer = schedule(callback, delay, ...args);
              if (delay === 22_456) {
                clearTimeout(timer);
                deadlines.push(() => callback(...args));
              }
              return timer;
            },
            { __promisify__: schedule.__promisify__ },
          ),
        );
        const provisioner = makeProvisioner({
          id: "adoption-inventory",
          ensureCalls,
          destroyCalls,
        });
        const service = createWorkflowAllocationService({
          db: h.db,
          sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
          workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
          ...sharedPluginPools([provisioner]),
          preparedDeployer: {
            installAndApproveWorkflowSource: (params) => {
              installs++;
              return freeze(params);
            },
            deployPreparedCodeSourcedWorkflow: async () => {
              throw new Error("adoption must not deploy yet");
            },
          },
          credentialCipher: CIPHER,
          allocationRouter: {
            getSidecarInventory: () =>
              known
                ? {
                    capacity: DEFAULT_SIDECAR_CAPACITY,
                    retainedIncarnations: [],
                  }
                : undefined,
            async waitForSidecarInventory(sidecarId, signal) {
              expect(sidecarId).toBe("sc-inventory-adoption");
              entered.resolve(undefined);
              const cancel = () => inventory.reject(signal.reason);
              signal.addEventListener("abort", cancel, { once: true });
              try {
                await inventory.promise;
              } finally {
                signal.removeEventListener("abort", cancel);
              }
            },
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            waitForAllocatedSidecar: async () => undefined,
            sendProbeToAllocation: async () => probeResult(),
            isAllocatedWorkflowActive: async () => false,
            reportedDeploymentFailure: () => undefined,
            stoppedDeploymentHistory: async () => undefined,
            detachAllocation: () => undefined,
            syncSidecar: async () => undefined,
          },
          hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
          defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
          createAllocationId: () => probeId,
          createSidecarId: () => "sc-inventory-adoption",
          createToken: () => "probe-token",
          connectTimeoutMs: 23_456,
          now: () => current,
        });
        const preparing = service
          .prepareProvisionedDeployment(prepareArgs(anchorRunId))
          .catch((error: unknown) => error);
        try {
          await Promise.race([entered.promise, preparing]);
          expect(installs).toBe(1);
          expect(ensureCalls).toHaveLength(1);
          expect(destroyCalls).toHaveLength(0);
          expect(
            await createWorkflowRunLaunchSpecStore(h.db).get(anchorRunId),
          ).toBeNull();
          expect(
            await h.db.query.workflowRun.findFirst({
              where: eq(workflowRun.id, anchorRunId),
            }),
          ).toBeUndefined();
          expect(
            await createSidecarAllocationStore(h.db).findByAnchorRunId(
              anchorRunId,
            ),
          ).toBeNull();
          const probes = createWorkflowProbeStore(h.db);
          expect((await probes.get(probeId))?.status).toBe("probing");
          // A read can see pre-transaction rows while adoption holds the sidecar
          // lock. NOWAIT proves rollback released it before the inventory wait.
          await h.db.transaction(async (tx) => {
            await tx.execute(
              sql`select id from sidecar where id = 'sc-inventory-adoption' for update nowait`,
            );
          });
          if (outcome === "timeout") {
            const expire = deadlines.at(-1);
            if (expire === undefined) throw new Error("no inventory deadline");
            expire();
          } else {
            if (outcome === "release")
              await probes.transition(probeId, ["probing"], "releasing", {
                failureCode: "probe_cancelled",
              });
            current = new Date(current.getTime() + 20_000);
            known = true;
            inventory.resolve(undefined);
          }
          const result = await preparing;
          if (outcome === "reconnect") {
            expect(result).toMatchObject({
              allocationId: probeId,
              anchorRunId,
            });
            expect((await probes.get(probeId))?.status).toBe("succeeded");
            expect(
              (
                await createSidecarAllocationStore(h.db).findByAnchorRunId(
                  anchorRunId,
                )
              )?.status,
            ).toBe("allocated");
            const saved = await h.db.query.workflowRun.findFirst({
              where: eq(workflowRun.id, anchorRunId),
            });
            expect(saved?.createdAt).toEqual(current);
            expect(saved?.expiresAt).toEqual(
              new Date(current.getTime() + 7 * 24 * 60 * 60_000),
            );
            const adopted = await createSidecarAllocationStore(
              h.db,
            ).findByAnchorRunId(anchorRunId);
            expect(adopted?.createdAt).toEqual(current);
            expect(adopted?.connectDeadline).toEqual(
              new Date(current.getTime() + 23_456),
            );
            expect(destroyCalls).toHaveLength(0);
          } else {
            expect(result).toBeInstanceOf(Error);
            if (outcome === "timeout" && result instanceof Error) {
              expect(result.name).toBe("SidecarOperationTimeoutError");
              expect(result.message).toBe(
                "Probe adoption inventory timed out after 23456ms",
              );
              expect(result.cause).toBeInstanceOf(
                SidecarInventoryUnavailableError,
              );
              expect(result.cause).toMatchObject({
                sidecarId: "sc-inventory-adoption",
              });
            }
            if (outcome === "release") {
              expect((await probes.get(probeId))?.status).toBe("releasing");
              await service.reconcileReleasingProbes?.();
            }
            expect((await probes.get(probeId))?.status).toBe("failed");
            expect(
              await createSidecarAllocationStore(h.db).findByAnchorRunId(
                anchorRunId,
              ),
            ).toBeNull();
            expect(
              await createWorkflowRunLaunchSpecStore(h.db).get(anchorRunId),
            ).toBeNull();
            expect(destroyCalls).toHaveLength(1);
          }
          expect(installs).toBe(1);
          expect(ensureCalls).toHaveLength(1);
        } finally {
          known = true;
          inventory.resolve(undefined);
          await preparing;
          timerSpy.mockRestore();
          elapsedClock.mockRestore();
        }
      },
    );

    test("persists a probe result and adopts matching provisioned capacity", async () => {
      // A disconnect limit other than the default, so the allocation is seen
      // to carry the deployment's own.
      await h.db.insert(workflowDefinition).values({
        id: DEFINITION_ID,
        tenantId: TENANT_ID,
        name: "workflow-probe-definition",
        lifecyclePolicy: { maxDisconnected: "40m" },
      });
      const ensureCalls: unknown[] = [];
      const destroyCalls: unknown[] = [];
      const detachCalls: unknown[] = [];
      const provisioner = makeProvisioner({
        id: "sandbox",
        ensureCalls,
        destroyCalls,
      });
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        probePlugins: createSidecarPluginRegistry({
          provisioners: [provisioner],
        }),
        deploymentPlugins: createSidecarPluginRegistry({
          provisioners: [provisioner],
        }),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async (params) => ({
            anchorRunId: params.anchorRunId,
            deploymentAddress: params.agentAddress,
            publicKey: "public-key",
          }),
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: (target) => detachCalls.push(target),
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        adapterManifest: ADAPTER_MANIFEST,
        createAllocationId: () => "sal-probe-adopted",
        createSidecarId: () => "sc-probe-adopted",
        createToken: () => "probe-token",
        now: () => new Date("2026-08-31T12:00:00.000Z"),
      });

      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-probe-adopted"),
      );

      expect(prepared.allocationId).toBe("sal-probe-adopted");
      expect(ensureCalls).toHaveLength(1);
      expect(ensureCalls[0]).toMatchObject({
        adapterManifest: ADAPTER_MANIFEST,
      });
      expect(destroyCalls).toHaveLength(0);
      expect(detachCalls).toEqual([]);
      const probe = await h.db.query.workflowProbe.findFirst({
        where: eq(workflowProbe.id, "sal-probe-adopted"),
      });
      expect(probe).toMatchObject({
        status: "succeeded",
        provisionerId: "sandbox",
        sidecarId: "sc-probe-adopted",
        adapterManifestDigest: await adapterManifestDigest(ADAPTER_MANIFEST),
      });
      expect(probe?.result).toEqual(probeResult());
      expect(probe === undefined || !("sourceOfferingIds" in probe)).toBe(true);

      const allocation = await createSidecarAllocationStore(
        h.db,
      ).findByAnchorRunId("run-probe-adopted");
      // The allocation carries the deployment's disconnect limit.
      expect(allocation).toMatchObject({
        id: "sal-probe-adopted",
        status: "allocated",
        ensureAcceptedGeneration: 0,
        sidecarId: "sc-probe-adopted",
        maxDisconnectedMs: 2_400_000,
        adapterManifestDigest: await adapterManifestDigest(ADAPTER_MANIFEST),
      });
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, "run-probe-adopted"),
        }),
      ).toMatchObject({
        status: "deployed",
        definitionId: DEFINITION_ID,
        lifecyclePolicy: { maxDisconnected: "40m" },
      });
      expect(
        await createWorkflowRunLaunchSpecStore(h.db).get("run-probe-adopted"),
      ).toMatchObject({
        sourceOfferingIds: [OFFERING_ID],
        frozenApprovalBundle: { source: SOURCE },
        grantSnapshot: probeResult().grantWalkSnapshot,
      });
    });

    test("commits the anchor before deploying a ready allocation", async () => {
      const provisioner = makeProvisioner({
        id: "anchor-ordering",
        ensureCalls: [],
        destroyCalls: [],
      });
      let anchorVisibleDuringDeploy = false;
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async (params) => {
            anchorVisibleDuringDeploy =
              (await h.db.query.workflowRun.findFirst({
                where: eq(workflowRun.id, params.anchorRunId),
              })) !== undefined;
            return {
              anchorRunId: params.anchorRunId,
              deploymentAddress: params.agentAddress,
              publicKey: "public-key",
            };
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-anchor-ordering",
        createSidecarId: () => "sc-anchor-ordering",
        createToken: () => "anchor-ordering-token",
      });
      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-anchor-ordering"),
      );

      // The deploy transaction creates the run principal with the anchor,
      // unlinked and with no hub key.
      const anchor = await h.db.query.workflowRun.findFirst({
        where: eq(workflowRun.id, prepared.anchorRunId),
      });
      const runPrincipals = await h.db
        .select()
        .from(principal)
        .where(eq(principal.refId, prepared.anchorRunId));
      expect(anchor?.principalId).toBeNull();
      expect(runPrincipals).toEqual([
        expect.objectContaining({
          id: await deriveRunPrincipalId(TENANT_ID, prepared.anchorRunId),
          kind: "workflow",
          status: "active",
          createdAt: anchor?.createdAt,
        }),
      ]);
      expect(
        await h.db
          .select()
          .from(principalKey)
          .where(eq(principalKey.principalId, runPrincipals[0]?.id ?? "")),
      ).toEqual([]);

      const allocation = await createSidecarAllocationStore(
        h.db,
      ).findByAnchorRunId(prepared.anchorRunId);
      if (allocation === null) throw new Error("expected adopted allocation");

      await service.deployReadyAllocation(allocation, {
        signal: new AbortController().signal,
        leaseId: "initialization-test",
      });

      expect(anchorVisibleDuringDeploy).toBe(true);
    });

    test("saves standbyAfter on the anchor's policy when preparing a deployment, ignoring later definition edits", async () => {
      await h.db.insert(workflowDefinition).values({
        id: DEFINITION_ID,
        tenantId: TENANT_ID,
        name: "workflow-standby-after",
        lifecyclePolicy: { standbyAfter: "20m" },
      });
      const provisioner = makeProvisioner({
        id: "standby-after",
        ensureCalls: [],
        destroyCalls: [],
      });
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async (params) => ({
            anchorRunId: params.anchorRunId,
            deploymentAddress: params.agentAddress,
            publicKey: "public-key",
          }),
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-standby-after",
        createSidecarId: () => "sc-standby-after",
        createToken: () => "standby-after-token",
      });
      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-standby-after"),
      );
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, prepared.anchorRunId),
        }),
      ).toMatchObject({ lifecyclePolicy: { standbyAfter: "20m" } });
      // An edit after the deployment was prepared does not alter the saved
      // policy.
      await h.db
        .update(workflowDefinition)
        .set({ lifecyclePolicy: { standbyAfter: "5m" } })
        .where(eq(workflowDefinition.id, DEFINITION_ID));
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, prepared.anchorRunId),
        }),
      ).toMatchObject({ lifecyclePolicy: { standbyAfter: "20m" } });
    });

    // The deploy reads its approval back from the launch spec, so the approved
    // commit must survive that round trip.
    test("deploys the approved asset commit stored in the launch spec", async () => {
      const approvedCommit = "4".repeat(40);
      const provisioner = makeProvisioner({
        id: "pinned-commit",
        ensureCalls: [],
        destroyCalls: [],
      });
      let deployedCommit: string | undefined;
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: async (params) => ({
            ...(await freeze(params)),
            assetCommitSha: approvedCommit,
          }),
          deployPreparedCodeSourcedWorkflow: async (params) => {
            deployedCommit = params.approved.assetCommitSha;
            return {
              anchorRunId: params.anchorRunId,
              deploymentAddress: params.agentAddress,
              publicKey: "public-key",
            };
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-pinned-commit",
        createSidecarId: () => "sc-pinned-commit",
        createToken: () => "pinned-commit-token",
      });
      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-pinned-commit"),
      );
      const spec = await createWorkflowRunLaunchSpecStore(h.db).get(
        prepared.anchorRunId,
      );
      expect(spec?.frozenApprovalBundle.assetCommitSha).toBe(approvedCommit);
      const allocation = await createSidecarAllocationStore(
        h.db,
      ).findByAnchorRunId(prepared.anchorRunId);
      if (allocation === null) throw new Error("expected adopted allocation");

      await service.deployReadyAllocation(allocation, {
        signal: new AbortController().signal,
        leaseId: "initialization-test",
      });

      expect(deployedCommit).toBe(approvedCommit);
    });

    test("tells a first deploy that failed before its frame was sent from an uncertain one", async () => {
      const provisioner = makeProvisioner({
        id: "first-deploy-failure",
        ensureCalls: [],
        destroyCalls: [],
      });
      let failure: Error = new Error("catalog temporarily unavailable");
      const service = createWorkflowAllocationService({
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async () => {
            throw failure;
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-first-deploy-failure",
        createSidecarId: () => "sc-first-deploy-failure",
        createToken: () => "first-deploy-failure-token",
      });
      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-first-deploy-failure"),
      );
      const allocation = await createSidecarAllocationStore(
        h.db,
      ).findByAnchorRunId(prepared.anchorRunId);
      if (allocation === null) throw new Error("expected adopted allocation");
      const reconciliation = {
        signal: new AbortController().signal,
        leaseId: "initialization-test",
      };

      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toMatchObject({
        name: "SidecarFirstDeployError",
        message: "catalog temporarily unavailable",
      });
      failure = new SessionLaunchError(
        new Error("deploy acknowledgement timed out"),
        true,
      );
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toBe(failure);
      failure = new DeploymentRejectedError("capacity_full", "No active slot");
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toBe(failure);
    });

    test("reports a deployed workflow its connected sidecar no longer holds as missing", async () => {
      const provisioner = makeProvisioner({
        id: "deployment-missing",
        ensureCalls: [],
        destroyCalls: [],
      });
      let deploys = 0;
      let connected = false;
      let clock = new Date();
      const reported: {
        error?: string;
        history?: { unreceived: string | null; reportedAt: Date };
      } = {};
      const service = createWorkflowAllocationService({
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async (params) => {
            deploys += 1;
            return {
              anchorRunId: params.anchorRunId,
              deploymentAddress: params.agentAddress,
              publicKey: "public-key",
            };
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => {
            if (!connected)
              throw new Error("Allocated sidecar is not connected");
            return false;
          },
          reportedDeploymentFailure: () => reported.error,
          stoppedDeploymentHistory: async () => reported.history,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        now: () => clock,
        createAllocationId: () => "sal-deployment-missing",
        createSidecarId: () => "sc-deployment-missing",
        createToken: () => "deployment-missing-token",
      });
      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-deployment-missing"),
      );
      const allocation = await createSidecarAllocationStore(
        h.db,
      ).findByAnchorRunId(prepared.anchorRunId);
      if (allocation === null) throw new Error("expected adopted allocation");
      await seedRunPrincipalKey(
        h.db,
        TENANT_ID,
        prepared.anchorRunId,
        "committed-key",
      );
      const reconciliation = {
        signal: new AbortController().signal,
        leaseId: "initialization-test",
      };

      // A sidecar that is only cut off may still hold the deployment.
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toThrow("not connected");
      connected = true;
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toMatchObject({ name: "SidecarDeploymentMissingError" });
      // A sidecar that still holds the deployment, stopped on its own, says why.
      const reportedAt = clock;
      reported.error = "The child ended itself";
      reported.history = { unreceived: null, reportedAt };
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toMatchObject({
        name: "SidecarDeploymentStoppedError",
        message: "The child ended itself",
      });
      // History the stopped copy committed is waited for, for a while.
      reported.history = {
        unreceived: "refs/heads/main is at b on the Hub and c on the worker",
        reportedAt,
      };
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toMatchObject({
        name: "SidecarDeploymentHistoryPendingError",
        retryAt: new Date(reportedAt.getTime() + 1_000),
      });
      clock = new Date(reportedAt.getTime() + 60_000);
      await expect(
        service.deployReadyAllocation(allocation, reconciliation),
      ).rejects.toMatchObject({
        name: "SidecarDeploymentStoppedError",
        message:
          "The child ended itself; history it committed that the Hub never received is lost: refs/heads/main is at b on the Hub and c on the worker",
      });
      expect(deploys).toBe(0);
    });

    test("turns adopted probe capacity into its allocation without reconnecting", async () => {
      const credentialResolver = createSidecarCredentialResolver({ db: h.db });
      const router = createSidecarRouter({
        withExecutableWorkflowRun: async (_target, send) => send(),
        authenticateSidecar: async ({ token }) =>
          credentialResolver.resolve(token),
        validateSidecarIdentity: credentialResolver.isCurrent,
        resolveSidecarBindings: credentialResolver.resolveBindings,
        requestTimeoutMs: 500,
      });
      let probeWs:
        | {
            sent: string[];
            closed: boolean;
            send(data: string): void;
            close(): void;
          }
        | undefined;
      let issuedToken: string | undefined;
      const provisioner: SidecarProvisioner = {
        id: "adoption-auth",
        apiVersion: 2,
        bindingFingerprint: "adoption-auth:v1",
        capabilities: [],
        async ensure(request) {
          issuedToken = request.token;
          probeWs = {
            sent: [],
            closed: false,
            send(data) {
              this.sent.push(data);
            },
            close() {
              this.closed = true;
            },
          };
          router.handleOpen(probeWs);
          router.handleMessage(
            probeWs,
            JSON.stringify({
              type: "hello",
              sidecarId: request.sidecarId,
              token: request.token,
              capacity: DEFAULT_SIDECAR_CAPACITY,
              incarnations: [],
            }),
          );
          return { kind: "accepted" };
        },
        async destroy() {
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      };
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async (params) => ({
            anchorRunId: params.anchorRunId,
            deploymentAddress: params.agentAddress,
            publicKey: "public-key",
          }),
        },
        credentialCipher: CIPHER,
        allocationRouter: router,
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-adoption-auth",
        createSidecarId: () => "sc-adoption-auth",
        createToken: () => "adoption-auth-token",
        connectTimeoutMs: 500,
      });

      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-adoption-auth"),
      );

      if (issuedToken === undefined) throw new Error("expected issued token");
      await router.syncSidecar("sc-adoption-auth");
      await router.waitForAllocatedSidecar(
        { allocationId: prepared.allocationId, generation: 0 },
        500,
      );

      expect(probeWs?.closed).toBe(false);
      expect(await credentialResolver.resolve(issuedToken)).toEqual({
        sidecarId: "sc-adoption-auth",
      });
      expect(
        await credentialResolver.resolveBindings("sc-adoption-auth"),
      ).toEqual([
        {
          kind: "allocated",
          sidecarId: "sc-adoption-auth",
          allocationId: prepared.allocationId,
          tenantId: TENANT_ID,
          anchorRunId: prepared.anchorRunId,
          workflowRunAddress: prepared.deploymentAddress,
          generation: 0,
        },
      ]);
    });

    test("releases adopted probe capacity when deployment persistence fails", async () => {
      const anchorRunId = "run-probe-persistence-failure";
      await seedWorkflowRun(h.db, { id: anchorRunId, tenantId: TENANT_ID });
      const ensureCalls: unknown[] = [];
      const destroyCalls: unknown[] = [];
      const detachCalls: unknown[] = [];
      const provisioner = makeProvisioner({
        id: "sandbox",
        ensureCalls,
        destroyCalls,
      });
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async (params) => ({
            anchorRunId: params.anchorRunId,
            deploymentAddress: params.agentAddress,
            publicKey: "public-key",
          }),
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: (target) => detachCalls.push(target),
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-probe-persistence-failure",
        createSidecarId: () => "sc-probe-persistence-failure",
        createToken: () => "probe-token",
      });

      await expect(
        service.prepareProvisionedDeployment(prepareArgs(anchorRunId)),
      ).rejects.toThrow();

      expect(ensureCalls).toHaveLength(1);
      expect(destroyCalls).toHaveLength(1);
      expect(detachCalls).toEqual([
        { allocationId: "sal-probe-persistence-failure", generation: 0 },
      ]);
      expect(
        await h.db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, "sal-probe-persistence-failure"),
        }),
      ).toMatchObject({ status: "failed" });
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).toBeNull();
    });

    test("retries releasing probe cleanup without restarting the Hub", async () => {
      const anchorRunId = "run-probe-cleanup-retry";
      const ensureCalls: unknown[] = [];
      const destroyCalls: unknown[] = [];
      const retireCalls: unknown[] = [];
      let destroyAttempts = 0;
      const probeProvisioner: SidecarProvisioner = {
        id: "retry-cleanup-probe",
        apiVersion: 2,
        bindingFingerprint: "retry-cleanup-probe:v1",
        capabilities: [{ capability: "platform:ios", state: "blocked" }],
        async ensure(request) {
          ensureCalls.push(request);
          return { kind: "accepted", externalRef: "retry-cleanup-external" };
        },
        async destroy(request) {
          destroyCalls.push(request);
          destroyAttempts += 1;
          if (destroyAttempts === 1) {
            throw new Error("transient probe cleanup failure");
          }
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      };
      const deploymentProvisioner = makeProvisioner({
        id: "retry-cleanup-deployment",
        capabilities: [{ capability: "platform:ios", state: "available" }],
        ensureCalls: [],
        destroyCalls: [],
      });
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([probeProvisioner, deploymentProvisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) =>
            freeze(params, [{ capability: "platform:ios", effect: "require" }]),
          deployPreparedCodeSourcedWorkflow: async (params) => ({
            anchorRunId: params.anchorRunId,
            deploymentAddress: params.agentAddress,
            publicKey: "public-key",
          }),
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: (target) => retireCalls.push(target),
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => "sal-probe-cleanup-retry",
        createSidecarId: () => "sc-probe-cleanup-retry",
        createToken: () => "probe-token",
      });

      await expect(
        service.prepareProvisionedDeployment(prepareArgs(anchorRunId)),
      ).rejects.toThrow();

      expect(ensureCalls).toHaveLength(1);
      expect(destroyCalls).toHaveLength(1);
      expect(retireCalls).toHaveLength(0);
      expect(
        await h.db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, "sal-probe-cleanup-retry"),
        }),
      ).toMatchObject({ status: "releasing", failureCode: null });

      if (service.reconcileReleasingProbes === undefined) {
        throw new Error("workflow probe cleanup reconciliation is unavailable");
      }
      await service.reconcileReleasingProbes();

      expect(destroyCalls).toHaveLength(2);
      expect(retireCalls).toEqual([
        { allocationId: "sal-probe-cleanup-retry", generation: 0 },
      ]);
      expect(
        await h.db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, "sal-probe-cleanup-retry"),
        }),
      ).toMatchObject({ status: "succeeded" });
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).toBeNull();
    });

    test("starts with failed probe cleanup pending for reconciliation", async () => {
      const destroyCalls: unknown[] = [];
      let destroyAttempts = 0;
      const provisioner: SidecarProvisioner = {
        id: "startup-cleanup",
        apiVersion: 2,
        bindingFingerprint: "startup-cleanup:v1",
        capabilities: [],
        async ensure() {
          return { kind: "accepted" };
        },
        async destroy(request) {
          destroyCalls.push(request);
          destroyAttempts += 1;
          if (destroyAttempts === 1) {
            throw new Error("startup cleanup unavailable");
          }
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      };
      const probeStore = createWorkflowProbeStore(h.db);
      await probeStore.create({
        id: "sal-startup-cleanup",
        tenantId: TENANT_ID,
        principalId: PRINCIPAL_ID,
        tenantSidecarsOnly: false,
        definitionAssetId: ASSET_ID,
        source: SOURCE,
        entry: "./workflow.mjs",
        provisionerId: provisioner.id,
        provisionerApiVersion: provisioner.apiVersion,
        provisionerBindingFingerprint: provisioner.bindingFingerprint,
        adapterManifestDigest: MANIFEST_DIGEST,
      });
      await probeStore.bindSidecar({
        probeId: "sal-startup-cleanup",
        sidecarId: "sc-startup-cleanup",
        tokenHashSha256: new Uint8Array(32).fill(9),
      });

      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([provisioner]),
        preparedDeployer: {
          installAndApproveWorkflowSource: async () => {
            throw new Error("not reached");
          },
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("not reached");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
      });

      if (service.initialize === undefined) {
        throw new Error("workflow probe startup cleanup is unavailable");
      }
      await service.initialize();

      expect(destroyCalls).toHaveLength(0);
      expect(
        await h.db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, "sal-startup-cleanup"),
        }),
      ).toMatchObject({
        status: "releasing",
        failureCode: "probe_interrupted",
      });

      if (service.reconcileReleasingProbes === undefined) {
        throw new Error("workflow probe cleanup reconciliation is unavailable");
      }
      await expect(service.reconcileReleasingProbes()).rejects.toThrow(
        "Failed to clean up releasing workflow probes",
      );
      expect(destroyCalls).toHaveLength(1);
      await service.reconcileReleasingProbes();

      expect(destroyCalls).toHaveLength(2);
      expect(
        await h.db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, "sal-startup-cleanup"),
        }),
      ).toMatchObject({
        status: "failed",
        failureCode: "probe_interrupted",
      });
    });

    test("releases probe capacity when the workflow selects another provisioner", async () => {
      const sandboxEnsure: unknown[] = [];
      const sandboxDestroy: unknown[] = [];
      const workerEnsure: unknown[] = [];
      const workerDestroy: unknown[] = [];
      const sandbox = makeProvisioner({
        id: "sandbox",
        capabilities: [{ capability: "platform:ios", state: "blocked" }],
        ensureCalls: sandboxEnsure,
        destroyCalls: sandboxDestroy,
      });
      const worker = makeProvisioner({
        id: "ios-worker",
        capabilities: [{ capability: "platform:ios", state: "available" }],
        ensureCalls: workerEnsure,
        destroyCalls: workerDestroy,
      });
      const ids = ["sal-probe-released", "sal-workflow-pending"];
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        probePlugins: createSidecarPluginRegistry({
          provisioners: [sandbox],
        }),
        deploymentPlugins: createSidecarPluginRegistry({
          provisioners: [worker],
        }),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) =>
            freeze(params, [{ capability: "platform:ios", effect: "require" }]),
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("pending allocation is not ready");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        adapterManifest: ADAPTER_MANIFEST,
        createAllocationId: () => {
          const id = ids.shift();
          if (id === undefined) throw new Error("unexpected allocation id");
          return id;
        },
        createSidecarId: () => "sc-probe-released",
        createToken: () => "probe-token",
      });

      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-probe-released"),
      );

      expect(prepared.allocationId).toBe("sal-workflow-pending");
      expect(sandboxEnsure).toHaveLength(1);
      expect(sandboxDestroy).toHaveLength(1);
      expect(workerEnsure).toHaveLength(0);
      expect(workerDestroy).toHaveLength(0);
      expect(
        await h.db.query.workflowProbe.findFirst({
          where: eq(workflowProbe.id, "sal-probe-released"),
        }),
      ).toMatchObject({
        status: "succeeded",
        adapterManifestDigest: await adapterManifestDigest(ADAPTER_MANIFEST),
      });
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(
          "run-probe-released",
        ),
      ).toMatchObject({
        id: "sal-workflow-pending",
        status: "pending",
        provisionerId: "ios-worker",
        adapterManifestDigest: await adapterManifestDigest(ADAPTER_MANIFEST),
      });
      // The probe's destroy confirmed its sidecar gone.
      expect(
        await h.db.query.sidecar.findFirst({
          columns: { retiredAt: true },
          where: eq(sidecar.id, "sc-probe-released"),
        }),
      ).toEqual({ retiredAt: expect.any(Date) });
    });

    test("retires the identity of a probe whose ensure was rejected", async () => {
      const ensureCalls: unknown[] = [];
      const sandbox: SidecarProvisioner = {
        ...makeProvisioner({ id: "sandbox", ensureCalls, destroyCalls: [] }),
        async ensure(request) {
          ensureCalls.push(request);
          return {
            kind: "rejected",
            code: "quota_disabled",
            message: "Provisioning is disabled for this account",
            retryable: false,
          };
        },
      };
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([sandbox]),
        preparedDeployer: {
          installAndApproveWorkflowSource: async (params) => {
            await params.getProbeTarget();
            throw new Error("a rejected probe installs nothing");
          },
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("a rejected probe deploys nothing");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => undefined,
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        adapterManifest: ADAPTER_MANIFEST,
        createAllocationId: () => "sal-probe-rejected",
        createSidecarId: () => "sc-probe-rejected",
        createToken: () => "probe-token",
      });

      await expect(
        service.prepareProvisionedDeployment(prepareArgs("run-probe-rejected")),
      ).rejects.toThrow("Provisioning is disabled");

      expect(ensureCalls).toHaveLength(1);
      expect(
        await h.db.query.sidecar.findFirst({
          columns: { retiredAt: true },
          where: eq(sidecar.id, "sc-probe-rejected"),
        }),
      ).toEqual({ retiredAt: expect.any(Date) });
    });

    test("tells the chooser what it is choosing capacity for", async () => {
      const sandbox = makeProvisioner({
        id: "sandbox",
        ensureCalls: [],
        destroyCalls: [],
      });
      const contexts: unknown[] = [];
      const service = probingService({
        provisioners: [sandbox],
        chooser: (_candidates, { signal, ...context }) => {
          contexts.push({ aborted: signal.aborted, ...context });
          return sandbox;
        },
      });

      await service.prepareProvisionedDeployment(
        prepareArgs("run-chooser-context"),
      );

      const deploying = {
        aborted: false,
        tenantId: TENANT_ID,
        anchorRunId: "run-chooser-context",
        principalId: PRINCIPAL_ID,
        attempts: [],
      };
      expect(contexts).toEqual([
        { ...deploying, purpose: "probe" },
        { ...deploying, purpose: "deployment" },
      ]);
    });

    test("gives the deployer and placement hint to the chooser, ensure and later placements", async () => {
      const ensureCalls: unknown[] = [];
      const sandbox = makeProvisioner({
        id: "sandbox",
        ensureCalls,
        destroyCalls: [],
      });
      const contexts: unknown[] = [];
      const service = probingService({
        provisioners: [sandbox],
        chooser: (_candidates, { principalId, placementHint }) => {
          contexts.push({ principalId, placementHint });
          return sandbox;
        },
      });

      await service.prepareProvisionedDeployment({
        ...prepareArgs("run-placement-hint"),
        placementHint: "sidecar:my-laptop",
      });

      const placement = {
        principalId: PRINCIPAL_ID,
        placementHint: "sidecar:my-laptop",
      };
      expect(contexts).toEqual([placement, placement]);
      expect(ensureCalls).toEqual([expect.objectContaining(placement)]);
      expect(
        await createDeploymentForResolver(h.db)({
          anchorRunId: "run-placement-hint",
        }),
      ).toMatchObject(placement);
    });

    test("refuses a registered sidecar for a workflow delegating another principal's authority", async () => {
      await seedPrincipal(h.db, {
        id: "prn-deployer",
        tenantId: TENANT_ID,
        kind: "user",
      });
      // The definition's asset was created by PRINCIPAL_ID.
      await h.db.insert(workflowDefinition).values({
        id: DEFINITION_ID,
        tenantId: TENANT_ID,
        name: "workflow-probe-definition",
        assetId: ASSET_ID,
      });
      const service = probingService({
        provisioners: [
          makeProvisioner({ id: "sandbox", ensureCalls: [], destroyCalls: [] }),
        ],
        registeredSidecars: makeProvisioner({
          id: "registered",
          ensureCalls: [],
          destroyCalls: [],
        }),
        grantRequirements: [{ resource: "*", action: "*", source: "creator" }],
      });
      const deploy = (
        anchorRunId: string,
        sourceAuthorityPrincipalId: string,
        placementHint?: string,
      ) =>
        service.prepareProvisionedDeployment({
          ...prepareArgs(anchorRunId),
          sourceAuthorityPrincipalId,
          ...(placementHint !== undefined ? { placementHint } : {}),
        });

      const refused = deploy("run-delegating", "prn-deployer", "registered");
      await expect(refused).rejects.toBeInstanceOf(WorkflowProvisioningError);
      await expect(refused).rejects.toMatchObject({
        code: "registered_sidecar_not_allowed",
      });
      expect(
        await deploy("run-by-creator", PRINCIPAL_ID, "registered"),
      ).toMatchObject({ status: "pending" });
      expect(await deploy("run-elsewhere", "prn-deployer")).toMatchObject({
        status: "pending",
      });
    });

    test("places a creator's own deployment through ensure when its probe ran on a tenant's sidecar", async () => {
      await h.db.insert(workflowDefinition).values({
        id: DEFINITION_ID,
        tenantId: TENANT_ID,
        name: "workflow-probe-definition",
        assetId: ASSET_ID,
      });
      const ensureCalls: unknown[] = [];
      const prepared = await probingService({
        provisioners: [
          makeProvisioner({ id: "sandbox", ensureCalls: [], destroyCalls: [] }),
        ],
        registeredSidecars: makeProvisioner({
          id: "registered",
          ensureCalls,
          destroyCalls: [],
        }),
        grantRequirements: [{ resource: "*", action: "*", source: "creator" }],
        beforeProbeResult: async () => {
          await h.db
            .update(sidecar)
            .set({ custodianTenantId: TENANT_ID })
            .where(eq(sidecar.id, "sc-probing-1"));
        },
      }).prepareProvisionedDeployment({
        ...prepareArgs("run-by-creator"),
        sourceAuthorityPrincipalId: PRINCIPAL_ID,
        placementHint: "registered",
      });

      expect(ensureCalls).toHaveLength(1);
      expect(
        await h.db.query.sidecarAllocation.findFirst({
          columns: { status: true, sidecarId: true },
          where: eq(sidecarAllocation.id, prepared.allocationId),
        }),
      ).toEqual({ status: "pending", sidecarId: null });
      expect(
        await h.db.select({ status: workflowProbe.status }).from(workflowProbe),
      ).toEqual([{ status: "succeeded" }]);
    });

    test.each([true, false])(
      "adopts its probe's registered sidecar only while it may host work (%p)",
      async (mayHostWork) => {
        const ensureCalls: unknown[] = [];
        const prepared = await probingService({
          provisioners: [
            makeProvisioner({
              id: "sandbox",
              ensureCalls: [],
              destroyCalls: [],
            }),
          ],
          registeredSidecars: makeProvisioner({
            id: "registered",
            ensureCalls,
            destroyCalls: [],
          }),
          sidecarMayHostWork: async () => mayHostWork,
          beforeProbeResult: async () => {
            await h.db
              .update(sidecar)
              .set({
                custodianTenantId: TENANT_ID,
                custodianPrincipalId: PRINCIPAL_ID,
              })
              .where(eq(sidecar.id, "sc-probing-1"));
          },
        }).prepareProvisionedDeployment({
          ...prepareArgs("run-registered-probe"),
          placementHint: "registered",
        });

        expect(ensureCalls).toHaveLength(1);
        expect(
          (
            await h.db.query.sidecarAllocation.findFirst({
              columns: { sidecarId: true },
              where: eq(sidecarAllocation.id, prepared.allocationId),
            })
          )?.sidecarId,
        ).toBe(mayHostWork ? "sc-probing-1" : null);
      },
    );

    // How a deploy whose probe sidecar has `custodian` may share the result.
    async function probeSharing(
      custodian: { custodianTenantId: string } | null,
    ): Promise<ProbeSharing[]> {
      const sharing: ProbeSharing[] = [];
      await probingService({
        provisioners: [
          makeProvisioner({ id: "sandbox", ensureCalls: [], destroyCalls: [] }),
        ],
        sharing,
        beforeProbeResult: async () => {
          if (custodian === null) return;
          await h.db
            .update(sidecar)
            .set(custodian)
            .where(eq(sidecar.id, "sc-probing-1"));
        },
      }).prepareProvisionedDeployment(prepareArgs("run-probe-shared"));
      return sharing;
    }

    test("shares a probe result an operator's sidecar reported", async () => {
      expect(await probeSharing(null)).toEqual([
        { shareable: true, claim: true },
      ]);
    });

    test("keeps a probe result a tenant's sidecar reported to its own deployment", async () => {
      expect(await probeSharing({ custodianTenantId: TENANT_ID })).toEqual([
        { shareable: false, claim: true },
      ]);
    });

    describe("a probe without a deployment", () => {
      const REQUIREMENT: GrantRequirement = {
        resource: "asset:*",
        action: "read",
        source: "invoker",
      };
      const BINDING: CredentialBinding = {
        package: "pkg-fetch",
        handle: "github",
        provider: "github",
        locator: "tenant",
      };
      const REPORTED: ReportedProbe = {
        perStep: [
          {
            stepId: "push",
            grants: ["tool:fetch"],
            grantEffects: { "tool:fetch": "ask" },
          },
        ],
        grantRequirements: [REQUIREMENT],
        credentialBindings: [BINDING],
        steps: {
          stepOrder: ["push"],
          steps: {
            push: {
              kind: "action",
              id: "push",
              handler: "push",
              effect: { requires: ["call"] },
              drainBehavior: "cancel",
              credentials: [HUB_CREDENTIAL_HANDLE],
            },
          },
        },
      };
      // The same definition, with the tool no longer asking for approval.
      const LOOSER: ReportedProbe = {
        ...REPORTED,
        perStep: [
          {
            stepId: "push",
            grants: ["tool:fetch"],
            grantEffects: { "tool:fetch": "allow" },
          },
        ],
      };
      const PROBE_ARGS = {
        tenantId: TENANT_ID,
        source: SOURCE,
        entry: "./workflow.mjs",
        definitionAssetId: ASSET_ID,
        sourceAuthorityPrincipalId: PRINCIPAL_ID,
      } as const;

      function sandbox() {
        return makeProvisioner({
          id: "sandbox",
          ensureCalls: [],
          destroyCalls: [],
        });
      }

      async function definitionState(definitionId: string) {
        const [definition] = await h.db
          .select({
            status: workflowDefinition.status,
            currentVersion: workflowDefinition.currentVersion,
          })
          .from(workflowDefinition)
          .where(eq(workflowDefinition.id, definitionId));
        const active = await h.db
          .select({ version: workflowDefinitionVersion.version })
          .from(workflowDefinitionVersion)
          .where(
            and(
              eq(workflowDefinitionVersion.definitionId, definitionId),
              eq(workflowDefinitionVersion.status, "active"),
            ),
          );
        return { ...definition, active: active.map((row) => row.version) };
      }

      test.each([
        [null, { kind: "operator" }],
        [
          { custodianTenantId: TENANT_ID },
          { kind: "tenant", tenantId: TENANT_ID },
        ],
        [
          { custodianTenantId: TENANT_ID, custodianPrincipalId: PRINCIPAL_ID },
          {
            kind: "principal",
            tenantId: TENANT_ID,
            principalId: PRINCIPAL_ID,
          },
        ],
      ] as const)(
        "saves the definition it reported, says who answered, and deploys nothing (%p)",
        async (custodian, answeredBy) => {
          const destroyCalls: unknown[] = [];
          const contexts: unknown[] = [];
          const provisioner = makeProvisioner({
            id: "sandbox",
            ensureCalls: [],
            destroyCalls,
          });
          const service = probingService({
            provisioners: [provisioner],
            chooser: (_candidates, { signal: _signal, ...context }) => {
              contexts.push(context);
              return provisioner;
            },
            reported: () => REPORTED,
            beforeProbeResult: async () => {
              if (custodian === null) return;
              await h.db
                .update(sidecar)
                .set(custodian)
                .where(eq(sidecar.id, "sc-probing-1"));
            },
          });

          const answer = await service.probeWorkflow(PROBE_ARGS);

          expect(answer).toMatchObject({
            version: {
              assetId: ASSET_ID,
              version: "1",
              grantSnapshot: {
                perStep: REPORTED.perStep,
                grantRequirements: [REQUIREMENT],
              },
              credentialBindings: [BINDING],
              hubConsumers: ["action:push"],
            },
            answeredBy,
          });
          expect(
            await loadProbedDefinitionVersion(
              h.db,
              TENANT_ID,
              answer.version.id,
            ),
          ).toEqual(answer.version);
          expect(await definitionState(answer.version.definitionId)).toEqual({
            status: "probed",
            currentVersion: "1",
            active: ["1"],
          });
          expect(contexts).toEqual([
            {
              purpose: "probe",
              tenantId: TENANT_ID,
              principalId: PRINCIPAL_ID,
              attempts: [],
            },
          ]);
          expect(destroyCalls).toHaveLength(1);
          expect(
            await h.db
              .select({ status: workflowProbe.status })
              .from(workflowProbe),
          ).toEqual([{ status: "succeeded" }]);
          expect(await h.db.select().from(workflowRun)).toEqual([]);
        },
      );

      test("a later probe that reports other grants leaves the reviewed version as it was", async () => {
        let reported = REPORTED;
        const service = probingService({
          provisioners: [sandbox()],
          reported: () => reported,
        });

        const reviewed = await service.probeWorkflow(PROBE_ARGS);
        reported = LOOSER;
        const later = await service.probeWorkflow(PROBE_ARGS);
        await service.prepareProvisionedDeployment(prepareArgs("run-looser"));
        reported = REPORTED;
        const repeated = await service.probeWorkflow(PROBE_ARGS);

        expect(later.version).toMatchObject({
          definitionId: reviewed.version.definitionId,
          version: "2",
          grantSnapshot: { perStep: LOOSER.perStep },
        });
        expect(
          await loadProbedDefinitionVersion(
            h.db,
            TENANT_ID,
            reviewed.version.id,
          ),
        ).toEqual(reviewed.version);
        expect(repeated.version).toEqual(reviewed.version);
      });

      test("a deployment naming a version lets its probe report only that version", async () => {
        const approvals: ProbeApprovalPolicy[] = [];
        const service = probingService({
          provisioners: [sandbox()],
          reported: () => REPORTED,
          approvals,
        });

        const { version } = await service.probeWorkflow(PROBE_ARGS);
        await service.prepareProvisionedDeployment({
          ...prepareArgs("run-reviewed"),
          definitionVersionId: version.id,
        });
        await service.prepareProvisionedDeployment(
          prepareArgs("run-unreviewed"),
        );

        const approveProbed = { kind: "approve-probed" } as const;
        expect(approvals).toEqual([
          approveProbed,
          {
            kind: "reviewed-version",
            wireHash: version.wireHash,
            grantSnapshot: version.grantSnapshot,
          },
          approveProbed,
        ]);
      });

      test("a deployment makes its version the current one", async () => {
        let reported = REPORTED;
        const service = probingService({
          provisioners: [sandbox()],
          reported: () => reported,
        });
        const { version } = await service.probeWorkflow(PROBE_ARGS);
        reported = LOOSER;
        await service.probeWorkflow(PROBE_ARGS);
        expect(await definitionState(version.definitionId)).toEqual({
          status: "probed",
          currentVersion: "1",
          active: ["1"],
        });

        await service.prepareProvisionedDeployment(prepareArgs("run-second"));
        expect(await definitionState(version.definitionId)).toEqual({
          status: "deployed",
          currentVersion: "2",
          active: ["2"],
        });

        reported = REPORTED;
        await service.prepareProvisionedDeployment(prepareArgs("run-first"));
        expect(await definitionState(version.definitionId)).toEqual({
          status: "deployed",
          currentVersion: "1",
          active: ["1"],
        });
      });

      test("refuses a version it cannot find or that is of another asset, before probing", async () => {
        const OTHER_TENANT = "tnt-other-probe";
        await seedTenants(h.db, [{ id: OTHER_TENANT }]);
        for (const [id, tenantId] of [
          ["ast-other", TENANT_ID],
          ["ast-other-tenant", OTHER_TENANT],
        ] as const) {
          await seedAsset(h.db, { id, tenantId, kind: "workflow", name: id });
        }
        const save = async (assetId: string) => {
          const { definitionVersionId } = await createDbFrozenApprovalWriter(
            h.db,
          )({
            assetId,
            approvedWireHash: "a".repeat(64),
            approvedGrants: [],
            grantSnapshot: { perStep: [], grantRequirements: [] },
            credentialBindings: [],
            hubConsumers: [],
          });
          return definitionVersionId;
        };
        const otherAsset = await save("ast-other");
        const otherTenant = await save("ast-other-tenant");
        const { definitionId } = await ensureWorkflowDefinitionForAsset(h.db, {
          assetId: ASSET_ID,
          wireHash: "b".repeat(64),
        });
        const unprobed = await h.db.query.workflowDefinitionVersion.findFirst({
          where: eq(workflowDefinitionVersion.definitionId, definitionId),
        });
        if (unprobed === undefined) throw new Error("version not created");
        const ensureCalls: unknown[] = [];
        const service = probingService({
          provisioners: [
            makeProvisioner({ id: "sandbox", ensureCalls, destroyCalls: [] }),
          ],
        });

        for (const [definitionVersionId, code] of [
          ["wdv-missing", "definition_version_not_found"],
          [otherTenant, "definition_version_not_found"],
          [unprobed.id, "definition_version_not_found"],
          [otherAsset, "definition_version_mismatch"],
        ] as const) {
          await expect(
            service.prepareProvisionedDeployment({
              ...prepareArgs(`run-${definitionVersionId}`),
              definitionVersionId,
            }),
          ).rejects.toMatchObject({ code });
        }
        expect(ensureCalls).toEqual([]);
      });
    });

    describe("a deployment onto registered sidecars", () => {
      const PERSON = "prn-person";
      const DEPLOYING_PRINCIPAL = "prn-deploying-run";

      // A run whose deployment carries `placementHint`, deploying as
      // DEPLOYING_PRINCIPAL.
      async function seedDeployingRun(launch: {
        placementHint?: string;
        actingForPrincipalId?: string;
        tenantSidecarsOnly?: boolean;
      }) {
        await seedPrincipal(h.db, {
          id: PERSON,
          tenantId: TENANT_ID,
          kind: "user",
        });
        await seedWorkflowRun(h.db, {
          id: "run-deploying",
          anchorRunId: "run-deploying",
          tenantId: TENANT_ID,
        });
        await seedPrincipal(h.db, {
          id: DEPLOYING_PRINCIPAL,
          tenantId: TENANT_ID,
          kind: "workflow",
          refId: "run-deploying",
        });
        await seedWorkflowRunLaunchSpec(h.db, {
          anchorRunId: "run-deploying",
          sourceAuthorityPrincipalId: PERSON,
          grantSnapshot: null,
          ...launch,
        });
      }

      function registeredService(
        ensureCalls: unknown[],
        options: Partial<Parameters<typeof probingService>[0]> = {},
      ) {
        return probingService({
          provisioners: [
            makeProvisioner({
              id: "sandbox",
              ensureCalls: [],
              destroyCalls: [],
            }),
          ],
          ...options,
          registeredSidecars: makeProvisioner({
            id: "registered",
            ensureCalls,
            destroyCalls: [],
          }),
        });
      }

      test.each([false, true])(
        "a run on registered sidecars places its deployment for the person it acts for, limited as itself (tenant sidecars only: %p)",
        async (tenantSidecarsOnly) => {
          await seedDeployingRun({
            placementHint: "registered",
            actingForPrincipalId: PERSON,
            tenantSidecarsOnly,
          });
          const ensureCalls: unknown[] = [];
          const sharing: ProbeSharing[] = [];

          await registeredService(ensureCalls, {
            sharing,
          }).prepareProvisionedDeployment({
            ...prepareArgs("run-deployed"),
            sourceAuthorityPrincipalId: DEPLOYING_PRINCIPAL,
            placementHint: "registered",
          });

          expect(ensureCalls).toEqual([
            expect.objectContaining({ principalId: PERSON }),
          ]);
          expect(sharing).toEqual([expect.objectContaining({ claim: false })]);
          expect(
            await h.db
              .select({
                principalId: workflowProbe.principalId,
                tenantSidecarsOnly: workflowProbe.tenantSidecarsOnly,
              })
              .from(workflowProbe),
          ).toEqual([{ principalId: PERSON, tenantSidecarsOnly }]);
          expect(
            await createWorkflowRunLaunchSpecStore(h.db).get("run-deployed"),
          ).toMatchObject({
            sourceAuthorityPrincipalId: DEPLOYING_PRINCIPAL,
            actingForPrincipalId: PERSON,
            tenantSidecarsOnly,
          });
          expect(
            await createDeploymentForResolver(h.db)({
              anchorRunId: "run-deployed",
            }),
          ).toMatchObject({ principalId: PERSON });
        },
      );

      test.each(["registered", undefined])(
        "a run acting for a person deploys elsewhere for them too, placed as its own (its hint: %p)",
        async (placementHint) => {
          await seedDeployingRun({
            ...(placementHint !== undefined ? { placementHint } : {}),
            actingForPrincipalId: PERSON,
            tenantSidecarsOnly: true,
          });
          const ensureCalls: unknown[] = [];
          const sharing: ProbeSharing[] = [];

          await registeredService([], {
            sharing,
            provisioners: [
              makeProvisioner({ id: "sandbox", ensureCalls, destroyCalls: [] }),
            ],
          }).prepareProvisionedDeployment({
            ...prepareArgs("run-elsewhere"),
            sourceAuthorityPrincipalId: DEPLOYING_PRINCIPAL,
          });

          expect(
            await createWorkflowRunLaunchSpecStore(h.db).get("run-elsewhere"),
          ).toMatchObject({
            actingForPrincipalId: PERSON,
            tenantSidecarsOnly: true,
          });
          expect(ensureCalls).toEqual([
            expect.objectContaining({ principalId: DEPLOYING_PRINCIPAL }),
          ]);
          expect(
            await createDeploymentForResolver(h.db)({
              anchorRunId: "run-elsewhere",
            }),
          ).toEqual({ principalId: DEPLOYING_PRINCIPAL });
          expect(sharing).toEqual([expect.objectContaining({ claim: true })]);
        },
      );

      test("a run a tenant's sidecar had may not deploy a workflow that needs the person's own sidecar", async () => {
        await seedDeployingRun({
          placementHint: "registered",
          actingForPrincipalId: PERSON,
        });
        await h.db
          .update(asset)
          .set({ creatorPrincipalId: PERSON })
          .where(eq(asset.id, ASSET_ID));
        await h.db.insert(workflowDefinition).values({
          id: DEFINITION_ID,
          tenantId: TENANT_ID,
          name: "workflow-probe-definition",
          assetId: ASSET_ID,
        });
        const service = registeredService([], {
          grantRequirements: [
            { resource: "*", action: "*", source: "creator" },
          ],
        });
        const deploy = (anchorRunId: string) =>
          service.prepareProvisionedDeployment({
            ...prepareArgs(anchorRunId),
            sourceAuthorityPrincipalId: DEPLOYING_PRINCIPAL,
            placementHint: "registered",
          });

        expect(await deploy("run-from-own")).toMatchObject({
          status: "pending",
        });
        await h.db
          .update(workflowRunLaunchSpec)
          .set({ tenantSidecarsOnly: true })
          .where(eq(workflowRunLaunchSpec.anchorRunId, "run-deploying"));
        await expect(deploy("run-from-tenant")).rejects.toMatchObject({
          code: "registered_sidecar_not_allowed",
        });
      });

      test("a run not on registered sidecars may not deploy onto them", async () => {
        await seedDeployingRun({ placementHint: "sidecar:laptop" });
        const ensureCalls: unknown[] = [];

        const refused = registeredService(
          ensureCalls,
        ).prepareProvisionedDeployment({
          ...prepareArgs("run-deployed"),
          sourceAuthorityPrincipalId: DEPLOYING_PRINCIPAL,
          placementHint: "registered",
        });

        await expect(refused).rejects.toMatchObject({
          code: "registered_sidecar_not_allowed",
        });
        expect(ensureCalls).toEqual([]);
      });

      test("refuses a deployment for a person who is no longer active", async () => {
        await seedDeployingRun({
          placementHint: "registered",
          actingForPrincipalId: PERSON,
        });
        await h.db
          .update(principal)
          .set({ status: "suspended" })
          .where(eq(principal.id, PERSON));
        const service = registeredService([]);

        for (const sourceAuthorityPrincipalId of [
          PERSON,
          DEPLOYING_PRINCIPAL,
        ]) {
          await expect(
            service.prepareProvisionedDeployment({
              ...prepareArgs(`run-by-${sourceAuthorityPrincipalId}`),
              sourceAuthorityPrincipalId,
              placementHint: "registered",
            }),
          ).rejects.toMatchObject({ code: "registered_sidecar_not_allowed" });
        }
      });

      test("refuses a deployer that is neither a user nor a workflow", async () => {
        await seedPrincipal(h.db, {
          id: "prn-agent",
          tenantId: TENANT_ID,
          kind: "agent",
        });

        await expect(
          registeredService([]).prepareProvisionedDeployment({
            ...prepareArgs("run-by-agent"),
            sourceAuthorityPrincipalId: "prn-agent",
            placementHint: "registered",
          }),
        ).rejects.toMatchObject({ code: "registered_sidecar_not_allowed" });
      });
    });

    describe("probe capacity after a failed ensure", () => {
      const full = {
        kind: "rejected",
        code: "capacity_exhausted",
        message: "No capacity left",
        retryable: false,
      } as const;
      const priorityWithOverflow: SidecarProvisionerChooser = (
        candidates,
        { attempts },
      ) => {
        const fullIds = new Set(
          attempts
            .filter((attempt) => attempt.code === "capacity_exhausted")
            .map((attempt) => attempt.provisionerId),
        );
        return candidates.find(({ id }) => !fullIds.has(id)) ?? null;
      };

      function failingProvisioner(
        id: string,
        ensure: SidecarProvisioner["ensure"],
        destroyCalls: unknown[] = [],
      ): SidecarProvisioner & { ensures: number } {
        const provisioner = {
          ...makeProvisioner({ id, ensureCalls: [], destroyCalls }),
          ensures: 0,
          ensure: async (request: Parameters<typeof ensure>[0]) => {
            provisioner.ensures += 1;
            return ensure(request);
          },
        };
        return provisioner;
      }

      const probeRow = (id: string) =>
        h.db.query.workflowProbe.findFirst({
          columns: {
            status: true,
            provisionerId: true,
            failureCode: true,
          },
          where: eq(workflowProbe.id, id),
        });

      test.each([
        {
          failure: "rejects",
          ensure: async () => full,
          attempt: {
            provisionerId: "local",
            code: "capacity_exhausted",
            message: "No capacity left",
            retryable: false,
          },
        },
        {
          failure: "throws",
          ensure: async () => {
            throw new Error("Provider timed out");
          },
          attempt: {
            provisionerId: "local",
            code: "ensure_failed",
            message: "Provider timed out",
            retryable: true,
          },
        },
        {
          failure: "names a sidecar that does not exist",
          ensure: async () =>
            ({ kind: "accepted", sidecarId: "sc-missing" }) as const,
          attempt: {
            provisionerId: "local",
            code: "sidecar_reuse_rejected",
            message:
              "Cannot place work on sidecar sc-missing: it does not exist",
            retryable: true,
          },
        },
      ])(
        "probes on the provisioner the chooser selects when the first $failure",
        async ({ ensure, attempt }) => {
          const localDestroys: unknown[] = [];
          const local = failingProvisioner("local", ensure, localDestroys);
          const docker = makeProvisioner({
            id: "docker",
            ensureCalls: [],
            destroyCalls: [],
          });
          const contexts: unknown[] = [];
          const service = probingService({
            provisioners: [local, docker],
            chooser: (candidates, { signal, ...context }) => {
              contexts.push({
                candidates: candidates.map(({ id }) => id),
                aborted: signal.aborted,
                ...context,
              });
              return context.purpose === "probe" && context.attempts.length > 0
                ? docker
                : local;
            },
          });

          const prepared = await service.prepareProvisionedDeployment(
            prepareArgs("run-probe-failover"),
          );

          const asked = {
            candidates: ["local", "docker"],
            aborted: false,
            tenantId: TENANT_ID,
            anchorRunId: "run-probe-failover",
            principalId: PRINCIPAL_ID,
          };
          expect(contexts).toEqual([
            { ...asked, purpose: "probe", attempts: [] },
            { ...asked, purpose: "probe", attempts: [attempt] },
            { ...asked, purpose: "deployment", attempts: [] },
          ]);
          // The failed probe waits for the cleanup sweep with its own binding.
          expect(await probeRow("sal-probing-1")).toEqual({
            status: "releasing",
            provisionerId: "local",
            failureCode: attempt.code,
          });
          expect(localDestroys).toEqual([]);
          expect(await probeRow("sal-probing-2")).toEqual({
            status: "succeeded",
            provisionerId: "docker",
            failureCode: null,
          });
          expect(
            await createSidecarAllocationStore(h.db).findByAnchorRunId(
              "run-probe-failover",
            ),
          ).toMatchObject({
            id: prepared.allocationId,
            status: "pending",
            provisionerId: "local",
          });

          await service.reconcileReleasingProbes?.();

          expect(localDestroys).toHaveLength(1);
          expect(await probeRow("sal-probing-1")).toMatchObject({
            status: "failed",
          });
        },
      );

      test("matches the tenant policy as it is when the chooser is asked again", async () => {
        const local = failingProvisioner("local", async () => {
          // The tenant starts to require isolation while this attempt runs.
          await h.db
            .update(tenant)
            .set({
              config: {
                sidecarPlacement: {
                  capabilities: [
                    { capability: "isolation:workload", effect: "require" },
                  ],
                },
              },
            })
            .where(eq(tenant.id, TENANT_ID));
          return full;
        });
        const isolated = makeProvisioner({
          id: "isolated",
          capabilities: [
            { capability: "isolation:workload", state: "available" },
          ],
          ensureCalls: [],
          destroyCalls: [],
        });
        const offered: string[][] = [];
        const service = probingService({
          provisioners: [local, isolated],
          chooser: (candidates) => {
            offered.push(candidates.map(({ id }) => id));
            return candidates[0] ?? null;
          },
        });

        await service.prepareProvisionedDeployment(
          prepareArgs("run-policy-change"),
        );

        // The probe retry and the deployment only see the provisioner that
        // still matches.
        expect(offered).toEqual([
          ["local", "isolated"],
          ["isolated"],
          ["isolated"],
        ]);
      });

      test("adopts the probe when the deployment lands on the provisioner that ran it", async () => {
        const local = failingProvisioner("local", async () => full);
        const docker = makeProvisioner({
          id: "docker",
          ensureCalls: [],
          destroyCalls: [],
        });
        const service = probingService({
          provisioners: [local, docker],
          chooser: (_candidates, { purpose, attempts }) =>
            purpose === "probe" && attempts.length === 0 ? local : docker,
        });

        const prepared = await service.prepareProvisionedDeployment(
          prepareArgs("run-probe-adopted"),
        );

        expect(prepared.allocationId).toBe("sal-probing-2");
        expect(
          await createSidecarAllocationStore(h.db).findByAnchorRunId(
            "run-probe-adopted",
          ),
        ).toMatchObject({
          status: "allocated",
          provisionerId: "docker",
          sidecarId: "sc-probing-2",
        });
      });

      test("fails for the last rejection when the chooser selects nothing", async () => {
        const local = failingProvisioner("local", async () => full);
        const docker = failingProvisioner("docker", async () => ({
          ...full,
          message: "Docker is full too",
        }));
        const service = probingService({
          provisioners: [local, docker],
          chooser: priorityWithOverflow,
        });

        await expect(
          service.prepareProvisionedDeployment(prepareArgs("run-all-full")),
        ).rejects.toMatchObject({
          name: "WorkflowProvisioningError",
          code: "capacity_exhausted",
          message: "Docker is full too",
        });
        expect([local.ensures, docker.ensures]).toEqual([1, 1]);
      });

      test("stops after ten ensures when the chooser keeps retrying", async () => {
        const local = failingProvisioner("local", async () => ({
          ...full,
          retryable: true,
        }));
        const service = probingService({
          provisioners: [local],
          chooser: () => local,
        });

        await expect(
          service.prepareProvisionedDeployment(prepareArgs("run-retry-cap")),
        ).rejects.toMatchObject({ code: "capacity_exhausted" });
        expect(local.ensures).toBe(10);
      });

      test("fails with the provisioner's error when no chooser is configured", async () => {
        const failure = new Error("Provider timed out");
        const local = failingProvisioner("local", async () => {
          throw failure;
        });
        const docker = failingProvisioner("docker", async () => full);
        const service = probingService({ provisioners: [local, docker] });

        await expect(
          service.prepareProvisionedDeployment(prepareArgs("run-default")),
        ).rejects.toBe(failure);
        expect([local.ensures, docker.ensures]).toEqual([1, 0]);
      });
    });

    test("retires a probe's sidecar before the probe is recorded finished", async () => {
      const sandbox: SidecarProvisioner = {
        ...makeProvisioner({
          id: "sandbox",
          ensureCalls: [],
          destroyCalls: [],
        }),
        async destroy() {
          // Another process finishes the probe while this cleanup runs, so
          // recording the finish fails here.
          await h.db
            .update(workflowProbe)
            .set({ status: "failed" })
            .where(eq(workflowProbe.id, "sal-probe-raced"));
          return { kind: "destroyed", cleanup: "confirmed" };
        },
      };
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([sandbox]),
        preparedDeployer: {
          installAndApproveWorkflowSource: async (params) => {
            await params.getProbeTarget();
            throw new Error("install failed");
          },
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("a failed probe deploys nothing");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => undefined,
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        adapterManifest: ADAPTER_MANIFEST,
        createAllocationId: () => "sal-probe-raced",
        createSidecarId: () => "sc-probe-raced",
        createToken: () => "probe-token",
      });

      await expect(
        service.prepareProvisionedDeployment(prepareArgs("run-probe-raced")),
      ).rejects.toThrow("install failed");

      expect(
        await h.db.query.sidecar.findFirst({
          columns: { retiredAt: true },
          where: eq(sidecar.id, "sc-probe-raced"),
        }),
      ).toEqual({ retiredAt: expect.any(Date) });
    });

    test("keeps a probe's sidecar reusable when its destroy keeps it running", async () => {
      const sandbox: SidecarProvisioner = {
        ...makeProvisioner({
          id: "sandbox",
          ensureCalls: [],
          destroyCalls: [],
        }),
        async destroy() {
          return { kind: "destroyed", cleanup: "required" };
        },
      };
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([sandbox]),
        preparedDeployer: {
          installAndApproveWorkflowSource: async (params) => {
            await params.getProbeTarget();
            throw new Error("install failed");
          },
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("a failed probe deploys nothing");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => undefined,
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        adapterManifest: ADAPTER_MANIFEST,
        createAllocationId: () => "sal-probe-kept",
        createSidecarId: () => "sc-probe-kept",
        createToken: () => "probe-token",
      });

      await expect(
        service.prepareProvisionedDeployment(prepareArgs("run-probe-kept")),
      ).rejects.toThrow("install failed");

      expect(
        await h.db.query.sidecar.findFirst({
          columns: { retiredAt: true },
          where: eq(sidecar.id, "sc-probe-kept"),
        }),
      ).toEqual({ retiredAt: null });
    });

    test("selects probe capacity with Hub-configured capability rules", async () => {
      const generalEnsure: unknown[] = [];
      const generalDestroy: unknown[] = [];
      const sandboxEnsure: unknown[] = [];
      const sandboxDestroy: unknown[] = [];
      const general = makeProvisioner({
        id: "general",
        ensureCalls: generalEnsure,
        destroyCalls: generalDestroy,
      });
      const sandbox = makeProvisioner({
        id: "probe-sandbox",
        capabilities: [
          { capability: "isolation:workload", state: "available" },
        ],
        ensureCalls: sandboxEnsure,
        destroyCalls: sandboxDestroy,
      });
      const ids = ["sal-isolated-probe", "sal-general-workflow"];
      const service = createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
        ...sharedPluginPools([general, sandbox]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) => freeze(params),
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("pending allocation is not ready");
          },
        },
        credentialCipher: CIPHER,
        probeCapabilityRules: [
          { capability: "isolation:workload", effect: "require" },
        ],
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        createAllocationId: () => {
          const id = ids.shift();
          if (id === undefined) throw new Error("unexpected allocation id");
          return id;
        },
        createSidecarId: () => "sc-isolated-probe",
        createToken: () => "probe-token",
      });

      const prepared = await service.prepareProvisionedDeployment(
        prepareArgs("run-probe-policy"),
      );

      expect(prepared.allocationId).toBe("sal-general-workflow");
      expect(sandboxEnsure).toHaveLength(1);
      expect(sandboxDestroy).toHaveLength(1);
      expect(generalEnsure).toHaveLength(0);
      expect(generalDestroy).toHaveLength(0);
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(
          "run-probe-policy",
        ),
      ).toMatchObject({
        provisionerId: "general",
        status: "pending",
      });
    });

    const IMPORTED_STATE: StepStateSnapshot = {
      version: 1,
      turns: [
        {
          role: "user",
          content: [{ type: "text", text: "imported" }],
          timestamp: 1,
        },
      ],
      tokenUsage: {
        input: 0,
        output: 0,
        cacheRead: 0,
        cacheWrite: 0,
        thinking: 0,
      },
      connectorState: null,
    };

    type AgentSteps = Pick<WorkflowProjectionDefinition, "stepOrder" | "steps">;

    const AGENT_STEP: AgentSteps = {
      stepOrder: ["intake"],
      steps: { intake: { kind: "step", agent: { modelSources: [] } } },
    };

    // A top-level onTrigger section whose inline body has the agent step
    // `reply`. Its step state key is `section.reply`.
    const ON_TRIGGER_SECTION: AgentSteps = {
      stepOrder: ["section"],
      steps: {
        section: {
          kind: "onTrigger",
          body: {
            inline: {
              id: "section-body",
              triggers: [],
              stepOrder: ["reply"],
              steps: { reply: { kind: "step", agent: { modelSources: [] } } },
            },
          },
        },
      },
    };

    /** `freeze`, approving a definition with the agent steps `agentSteps`. */
    async function freezeAgentStep(
      params: InstallAndApproveWorkflowSourceParams,
      agentSteps: AgentSteps,
    ) {
      const frozen = await freeze(params);
      const agentProjection = { ...frozen.projection, ...agentSteps };
      return {
        ...frozen,
        approval: {
          ...frozen.approval,
          approvedSurface: createApprovalSet([
            "inference.source:anthropic:opus",
          ]),
          projection: agentProjection,
        },
        projection: agentProjection,
      };
    }

    function importingService(args: {
      id: string;
      agentSteps?: AgentSteps;
      destroyCalls: unknown[];
      writeTree: (content: {
        repoId: unknown;
        ref: string;
        files: Record<string, string | Uint8Array>;
      }) => Promise<void>;
      removeRepo: (repoId: unknown) => Promise<void>;
    }) {
      return createWorkflowAllocationService({
        db: h.db,
        sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
        workflowRunRepoStore: {
          async writeTree(_principal, repoId, ref, content) {
            await args.writeTree({ repoId, ref, files: content.files });
            return { commitSha: "0".repeat(40), newlyTerminalRuns: [] };
          },
          removeRepo: args.removeRepo,
        },
        ...sharedPluginPools([
          makeProvisioner({
            id: args.id,
            ensureCalls: [],
            destroyCalls: args.destroyCalls,
          }),
        ]),
        preparedDeployer: {
          installAndApproveWorkflowSource: (params) =>
            freezeAgentStep(params, args.agentSteps ?? AGENT_STEP),
          deployPreparedCodeSourcedWorkflow: async () => {
            throw new Error("not reached");
          },
        },
        credentialCipher: CIPHER,
        allocationRouter: {
          getSidecarInventory: () => ({
            capacity: DEFAULT_SIDECAR_CAPACITY,
            retainedIncarnations: [],
          }),
          waitForSidecarInventory: async () => undefined,
          fenceAllocation: () => undefined,
          retireAllocation: () => undefined,
          waitForAllocatedSidecar: async () => undefined,
          sendProbeToAllocation: async () => probeResult(),
          isAllocatedWorkflowActive: async () => false,
          reportedDeploymentFailure: () => undefined,
          stoppedDeploymentHistory: async () => undefined,
          detachAllocation: () => undefined,
          syncSidecar: async () => undefined,
        },
        hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
        defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        adapterManifest: ADAPTER_MANIFEST,
        createAllocationId: () => `sal-${args.id}`,
        createSidecarId: () => `sc-${args.id}`,
        createToken: () => "probe-token",
      });
    }

    function importedRepoId(anchorRunId: string) {
      return workflowRunRepoIdForAddress(
        formatRunAddress(anchorRunId, `${TENANT_ID}.example.test`),
      );
    }

    test("seeds imported step state before the deployment's rows exist", async () => {
      const anchorRunId = "run-step-state-import";
      const writes: unknown[] = [];
      const removed: unknown[] = [];
      const service = importingService({
        id: "step-state-import",
        destroyCalls: [],
        async writeTree(write) {
          const anchor = await h.db.query.workflowRun.findFirst({
            where: eq(workflowRun.id, anchorRunId),
          });
          writes.push({ ...write, anchorExisted: anchor !== undefined });
        },
        async removeRepo(repoId) {
          removed.push(repoId);
        },
      });

      await service.prepareProvisionedDeployment({
        ...prepareArgs(anchorRunId),
        stepState: { intake: IMPORTED_STATE },
      });

      expect(writes).toEqual([
        {
          repoId: importedRepoId(anchorRunId),
          ref: "refs/heads/main",
          files: {
            [workflowRunStepSeedPath(anchorRunId, "intake")]:
              JSON.stringify(IMPORTED_STATE),
          },
          anchorExisted: false,
        },
      ]);
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).not.toBeNull();
      expect(removed).toEqual([]);
    });

    test("seeds an onTrigger body step's state at the step's place", async () => {
      const anchorRunId = "run-step-state-body";
      const writes: unknown[] = [];
      const service = importingService({
        id: "step-state-body",
        agentSteps: ON_TRIGGER_SECTION,
        destroyCalls: [],
        async writeTree(write) {
          writes.push(write);
        },
        async removeRepo() {
          throw new Error("the deploy removes no imported step state");
        },
      });

      await service.prepareProvisionedDeployment({
        ...prepareArgs(anchorRunId),
        stepState: { "section.reply": IMPORTED_STATE },
      });

      expect(writes).toEqual([
        {
          repoId: importedRepoId(anchorRunId),
          ref: "refs/heads/main",
          files: {
            [`runs/${anchorRunId}/steps/section.reply/seed.json`]:
              JSON.stringify(IMPORTED_STATE),
          },
        },
      ]);
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).not.toBeNull();
    });

    test("rejects an onTrigger body step's state from a model other than the body step's pinned model", async () => {
      const anchorRunId = "run-step-state-body-model";
      const destroyCalls: unknown[] = [];
      const writes: unknown[] = [];
      const service = importingService({
        id: "step-state-body-model",
        agentSteps: ON_TRIGGER_SECTION,
        destroyCalls,
        async writeTree(write) {
          writes.push(write);
        },
        async removeRepo() {
          throw new Error("the deploy removes no imported step state");
        },
      });

      await expect(
        service.prepareProvisionedDeployment({
          ...prepareArgs(anchorRunId),
          stepState: {
            "section.reply": {
              ...IMPORTED_STATE,
              turns: [
                ...IMPORTED_STATE.turns,
                {
                  role: "assistant",
                  content: [{ type: "text", text: "answer" }],
                  model: "sonnet",
                  timestamp: 2,
                },
              ],
            },
          },
        }),
      ).rejects.toMatchObject({
        code: "invalid_step_state",
        message: `Step state for "section.reply" was produced by "sonnet", but the step runs on "opus"; the Hub does not convert a conversation between models, so import it into a step that runs on the same model`,
      });

      expect(writes).toEqual([]);
      expect(destroyCalls).toHaveLength(1);
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).toBeNull();
    });

    test("reports imported step state it cannot store in a fixed message, keeping the storage error as its cause", async () => {
      const storageError = new Error(
        "ENOSPC: no space left on device, open '/srv/hub-data/runs/seed.json'",
      );
      const anchorRunId = "run-step-state-unwritable";
      const destroyCalls: unknown[] = [];
      const removed: unknown[] = [];
      const service = importingService({
        id: "step-state-unwritable",
        destroyCalls,
        async writeTree() {
          throw storageError;
        },
        async removeRepo(repoId) {
          removed.push(repoId);
        },
      });

      const prepared = service.prepareProvisionedDeployment({
        ...prepareArgs(anchorRunId),
        stepState: { intake: IMPORTED_STATE },
      });
      await expect(prepared).rejects.toBeInstanceOf(WorkflowProvisioningError);
      await expect(prepared).rejects.toMatchObject({
        code: "step_state_unwritable",
        message: "The imported step state could not be stored",
      });
      await expect(prepared).rejects.toHaveProperty("cause", storageError);

      expect(destroyCalls).toHaveLength(1);
      expect(
        await createWorkflowProbeStore(h.db).get("sal-step-state-unwritable"),
      ).toMatchObject({ status: "failed", failureCode: "probe_failed" });
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).toBeNull();
      expect(removed).toEqual([importedRepoId(anchorRunId)]);
    });

    test("removes the imported step state when the deployment's rows cannot be created", async () => {
      const anchorRunId = "run-step-state-orphan";
      const removed: unknown[] = [];
      const service = importingService({
        id: "step-state-orphan",
        destroyCalls: [],
        async writeTree() {
          await createWorkflowProbeStore(h.db).transition(
            "sal-step-state-orphan",
            ["probing"],
            "releasing",
            { failureCode: "probe_cancelled" },
          );
        },
        async removeRepo(repoId) {
          removed.push(repoId);
        },
      });

      await expect(
        service.prepareProvisionedDeployment({
          ...prepareArgs(anchorRunId),
          stepState: { intake: IMPORTED_STATE },
        }),
      ).rejects.toThrow(/changed before adoption/);

      expect(removed).toEqual([importedRepoId(anchorRunId)]);
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, anchorRunId),
        }),
      ).toBeUndefined();
    });

    test("reports the provisioning failure when removing the imported step state also fails", async () => {
      const anchorRunId = "run-step-state-unremovable";
      const service = importingService({
        id: "step-state-unremovable",
        destroyCalls: [],
        async writeTree() {
          await createWorkflowProbeStore(h.db).transition(
            "sal-step-state-unremovable",
            ["probing"],
            "releasing",
            { failureCode: "probe_cancelled" },
          );
        },
        async removeRepo() {
          throw new Error("EBUSY: the repo could not be removed");
        },
      });

      await expect(
        service.prepareProvisionedDeployment({
          ...prepareArgs(anchorRunId),
          stepState: { intake: IMPORTED_STATE },
        }),
      ).rejects.toThrow(/changed before adoption/);
    });

    test("keeps the imported step state when the rows landed but the commit's ack was lost", async () => {
      const anchorRunId = "run-step-state-lost-ack";
      const lostAck = new Error(
        "the connection closed before the commit's ack",
      );
      const removed: unknown[] = [];
      const commit = h.db.transaction.bind(h.db);
      const transactionSpy = spyOn(h.db, "transaction");
      try {
        const service = importingService({
          id: "step-state-lost-ack",
          destroyCalls: [],
          async writeTree() {
            transactionSpy.mockImplementationOnce(async (run) => {
              await commit(run);
              throw lostAck;
            });
          },
          async removeRepo(repoId) {
            removed.push(repoId);
          },
        });

        await expect(
          service.prepareProvisionedDeployment({
            ...prepareArgs(anchorRunId),
            stepState: { intake: IMPORTED_STATE },
          }),
        ).rejects.toBe(lostAck);
      } finally {
        transactionSpy.mockRestore();
      }

      expect(removed).toEqual([]);
      expect(
        await h.db.query.workflowRun.findFirst({
          where: eq(workflowRun.id, anchorRunId),
        }),
      ).toBeDefined();
    });

    test("keeps the imported step state when it cannot tell whether the rows landed", async () => {
      const anchorRunId = "run-step-state-unknown-rows";
      const removed: unknown[] = [];
      const rowLookupSpy = spyOn(h.db.query.workflowRun, "findFirst");
      try {
        const service = importingService({
          id: "step-state-unknown-rows",
          destroyCalls: [],
          async writeTree() {
            await createWorkflowProbeStore(h.db).transition(
              "sal-step-state-unknown-rows",
              ["probing"],
              "releasing",
              { failureCode: "probe_cancelled" },
            );
            rowLookupSpy.mockImplementation(() => {
              throw new Error("the database is unreachable");
            });
          },
          async removeRepo(repoId) {
            removed.push(repoId);
          },
        });

        await expect(
          service.prepareProvisionedDeployment({
            ...prepareArgs(anchorRunId),
            stepState: { intake: IMPORTED_STATE },
          }),
        ).rejects.toThrow(/changed before adoption/);
      } finally {
        rowLookupSpy.mockRestore();
      }

      expect(removed).toEqual([]);
    });

    test("rejects step state for a step that is not a top-level agent step", async () => {
      const anchorRunId = "run-step-state-unknown";
      const destroyCalls: unknown[] = [];
      const writes: unknown[] = [];
      const removed: unknown[] = [];
      const service = importingService({
        id: "step-state-unknown",
        destroyCalls,
        async writeTree(write) {
          writes.push(write);
        },
        async removeRepo(repoId) {
          removed.push(repoId);
        },
      });

      await expect(
        service.prepareProvisionedDeployment({
          ...prepareArgs(anchorRunId),
          stepState: { intake: IMPORTED_STATE, reviewer: IMPORTED_STATE },
        }),
      ).rejects.toMatchObject({
        code: "invalid_step_state",
        message: expect.stringContaining(`"reviewer"`),
      });

      expect(writes).toEqual([]);
      expect(removed).toEqual([]);
      expect(destroyCalls).toHaveLength(1);
      expect(
        await createSidecarAllocationStore(h.db).findByAnchorRunId(anchorRunId),
      ).toBeNull();
    });

    test("rejects invalid Hub-configured probe capability rules", () => {
      const provisioner = makeProvisioner({
        id: "invalid-probe-policy",
        ensureCalls: [],
        destroyCalls: [],
      });

      expect(() =>
        createWorkflowAllocationService({
          db: h.db,
          sidecarMayHostWork: EVERY_SIDECAR_MAY_HOST_WORK,
          workflowRunRepoStore: UNUSED_WORKFLOW_RUN_REPO_STORE,
          ...sharedPluginPools([provisioner]),
          preparedDeployer: {
            installAndApproveWorkflowSource: (params) => freeze(params),
            deployPreparedCodeSourcedWorkflow: async () => {
              throw new Error("not reached");
            },
          },
          credentialCipher: CIPHER,
          probeCapabilityRules: [
            { capability: "isolation:*:invalid", effect: "require" },
          ],
          allocationRouter: {
            getSidecarInventory: () => ({
              capacity: DEFAULT_SIDECAR_CAPACITY,
              retainedIncarnations: [],
            }),
            waitForSidecarInventory: async () => undefined,
            fenceAllocation: () => undefined,
            retireAllocation: () => undefined,
            waitForAllocatedSidecar: async () => undefined,
            sendProbeToAllocation: async () => probeResult(),
            isAllocatedWorkflowActive: async () => false,
            reportedDeploymentFailure: () => undefined,
            stoppedDeploymentHistory: async () => undefined,
            detachAllocation: () => undefined,
            syncSidecar: async () => undefined,
          },
          hubWebSocketUrl: "wss://hub.example.test/api/sidecars/ws",
          defaultLifecyclePolicy: TEST_DEFAULT_LIFECYCLE_POLICY,
        }),
      ).toThrow(/Invalid workflow probe capability rules/);
    });
  },
);
